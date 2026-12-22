---
weight: 8
title: Worker
date: 2025-10-23
description: A thread that retrieves published documents and passes them through a pipeline, then forwards completed documents to the Indexer.
---

A *Worker* is a thread that pulls Documents from the source queue, runs them through a Pipeline of Stages, and pushes the processed results onto the destination queue for the Indexer to consume.

## What the Worker Does

When a Worker starts, it:

1. Constructs its own instance of the configured Pipeline (including a private instance of every Stage).
2. Enters a polling loop, pulling Documents from the source queue one at a time.
3. Passes each Document through every Stage in the Pipeline in order.
4. Pushes the processed Document (and any child documents) to the destination queue.
5. Sends lifecycle events (FINISH, FAIL, DROP, CREATE) to the Publisher via the event queue.

## Per-Thread Pipeline Isolation

Each Worker thread has its **own isolated Pipeline instance**. This is a deliberate design choice:

- Stages can hold stateful resources (database connections, loaded ML models, compiled regexes) initialized once in `start()` and reused across all documents that thread processes — no synchronization needed.
- A large NLP model loads once per Worker thread at startup and lives for the thread's lifetime.
- The memory cost of N model instances is the price of N-way parallelism without lock complexity.

## Multiple Workers

In **local mode**, you can run multiple Worker threads within a single JVM:

```hocon
worker {
  threads: 4
}
```

Each thread runs its own Pipeline instance concurrently.

In **distributed mode**, you start multiple Worker processes. Each process consumes from the same Kafka source topic, and Kafka's consumer group protocol distributes work across them automatically.

## Configuration

```hocon
worker {
  # Number of worker threads to start in local mode (default: 1)
  threads: 2

  # Maximum time (seconds) between Kafka polls before the worker shuts down
  # (only relevant in Kafka mode; requires exitOnTimeout: true)
  # Has no effect in a WorkerIndexer.
  # Must be greater than Lucille's internal poll timeout (50ms local, 2s distributed),
  # otherwise an idle worker can be incorrectly flagged as stuck.
  maxProcessingSecs: 600

  # Shut down if no message is polled within maxProcessingSecs
  # Has no effect in a WorkerIndexer.
  exitOnTimeout: true

  # Poison-pill protection (Kafka and hybrid modes): how many times a document
  # that crashed a worker is processed again. 0 sends such a document to the
  # dead-letter queue the next time it is delivered. A document for which a
  # stage throws an exception is not retried; see sendFailedDocsToTopic.
  # With the default retry counter, requires zookeeper.connectString to be configured.
  # Documents exceeding this limit are routed to a dead-letter queue and
  # do not block the rest of the run. Omit to disable retry tracking entirely.
  maxRetries: 3

  # Optional RetryCounter implementation used when maxRetries is set
  # (default: com.kmwllc.lucille.core.ZKRetryCounter).
  # The class must have a public constructor that takes a Config.
  # retryCounter.class: "com.example.MyRetryCounter"

  # Write a heartbeat.log file periodically for liveness checks.
  # Frequency is controlled by log.intervalSecs.
  # Has no effect in a WorkerIndexer.
  enableHeartbeat: true
}

# Required when worker.maxRetries is set and the default retry counter is used
zookeeper {
  connectString: "localhost:2181"
}

# Controls how often Workers, Publishers, and Indexers log status updates and heartbeats
log {
  intervalSecs: 30
}
```

## Error Handling

### Per-Document Failures

If a Stage throws an exception while processing a document, the Worker:

1. Logs the failure (including document ID and run ID in the MDC).
2. Sends a FAIL event to the Publisher.
3. Continues processing the next document.

The run does not stop on a per-document failure. Individual document failures are counted and reported in the run summary.

### Poison Pills

A "poison pill" is a document that crashes the Worker process itself while it is being processed, for example by triggering a bug in native code or exhausting memory. Because the Worker stops mid-document, the failure never goes through Lucille's normal document lifecycle: no FAIL event is sent, and the document's offset is not committed. Kafka therefore delivers the document again to the next Worker, which may crash in turn. If `worker.maxRetries` is configured (with the default counter, this requires ZooKeeper), a retry counter records each of these deliveries across all Worker instances. `worker.maxRetries` is how many times such a document is processed again: with `3`, up to three more times; with `0`, never. After that, its next delivery goes to the dead-letter queue without being processed, and the rest of the ingest continues.

This is separate from ordinary pipeline failures. When a stage throws an exception for a document (or an error that affects only that document, such as a `StackOverflowError`), the Worker catches it and records the failure: it sends a FAIL event and, with `worker.sendFailedDocsToTopic`, copies the document to the fail topic. It then moves on. The document is not retried, and `worker.maxRetries` does not apply.

The counter cannot tell why a Worker stopped mid-document, so a Worker that stops for another reason, such as losing its connection to Kafka, also counts against the document.

By default, retry counts are stored in ZooKeeper by `ZKRetryCounter`. To store them elsewhere, set `worker.retryCounter.class` to a class that implements `com.kmwllc.lucille.core.RetryCounter` and has a public constructor that takes a `Config`. The Worker passes it the full config, so the class can read its own settings from a top-level block of its own. The Worker calls the counter's `close()` when it stops, so release any connections there. If the class can't be found or created, the Worker fails at startup.

## Metrics

Each Worker reports Codahale metrics to the shared registry:

- **Document processing time**: Mean latency per document through the full pipeline.
- **Error counts**: Number of documents that caused exceptions.

The `WorkerPool` logs a periodic status update every `log.intervalSecs` seconds:

```
INFO WorkerPool: 27017 docs processed. One minute rate: 1787.10 docs/sec. Mean pipeline latency: 10.63 ms/doc.
```

## Lifecycle Events

| Event | Sent When |
|---|---|
| `CREATE` | A child document is generated by a Stage. |
| `FINISH` | A document is successfully indexed (sent by the Indexer, not the Worker). |
| `FAIL` | A document fails during Stage processing. |
| `DROP` | A document is marked as dropped (`isDropped() == true`). |

The Publisher's accounting system uses these events to determine when a run is complete.

## Running a Worker Standalone

In distributed mode, start a Worker as a separate process:

```bash
java \
  -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml \
  -Dconfig.file=<PATH/TO/YOUR/CONFIG.conf> \
  -cp 'lucille-all/target/lib/*' \
  com.kmwllc.lucille.core.Worker \
  <pipeline-name>
```

The pipeline name argument tells the Worker which pipeline to run and which Kafka source topic to consume from.

## WorkerIndexer

`WorkerIndexer` is a hybrid entry point that pairs one Worker thread with one Indexer in a single JVM. It is useful in distributed deployments where you want a single process to handle both pipeline processing and indexing, without the overhead of coordinating separate Worker and Indexer processes.

**How it differs from a standalone Worker:**
- Consumes documents from Kafka (source topic) — same as a standalone Worker.
- Routes processed documents to an **in-memory queue** rather than back to Kafka.
- The co-located Indexer reads from that in-memory queue and sends to the search backend.
- Eliminates the Kafka hop between processing and indexing, reducing latency.

**Start a WorkerIndexer:**

```bash
java \
  -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml \
  -Dconfig.file=<PATH/TO/YOUR/CONFIG.conf> \
  -cp 'lucille-all/target/lib/*' \
  com.kmwllc.lucille.core.WorkerIndexer \
  <pipeline-name>
```

Internally, `WorkerIndexer` creates a `WorkerIndexerPool` that manages multiple Worker+Indexer thread pairs within the same JVM. The `worker.threads` config controls how many pairs run (default: 1):

```hocon
worker {
  threads: 4   # 4 Worker+Indexer thread pairs in this JVM
}
```

**Heartbeat and stuck-worker settings do not apply.** `worker.enableHeartbeat`, `worker.maxProcessingSecs` and `worker.exitOnTimeout` have no effect in a WorkerIndexer. These settings are acted on by the watcher thread of a `WorkerPool`, which a WorkerIndexer does not have. In this mode no heartbeat log is written, so do not point a liveness probe at it, and a Worker that is stuck on one document is not reported or interrupted. A WorkerIndexer logs a warning at startup when any of the three is set.

In a multi-node deployment, you can run multiple WorkerIndexer processes consuming from the same Kafka topic. Kafka's consumer group protocol distributes source documents across them automatically. WorkerIndexer is particularly useful in [streaming mode]({{< relref "docs/operations/deployment#streaming-mode-connectorless" >}}) where no Runner is coordinating the run.

---

## Practical Guide

For deployment instructions — starting Workers and WorkerIndexers in local and distributed mode, scaling, and operational considerations — see [Deployment]({{< relref "docs/operations/deployment" >}}).

For Worker-related configuration parameters, see [Writing a Config]({{< relref "docs/ingest-design/writing-a-config" >}}).
