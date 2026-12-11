---
title: Production Operations
weight: 7
date: 2025-06-09
description: Memory sizing, backpressure, batch tuning, graceful shutdown, monitoring, and the production checklist.
---

## Memory Sizing

Rule of thumb: `worker.threads × (Stage resource usage)`. A pipeline that loads a 500MB NLP model uses 500MB × number of Worker threads.

| Component | Typical Heap Size |
|---|---|
| Runner (local, lightweight pipeline) | 512MB–2GB |
| Runner (local, ML stages) | 4GB–16GB per stage model × threads |
| Worker (distributed, no ML) | 512MB–1GB |
| Worker (distributed, with ML models) | 2GB–8GB per model |
| Indexer | 512MB–1GB |

Always set `-Xmx` explicitly. Avoid letting Java use all available RAM.

## Backpressure and Queue Sizing

Three settings bound how many documents are in flight. Each applies only in certain deployment modes:

- **`publisher.queueCapacity`** sizes the two in-memory queues of local mode: published documents waiting for a Worker, and processed documents waiting for the Indexer. When a queue is full, the Connector or the Worker blocks. Default: 10,000.
- **`publisher.maxPendingDocs`** blocks the Connector's `publish()` while this many documents are pending, meaning published but not yet indexed, failed, or dropped. Child documents count once their creation is reported. Unset by default.
- **`worker.indexerQueueCapacity`** sizes the in-memory queue between each worker thread and its Indexer in a `WorkerIndexer`. When the queue is full, the worker blocks. Each worker thread has its own queue. Default: 10,000.

| Mode | `publisher.queueCapacity` | `publisher.maxPendingDocs` | `worker.indexerQueueCapacity` | What bounds documents in flight |
|---|---|---|---|---|
| Local (Runner, everything in one JVM on in-memory queues) | **Applies, always on** | Works, but adds nothing; leave unset | Ignored | `queueCapacity`: up to 2 × `queueCapacity` documents wait in the two queues; in addition, each worker thread holds the document it is processing, and the Indexer holds its batches |
| External (Runner, everything in one JVM on Kafka) | Ignored | **Applies** | Ignored | `maxPendingDocs` bounds the Kafka backlog |
| Distributed batch (Runner, separate Worker and Indexer processes) | Ignored | **Applies** | Ignored | `maxPendingDocs` bounds the Kafka backlog |
| Hybrid batch (Runner, separate `WorkerIndexer` processes) | Ignored | **Applies** | **Applies** | `maxPendingDocs` bounds the Kafka backlog; each `WorkerIndexer` holds up to `worker.threads` × `indexerQueueCapacity` documents |
| Distributed streaming (Worker and Indexer processes, no Runner) | Ignored | No effect (no Publisher) | Ignored | Kafka holds the backlog, bounded by topic retention |
| Hybrid streaming (`WorkerIndexer` processes, no Runner) | Ignored | No effect (no Publisher) | **Applies** | Kafka holds the backlog; each `WorkerIndexer` holds up to `worker.threads` × `indexerQueueCapacity` documents |

**Local mode:** use `queueCapacity`, and leave `maxPendingDocs` unset. `queueCapacity` is always in effect, and it is the only setting that bounds the child documents a Worker creates, because a Worker blocks when the Indexer's queue is full. `maxPendingDocs` only blocks the Connector, and it has no effect unless it is set below about 2 × `queueCapacity`. Lower `queueCapacity` for large documents or for pipelines that create many children:

```hocon
publisher {
  queueCapacity: 2000
}
```

**Kafka modes with a Runner:** set `maxPendingDocs`. Nothing else stops a fast Connector from publishing far ahead of the Workers, which grows the Kafka backlog and consumer lag:

```hocon
publisher {
  maxPendingDocs: 80000
}
```

`maxPendingDocs` bounds the Kafka backlog, not the heap of the Worker and Indexer processes. Those pull one record at a time, so their memory is bounded by their threads and the Indexer's batches.

**`WorkerIndexer`:** lower `worker.indexerQueueCapacity` when documents are large or `worker.threads` is high. The Indexer needs only a few batches queued to stay busy. Queued documents come from Kafka records whose offsets are not yet committed, so a smaller queue also means fewer records are redelivered after a crash or a rebalance:

```hocon
worker {
  threads: 8
  indexerQueueCapacity: 1000   # up to 8,000 queued documents in this process
}
```

## Indexer Batch Tuning

The Indexer sends documents in batches. Both batch size and timeout are independently configurable:

```hocon
indexer {
  batchSize: 200        # Flush when this many docs accumulate
  batchTimeoutMs: 5000    # Flush after 5 seconds if batchSize is not reached
}
```

Larger batches improve indexing throughput (fewer API calls). The timeout prevents documents from waiting indefinitely when volume is low.

## Graceful Shutdown

The Runner stops on `SIGINT` (Ctrl+C) and `SIGTERM` through a JVM shutdown hook:
1. The Connector and the Publisher are closed, so no new documents are published.
2. The Worker pool is stopped. Each Worker finishes its current document, with a 3-second wait.
3. The Indexer is stopped and tries to send its current batch, with a 3-second wait.

This is not a drain. In a local run, documents still on the in-memory queues are not processed and no run summary is logged, so a stopped local run must be re-run. Do not send `SIGKILL` — it skips even these steps.

A WorkerIndexer stops the same way, in two steps:
1. Each Indexer is stopped and tries to send its current batch, with a 3-second wait shared by all the pairs.
2. Each Worker is stopped, finishes its current document and commits the offsets of the batches its Indexer completed, with another 3-second wait.

Documents still in the in-memory queue between a Worker and its Indexer are not indexed. Their offsets are not committed, so their records are redelivered on restart. The same applies to a batch that the Indexer was still sending when its wait ran out. A Worker that is waiting because the queue is full, which is normal when the search engine is slower than the pipeline, does not hold up the shutdown.

## Monitoring

See [Logging]({{< relref "docs/operations/logging" >}}) for setting up log monitoring.

Key metrics logged periodically during a run:

```
INFO PublisherImpl: 37029 docs published. One minute rate: 3225.69 docs/sec. Waiting on 21014 docs.
INFO WorkerPool: 27017 docs processed. One minute rate: 1787.10 docs/sec. Mean pipeline latency: 10.63 ms/doc.
INFO Indexer: 17016 docs indexed. One minute rate: 455.07 docs/sec. Mean backend latency: 6.90 ms/doc.
```

The frequency is controlled by `log.intervalSecs` (default: 30).

## Run Summary

At the end of every run, Lucille prints a structured summary:

```
RUN SUMMARY: Success. 1/1 connectors complete. All published docs succeeded.
connector1: complete. 200000 docs succeeded. 0 docs failed. 0 docs dropped. Time: 416.47 secs.
Run took 417.46 secs.
```

A connector that failed entirely is distinguished from one that completed with individual document failures. Subsequent connectors after a failure are listed as skipped.

## Exit Codes

The Runner process exits with code **0** on success and code **1** on failure. In containerized environments, this exit code determines whether the container is considered to have failed — which in turn drives the Kubernetes container restart policy (`restartPolicy`) and Job retry behavior (`backoffLimit`).

Put simply: exit 0 means "the work was attempted for every document" while exit 1 means "the work was not attempted or could not be completed for all documents." A run with 1,000 document failures out of 1,000,000 is exit 0. A run where the database was unreachable from the start is exit 1.

### What produces exit 0 (success)

The run *completed*. All configured connectors executed to completion, documents flowed through their respective pipelines, and each document reached a terminal state. Some individual documents may have failed along the way (bad data, mapping mismatches, stage exceptions), but the system itself was healthy and did its job. The run is done and doesn't need to be retried as a whole, though an administrator may want to follow up on individual document failures.

### What produces exit 1 (failure)

The run *couldn't complete*. Something at the infrastructure level went wrong: a connector couldn't reach its source system, the indexer couldn't connect to the search backend, the configuration was invalid, or an unexpected framework-level error interrupted execution. Retrying may help (e.g. if the source system was temporarily unreachable), or human intervention may be needed (e.g. if the config is malformed).

The specific conditions that produce exit 1:

| Category | Specific condition |
|---|---|
| **CLI** | Unrecognized or missing command-line options; mutually exclusive options supplied together (`-distributed` with `-external`) |
| **Validation** | Pre-run config validation fails (invalid connector, pipeline, indexer, or other config) |
| **Worker startup** | Worker pool fails to start for a pipeline |
| **Indexer** | Indexer cannot be created from config, or fails to validate its connection to the search backend |
| **Connector lifecycle** | `preExecute()`, `execute()`, or `postExecute()` throws a `ConnectorException` |
| **Publisher** | `waitForCompletion()` throws an exception |
| **Connector timeout** | Connector exceeds `runner.connectorTimeoutMs` (default: 24 hours) without completing |
| **Connector thread exception** | The connector thread throws an unhandled exception during execution |
| **Resource cleanup** | Error closing the connector or publisher after execution |

When any connector fails, subsequent connectors are skipped and the run exits 1 immediately.

### Key nuance for container orchestration

Individual document failures do **not** produce a non-zero exit code. This means:

- A Kubernetes CronJob with `restartPolicy: OnFailure` will retry only for infrastructure failures, not for document-level problems.
- If you need to treat document failures as a container failure (e.g. to trigger alerts or retries), check the run summary in logs rather than relying on the exit code. Alternatively, wrap the Runner invocation in a script that parses the summary and exits non-zero when `docs FAILED` exceeds a threshold.

### Entrypoint scripts and pipefail

When the Runner is the last command in a Docker entrypoint (or in a script with `set -eo pipefail`), its exit code becomes the container's exit code directly:

```dockerfile
ENTRYPOINT ["sh", "-c", "java -Xmx4g -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml -Dconfig.file=${CONF} -cp 'lib/*' com.kmwllc.lucille.core.Runner"]
```

If you pipe Runner output through another command (e.g. `tee`), ensure `pipefail` is set so a Runner failure isn't masked:

```bash
#!/bin/bash
set -eo pipefail
java -Xmx4g -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml -Dconfig.file="${CONF}" -cp 'lib/*' com.kmwllc.lucille.core.Runner 2>&1 | tee /var/log/lucille.log
```

### Graceful shutdown exit code

When the Runner receives a signal (e.g. Kubernetes sending `SIGTERM` during a scale-down or rolling update), the shutdown hook runs the steps above and the process exits with the JVM's signal status: **130** for `SIGINT`, **143** for `SIGTERM`, not 0. Scripts that check the exit code should treat these as an interrupted run.

## Production Checklist

- [ ] Set `-Xmx` heap limit appropriate for your pipeline's memory usage.
- [ ] Bound documents in flight: `publisher.queueCapacity` in local mode, `publisher.maxPendingDocs` in Kafka modes with a Runner, `worker.indexerQueueCapacity` for `WorkerIndexer` processes (see [Backpressure and Queue Sizing](#backpressure-and-queue-sizing)).
- [ ] Tune `indexer.batchSize` and `indexer.batchTimeoutMs` for your backend's throughput.
- [ ] Use environment variable substitution for credentials (`${?VAR_NAME}`) — never hard-code secrets in config files.
- [ ] Route `DocLogger` output to a separate file in production (see [Logging]({{< relref "docs/operations/logging" >}})).
- [ ] Enable `runner.metricsLoggingLevel: "INFO"` for stage-by-stage metrics at run completion.
- [ ] Configure `worker.maxRetries` and ZooKeeper if poison-pill protection is needed — without this, a document that repeatedly crashes a Worker will stall the pipeline indefinitely. Failed documents are routed to the `{pipeline}_fail` topic (or `kafka.failTopic`) for inspection and replay. The topic must exist before Workers and Indexers start, unless the broker auto-creates topics: they check for it at startup.
- [ ] Set `runner.connectorTimeoutMs` if any connector might run longer than 24 hours (the default timeout).
