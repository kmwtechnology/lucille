---
title: Kafka Integration
weight: 8
date: 2025-06-09
description: >
  Topic naming, KafkaDocument metadata, serialization, consumer groups, offset strategies, and configuration.
---

## Overview

Kafka is Lucille's distributed messaging backbone. When running in `EXTERNAL` or `DISTRIBUTED` mode, all inter-component communication flows through Kafka topics. This enables horizontal scaling: multiple Worker processes can consume from the same source topic, and multiple Indexer processes can consume from the same dest topic.

## Topic Naming Conventions

Lucille uses four topics per pipeline, named by convention:

```java
public static String getSourceTopicName(String pipelineName, Config config) {
    // Override: kafka.sourceTopic
    // Default: {pipelineName}_source
    return pipelineName + "_source";
}

public static String getDestTopicName(String pipelineName) {
    return pipelineName + "_dest";
}

public static String getFailTopicName(Config config, String pipelineName) {
    // Override: kafka.failTopic
    // Default: {pipelineName}_fail
    return pipelineName + "_fail";
}

public static String getEventTopicName(Config config, String pipelineName, String runId) {
    // Override: kafka.eventTopic
    // Default: {pipelineName}_event_{runId}
    return pipelineName + "_event_" + runId;
}
```

| Topic | Purpose | Producers | Consumers |
|-------|---------|-----------|-----------|
| `{pipeline}_source` | Documents waiting to be processed | Publisher | Workers |
| `{pipeline}_dest` | Processed documents waiting to be indexed | Workers | Indexers |
| `{pipeline}_fail` | Failed documents (dead letter queue) | Workers, Indexers | External monitoring |
| `{pipeline}_event_{runId}` | Lifecycle events back to Publisher | Workers, Indexers | Publisher |

The event topic is **per-run** (includes the runId) because each run needs its own isolated event stream. The source, dest, and fail topics are per-pipeline and persist across runs.

The default source topic name is built from the pipeline name, which is validated to contain only safe characters (`[A-Za-z\d._-]+`). A name set with `kafka.sourceTopic` is validated the same way, and for length (at most 249 characters): it is always the literal name of one topic, and `.` in it is a literal dot. A Worker or `WorkerIndexer` subscribes to it by name, unless `kafka.sourceTopicPattern` is set, in which case it subscribes by that pattern (a Java regex) instead. When both are set, the pattern must match the topic `kafka.sourceTopic` names. A Runner's publisher (`KafkaPublisherMessenger`) writes only to the named topic, and fails at startup when `kafka.sourceTopicPattern` is set and does not match that topic, since Workers and WorkerIndexers sharing its config would never read what it publishes. It also fails at startup when the topic name is invalid. A standalone Worker fails at startup when the pattern matches `{pipeline}_dest`, the topic it writes to, since it would read its own output.

## KafkaDocument: Carrying Kafka Metadata

`KafkaDocument` extends `JsonDocument` to carry partition/offset/key metadata alongside document fields:

```java
public final class KafkaDocument extends JsonDocument {
    private String topic;
    private int partition;
    private long offset;
    private String key;

    public void setKafkaMetadata(String topic, int partition, long offset, String key) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.key = key;
    }
}
```

This metadata travels with the document through the pipeline. It's essential for the Hybrid mode where the Indexer needs to report back which offsets have been successfully processed.

Plain `Document` objects are written to Kafka. When deserialized, they come back as `KafkaDocument` instances, and the messenger that polled them attaches the topic, partition, offset and key of the `ConsumerRecord`. `KafkaDocument`'s API names no Kafka types, so the class loads without kafka-clients on the classpath.

A `KafkaDocument` is never equal to a plain `JsonDocument`, even with the same fields, because it also compares its Kafka metadata; equality is symmetric in both directions.

## Serializer/Deserializer

Documents are serialized as JSON using Jackson:

```java
public class KafkaDocumentSerializer implements Serializer<Document> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, Document doc) {
        if (doc == null) return null;
        return MAPPER.writeValueAsBytes(doc);
    }
}

public class KafkaDocumentDeserializer implements Deserializer<Document> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Document deserialize(String topic, byte[] data) {
        if (data == null) return null;
        return new KafkaDocument((ObjectNode) MAPPER.readTree(data));
    }
}
```

The deserializer always produces a `KafkaDocument` (even though the return type is `Document`). The Kafka metadata is set separately after deserialization via `setKafkaMetadata()`.

Custom serializers/deserializers can be specified via config:
```hocon
kafka.documentSerializer = "com.example.MySerializer"
kafka.documentDeserializer = "com.example.MyDeserializer"
```

## Document ID as Kafka Message Key

Documents are produced with their ID as the Kafka key:

```java
// In KafkaPublisherMessenger:
kafkaProducer.send(new ProducerRecord(sourceTopicName, document.getId(), document));

// In KafkaWorkerMessenger:
kafkaDocumentProducer.send(new ProducerRecord<>(destTopicName, document.getId(), document));
```

This provides **ordering guarantees**: all messages with the same key go to the same partition, ensuring that a document and its children are processed in order within a single partition. It also means that if the same document ID is published multiple times, all versions land on the same partition.

## Consumer Group Management

Each kind of component has its own consumer group, so that one joining or leaving doesn't rebalance the others:

| Component | Topic | Consumer group |
|---|---|---|
| Worker | Source | `kafka.consumerGroupId` |
| Indexer (distributed mode) | Destination | `<kafka.consumerGroupId>-indexer` |
| WorkerIndexer (hybrid mode) | Source | `kafka.consumerGroupId` |
| Publisher | Event | None: it is assigned the event topic's single partition directly |

If the group ID comes from `kafka.consumerPropertiesPath` or `kafka.consumer`, the Indexer's group is that ID plus `-indexer`. On a cluster with ACLs, allow both groups.

Members of a group share partitions, so adding more Workers increases parallelism (up to the number of partitions), and likewise for Indexers on the destination topic.

Each consumer gets a unique client ID to avoid Kafka warnings:
```java
String kafkaClientId = "com.kmwllc.lucille-worker-" + pipelineName + "-" + RandomStringUtils.randomAlphanumeric(8);
```

Key consumer settings:
```java
consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);          // One doc at a time
consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");  // Manual commits
```

## The `maxPollIntervalMs` Setting

```java
consumerProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 
    config.getInt("kafka.maxPollIntervalMs"));
```

This is the maximum time between `poll()` calls before Kafka considers the consumer dead and triggers a rebalance. It must be set higher than the longest expected document processing time. If a document takes longer to process than this interval, the consumer will be kicked from the group and the document will be reprocessed by another consumer.

The standalone Indexer does not poll while it waits on a bulk request, so the same limit applies to its sends. In Kafka's classic group protocol this setting is also the rebalance timeout: how long the coordinator waits for each member to rejoin. Before rejoining, the Indexer's revocation handler flushes its open batch and drains in-flight bulk requests so their offsets are committed. With `indexer.maxConcurrentBatches` greater than 1, the longest gap between polls is about two bulk requests (a delete-by-query waits for the in-flight requests, then runs its own), and the time from the start of a rebalance to rejoining is about three (the wait in progress, then the drain). The interval must therefore exceed about three times the slowest bulk request, including retries (about two at `maxConcurrentBatches` 1). Exceeding it evicts the Indexer, and the documents it had in progress are re-delivered rather than lost. A request still running at eviction can also finish after the new owner's replay and leave stale destination state, because same-document ordering is enforced within one Indexer only.

## Waiting on Revocation in Hybrid Mode

In a `WorkerIndexer` the worker thread owns the Kafka consumer and its paired Indexer sends the batches. By default, when a rebalance revokes a partition, the worker commits what the Indexer has reported, removes the partition's documents still in its queue and gives the partition up. It does not wait for documents the Indexer has already taken. A request in flight at that moment can't be recalled, so the search engine may apply it after the partition's next owner has indexed later records:

1. Worker A's Indexer sends a delete-by-query for a record of partition P. The request is slow.
2. P is revoked from A and assigned to worker B, which starts at the committed offset. It applies the same delete again, then a later record that writes a document the query matches.
3. A's request is applied. It removes the document B wrote.

The topic's last record for that document is a write, the index does not hold it, and nothing is delivered again to repair it. A late write or delete by id does the same harm when the documents carry no external version, or when the later record recreates a document with the same version.

`kafka.revocationWaitMs` closes this window. When it is set, a revocation:

1. removes the revoked partitions' documents still in the queue, so the Indexer takes no more of them;
2. waits, up to `kafka.revocationWaitMs`, until the Indexer has reported every document it had taken from those partitions, as sent or as not sent;
3. commits, so that the next owner starts after the records that completed during the wait.

The wait ends as soon as the last of those documents is reported, so a rebalance with nothing in flight is not slowed. If the bound passes first, the worker logs `Gave up waiting after kafka.revocationWaitMs` at WARN and hands the partitions over as it would without the setting.

Choosing a value:

* **Above `indexer.batchTimeoutMs` plus the slowest indexing request, retries included.** A document the Indexer has taken may still be in its open batch, which is sent when it fills or when the batch timeout passes.
* **Below `max.poll.interval.ms`, with room to spare.** The revocation runs inside the consumer's `poll()`, and a consumer that stays in it longer than `max.poll.interval.ms` is removed from its group. Startup fails if `kafka.revocationWaitMs` is not below it. The commit that follows the wait gets what is left of the interval, and at most `default.api.timeout.ms`. If nothing is left, the commit is skipped with a WARN and the documents completed during the wait are delivered again.

There is no wait when partitions are lost (they already have another owner) or when the `WorkerIndexer` shuts down. The standalone Indexer of distributed mode does not use this setting: it always finishes its in-flight batches before a handoff.

## Topic Creation

The event topic is created explicitly with exactly **one partition**. Its replication factor and `min.insync.replicas` come from `kafka.eventTopicReplicationFactor` and `kafka.eventTopicMinInsyncReplicas`. Both default to the broker's defaults (`default.replication.factor` and `min.insync.replicas`). On a multi-broker cluster whose defaults are too low for the event topic to survive a broker loss, set both:

```java
public static boolean createEventTopic(Config config, String pipelineName, String runId) {
    String eventTopicName = KafkaUtils.getEventTopicName(config, pipelineName, runId);

    // Single partition is critical for ordering
    // The broker's default replication factor, unless kafka.eventTopicReplicationFactor is set
    NewTopic eventTopic = newEventTopic(config, eventTopicName);

    try (Admin kafkaAdminClient = Admin.create(props)) {
        CreateTopicsResult result = kafkaAdminClient.createTopics(List.of(eventTopic));
        result.all().get();
    } catch (ExecutionException e) {
        if (e.getCause() instanceof TopicExistsException) {
            return false;  // Already exists, that's fine
        }
        throw e;
    }
    return true;
}
```

**Why single partition for events?** Multiple partitions could cause events to arrive out of order. If a child's FINISH event arrives before its CREATE event (because they're on different partitions), the Publisher's accounting logic would be corrupted. A single partition guarantees FIFO ordering.

The source and dest topics are NOT explicitly created by Lucille — they're expected to exist already or be auto-created by Kafka's broker configuration.

### Per-Run Event Topics in Batch Mode

In batch mode, each run gets its own event topic (e.g., `my_pipeline_event_c1d9413a-8191-4f4a-92bb-0fc42b5499e3`). Lucille creates this topic via the Kafka Admin API at the start of each run. This means:

- **Kafka Admin API access is required.** Lucille creates the event topic explicitly via the Admin API to guarantee it has exactly 1 partition (required for FIFO event ordering). Kafka's `auto.create.topics.enable` is NOT sufficient — auto-created topics use the broker's default partition count, which would create a multi-partition topic and break the Publisher's accounting logic. If your Kafka cluster requires separate admin credentials, provide them via `kafka.adminPropertiesPath`.
- **Each batch ingest produces a new topic.** Over time, event topics accumulate. Consider a retention policy or periodic cleanup of old event topics.
- **Each Publisher requires its own dedicated event topic.** There is no support for multiple Publishers sharing a single event topic and filtering events by run_id. The per-run topic IS the isolation mechanism.

**Do NOT set `kafka.eventTopic` in batch mode.** Setting a fixed event topic name would cause all runs to share one topic. If two runs overlap (e.g., launched via the RunnerManager API), their events would be interleaved on the same topic. Each Publisher would see events from the other run, corrupting its accounting and potentially declaring completion prematurely.

`kafka.eventTopic` is safe only in streaming mode, where there is no Publisher performing completion accounting.

This topic-creation requirement does not apply in streaming mode — when events are disabled (`kafka.events: false`) no event topic is needed, and when a fixed `kafka.eventTopic` is set the topic can be pre-created once and reused indefinitely.

## The Event Topic: Lifecycle Events

Events flow from Workers and Indexers back to the Publisher:

- **Worker → Event Topic**: `CREATE` (child document generated), `FAIL` (processing error), `DROP` (document dropped by stage)
- **Indexer → Event Topic**: `FINISH` (successfully indexed), `FAIL` (indexing error)

Events are serialized as JSON strings (not using the document serializer):

```java
// Producer uses StringSerializer for events
producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

// Sending an event
kafkaEventProducer.send(
    new ProducerRecord<>(confirmationTopicName, event.getDocumentId(), event.toString()));
```

The event consumer joins no consumer group and commits no offsets. Each run's event topic has one partition and is read only by that run's Publisher, so the Publisher reads it with `assign()`, from the beginning of the topic. With a fixed `kafka.eventTopic`, it starts at the end of the topic instead, skipping earlier runs' events. Keeping the Publisher out of every group means a run starting or ending does not rebalance the Workers or Indexers.

Duplicate events are handled gracefully by the Publisher's Bag-based accounting.

Events can be disabled entirely:
```hocon
kafka.events = false
```

When disabled, `createEventProducer()` returns null and all `sendEvent()` calls become no-ops. This is useful for Workers/Indexers that run independently without a Publisher waiting for completion.

### Enriching Events with Document Fields

By default an event identifies its document only by id (plus the run id, message, and Kafka source coordinates). A consumer of the event topic can optionally be given more context by copying selected fields from the source document onto each event. For example, copying a deletion marker field lets a `FINISH` event be read as "deleted from the search backend" rather than "indexed".

```hocon
kafka {
  event {
    includeFields: ["source", "filename", "deleted"]
    maxValuesPerField: 10     # optional
    maxValueLength: 1024      # optional
  }
}
```

The named fields appear in a nested `documentFields` object, with the same JSON shape they have in the document (single value vs. array, and value type). Fields that are absent from the document are omitted, and if none of the requested fields are present the event has no `documentFields` at all:

```json
{
  "type": "FINISH",
  "documentId": "doc-123",
  "runId": "c1d9413a-8191-4f4a-92bb-0fc42b5499e3",
  "message": "SUCCEEDED",
  "instant": "2026-11-18T14:48:00.123456Z",
  "documentFields": {
    "source": "s3://bucket/key",
    "deleted": true
  }
}
```

Only small, flat data is copied:

- **Copied:** strings, numbers, booleans, and arrays of those. An array of JSON strings is copied as an array of strings; the embedded JSON is never parsed.
- **Skipped:** null values, objects, nested arrays, arrays containing objects or nested arrays, and any string longer than `maxValueLength` (default 1024 characters). A skipped field is dropped entirely, never truncated, so a consumer never sees a partial value (for example, a cut-off JSON string). Lucille logs a warning the first time each field is skipped, and stays quiet after that.
- **Capped:** an array with more than `maxValuesPerField` values is cut to its first `maxValuesPerField` values. Without this setting arrays are copied in full.

These limits exist because the event topic is how the Publisher does run accounting. Event metadata is optional, and it must never be able to cause a Kafka failure that compromises that accounting. A very large or deeply nested value could exceed the producer's maximum request size and make an event send fail, so enrichment is restricted to bounded, flat data. The limits apply per value, not to the event as a whole: listing many large fields in `includeFields` can still produce a large event, so keep the list short and the values small.

Enrichment applies to events sent by Kafka-backed Workers and Indexers (including the hybrid messengers). Local mode does not send events to Kafka, so these settings have no effect there. Settings are read when the Worker or Indexer starts; changing them requires a restart. `maxValuesPerField` and `maxValueLength` must be at least 1, and unknown keys inside `kafka.event` are rejected when the config is validated.

### Event Topic Naming in Streaming Mode

In streaming mode (no Runner, no Publisher), documents arrive from an external system without a `run_id` field. Since the default event topic name is `{pipeline}_event_{runId}`, a null run_id produces a topic named `{pipeline}_event_null`. This is functional but awkward.

To avoid this, use `kafka.eventTopic` to set a fixed topic name:

```hocon
kafka {
  events: true
  eventTopic: "lucille_events"  # fixed name, independent of run_id
}
```

When `kafka.eventTopic` is set, all events go to that single topic regardless of the document's run_id. This is safe in streaming mode because there is no Publisher performing per-run completion accounting. In batch mode with a Runner, do NOT set `kafka.eventTopic` — the per-run topic isolation is essential for correct completion detection.

| Mode | Recommended Setting |
|---|---|
| Batch (with Runner) | Omit `kafka.eventTopic` — let Lucille create per-run topics automatically |
| Streaming, no event tracking needed | `kafka.events: false` |
| Streaming, external event consumer | `kafka.eventTopic: "my_fixed_topic"` |

See [Streaming Mode Configuration]({{< relref "docs/operations/deployment" >}}) for the full streaming setup.

## The Fail Topic (Dead Letter Queue)

The fail topic (`{pipeline}_fail`, or the name set with `kafka.failTopic`) acts as a dead letter queue. Documents here can be inspected, fixed, and replayed. Documents are sent to it in three cases:

- A Worker sends a document whose retry count (tracked in ZooKeeper) exceeds `worker.maxRetries`.
- With `worker.sendFailedDocsToTopic`, a Worker copies a document that fails during pipeline processing.
- With `indexer.sendFailedDocsToTopic`, an Indexer copies a document that fails to index.

Workers and Indexers resolve the topic name the same way, once at startup, so with the same config they always write to the same topic. `kafka.failTopic` must be a literal topic name (letters, digits, `.`, `_` and `-`, at most 249 characters); any other value fails at startup.

A messenger for which the fail topic is enabled checks at construction that the topic exists (`KafkaUtils.requireFailTopic`, which asks the producer for the topic's partitions), so a missing topic stops a Worker or Indexer at startup instead of when its first document fails. Lucille does not create the fail topic; on a broker that auto-creates topics, the check creates it.

Each send waits for the broker to acknowledge the record. See [The Fail Topic]({{< relref "docs/architecture/internals/error-handling#the-fail-topic-dead-letter-queue" >}}) for the failure metadata stamped on each document and for what happens when the fail topic can't take one.

## Kafka Configuration Options

All Kafka settings live under the `kafka` config prefix:

| Config Key | Purpose | Required |
|-----------|---------|----------|
| `kafka.bootstrapServers` | Kafka broker addresses | Yes (unless using property files) |
| `kafka.securityProtocol` | Security protocol (PLAINTEXT, SSL, SASL_SSL, etc.) for consumers, producers and the admin client, unless a property file is used for that client | No |
| `kafka.consumerGroupId` | Consumer group for Workers. Indexers use this name plus `-indexer` | Yes |
| `kafka.maxPollIntervalMs` | Max time between polls before rebalance | Yes |
| `kafka.pollIntervalMs` | How long each consumer poll blocks waiting for records | No (default: 2000) |
| `kafka.revocationWaitMs` | In a `WorkerIndexer`, how long a worker waits on partition revocation for its Indexer to finish the documents it has taken from the revoked partitions (see [Waiting on Revocation in Hybrid Mode](#waiting-on-revocation-in-hybrid-mode)) | No (default: 0, no wait) |
| `kafka.maxRequestSize` | Max message size in bytes | Yes |
| `kafka.metadataMaxAgeMs` | Metadata cache TTL | No (default: 30000) |
| `kafka.sourceTopic` | Override source topic name | No |
| `kafka.sourceTopicPattern` | Java regex of the source topics a Worker or `WorkerIndexer` reads, in place of `kafka.sourceTopic` | No |
| `kafka.eventTopic` | Override event topic name | No |
| `kafka.failTopic` | Override fail topic name, for Workers and Indexers | No (default: `{pipeline}_fail`) |
| `kafka.eventTopicReplicationFactor` | Replication factor of the event topic Lucille creates | No (default: the broker's default) |
| `kafka.eventTopicMinInsyncReplicas` | `min.insync.replicas` of the event topic Lucille creates | No (default: the broker's default) |
| `kafka.events` | Enable/disable event production | No (default: true) |
| `kafka.event.includeFields` | Source-document fields to copy onto events as `documentFields` (see [Enriching Events with Document Fields](#enriching-events-with-document-fields)) | No (default: none) |
| `kafka.event.maxValuesPerField` | Max number of values copied from a multi-valued field (at least 1) | No (default: no cap) |
| `kafka.event.maxValueLength` | Max length in characters of any copied string value (at least 1); fields with longer values are skipped | No (default: 1024) |
| `kafka.documentSerializer` | Custom serializer class | No |
| `kafka.documentDeserializer` | Custom deserializer class. It must return `KafkaDocument` instances and accept Lucille's native Document JSON, the format Workers publish to the destination topic. Extend `KafkaDocumentDeserializer` or wrap its result | No |
| `kafka.consumerPropertiesPath` | Path to external consumer properties. Must set `enable.auto.commit=false`, and leave `max.poll.records` unset or `1`. `auto.offset.reset` defaults to `earliest` when the file leaves it unset | No |
| `kafka.producerPropertiesPath` | Path to external producer properties | No |
| `kafka.adminPropertiesPath` | Path to external admin properties | No |
| `kafka.consumer` | Arbitrary properties for consumer | No |
| `kafka.producer` | Arbitrary properties for producer | No |
| `kafka.admin` | Arbitrary properties for admin | No |

As a convenience, in your Config, you can also include additional properties for consumers, producers, and admin under
`kafka.consumer`, `kafka.producer`, and `kafka.admin`, respectively. This allows you to use HOCON's environment variable 
resolution for your Kafka properties. Additionally, properties declared here _will_ override any values declared in a 
`consumerPropertiesPath`, `producerPropertiesPath`, or `adminPropertiesPath`.

Use the Kafka client's property names. A dotted name can be written quoted or unquoted; both reach the client as the
same property:

```hocon
kafka.producer {
  linger.ms: 5                # HOCON reads this as linger { ms: 5 }
  "compression.type": "lz4"   # quoted keys work too
}
```

Properties declared here, quoted or not, override the defaults Lucille sets on the client, such as `auto.offset.reset`
and `max.poll.interval.ms` for consumers. A few values are fixed by Lucille and cannot be changed this way: the value
serializer and deserializer, `enable.idempotence` on producers, and `enable.auto.commit`, which Lucille sets to `false`
on the consumer that reads the event topic (it joins no group and commits nothing) and requires to be `false` on the
consumers that read documents (a config that sets it to `true` fails at startup).

Setting one property both ways with different values is an error. Keys are passed through to the client as given, so
serializers, interceptors, and other plugins can read their own; the Kafka client logs any key it does not use.

## Partitions and Parallelism

The relationship between Kafka partitions and Lucille parallelism:

- **Source topic partitions** determine max Worker parallelism. With 8 partitions, at most 8 Workers can consume concurrently (within the same consumer group).
- **Dest topic partitions** determine max Indexer parallelism. Same principle.
- **Event topic** always has 1 partition (ordering requirement).

To scale Workers: increase source topic partitions and add more Worker processes/threads.

Lucille polls one record at a time (`MAX_POLL_RECORDS_CONFIG = 1`) to ensure fine-grained offset control and prevent one slow document from blocking a batch.

### Important: Source Topic Partition Count and Worker Threads

Lucille does **not** automatically create the source or dest topics. It only explicitly creates the event topic (with 1 partition for ordering). The source and dest topics are either:
- Pre-created by an administrator with the desired partition count, or
- Auto-created by Kafka when the Publisher first writes to them (if `auto.create.topics.enable=true` on the broker)

**The gotcha:** If Kafka auto-creates the source topic, the partition count is determined by the broker's `num.partitions` setting (default: **1**). This means that even if you configure `worker.threads: 8`, only 1 thread will receive documents — the other 7 will join the consumer group but sit idle because there's only 1 partition to assign.

Lucille does not validate at startup that the source topic has enough partitions for the configured number of worker threads. Excess consumers are simply idle — they don't error out.

**How to avoid this:**
- **Pre-create the source topic** with the desired partition count before running Lucille:
  ```bash
  kafka-topics.sh --create --topic my-pipeline_source \
    --partitions 8 --replication-factor 1 \
    --bootstrap-server kafka:9092
  ```
- **Or** configure the Kafka broker's `num.partitions` to a higher default (applies to all auto-created topics).
- **Rule of thumb:** Set the source topic partition count to at least the maximum total number of Worker threads you expect to run across all processes.

## External Property Files for Advanced Configuration

For complex Kafka setups (SASL, SSL, custom partitioners), external property files can be specified:

```hocon
kafka.consumerPropertiesPath = "/path/to/consumer.properties"
kafka.producerPropertiesPath = "/path/to/producer.properties"
kafka.adminPropertiesPath = "/path/to/admin.properties"
```

When a property file is specified, it completely replaces the programmatic configuration (except for `CLIENT_ID_CONFIG` which is always set). In a consumer properties file, `max.poll.records` must be unset or `1`: Workers, Indexers and the Runner's event consumer handle one record per poll, so Lucille sets it to `1` when it is unset and fails at startup on any other value. Lucille also sets `auto.offset.reset` to `earliest` when the file leaves it unset, as it does without a file, so a new consumer group starts at the beginning of its topic. This applies to every consumer built from the file, the Kafka connector's included. An explicit `latest` is kept; Workers and Indexers log it as a warning. `kafka.metadataMaxAgeMs` is not applied to a properties file: set `metadata.max.age.ms` in the file. The file is loaded via `FileContentFetcher` which supports local files and cloud storage (S3, Azure, GCP).

```java
private static Properties loadExternalProps(String filename, Config config) {
    try (Reader propertiesReader = FileContentFetcher.getOneTimeReader(filename, StandardCharsets.UTF_8.name(), config)) {
        Properties consumerProps = new Properties();
        consumerProps.load(propertiesReader);
        return consumerProps;
    }
}
```

## Offset Commit Strategies

Different components use different commit strategies:

| Component | Strategy | Rationale |
|-----------|----------|-----------|
| Worker (source) | `commitSync()` after processing | Minimize reprocessing after crash |
| Indexer (dest) | `commitSync()` when a batch completes, via `OffsetCommitTracker` | At-least-once: a crash redelivers uncommitted documents, which is safe because indexing is idempotent |
| Publisher (events) | None; reads its partition with `assign()` and no group | Each run's event topic is read only by its own Publisher |
| Hybrid Worker | `commitSync()` via `OffsetCommitTracker`, once its paired Indexer has reported everything a record sent for indexing complete (at once, for a record that sent nothing) | Only commit after the Indexer confirms; a rebalance never moves a committed offset back |

The Worker's synchronous commit ensures that if a Worker crashes, the document it was processing will be redelivered to another Worker. Without this, the document could be lost (committed but not processed).

The standalone Indexer commits when a batch completes, not when its documents are polled, so a crash after polling redelivers them instead of losing them. It commits a per-partition frontier that never passes a record whose batch has not completed. Its document consumer must set `enable.auto.commit=false` (Lucille fails at startup if it is unset or true), because auto-commit would commit at poll time. See [Delivery semantics]({{< relref "docs/operations/indexing-throughput#delivery-semantics-kafka-distributed-mode" >}}).

## Producer Behavior

### Fail-Fast Policy

Lucille treats Kafka communication failures as non-recoverable. If the Kafka producer reports that a send has permanently failed — after exhausting its own internal retries (bounded by `delivery.timeout.ms`, default 2 minutes) — the run aborts. Lucille does not implement application-level retry logic on top of the producer's built-in retry mechanism. The reasoning:

- The Kafka producer already retries transient failures (network blips, leader elections) internally and transparently. A failure that surfaces to Lucille means retries were exhausted or the error is non-retryable.
- A run that has lost documents to a broken messaging path cannot produce a correct result. Continuing would silently drop data.
- Simplicity: the framework does not attempt partial recovery or compensating transactions. A failed run is restarted from the beginning.

There are two exceptions. The first is a record the broker rejects as too large (`RecordTooLargeException`, raised when a serialized document exceeds `kafka.maxRequestSize` or the topic's `max.message.bytes`). That failure belongs to the document, not to the messaging path, and the producer can still send the next record. When it happens on one of the worker's document sends (forwarding a processed document to the indexer, or sending a document to the dead-letter queue), the worker fails that document with a FAIL event, commits its offset, and continues. The second is an Indexer's copy of a failed document to the fail topic, which is best-effort: if that copy fails for any reason, the Indexer logs it and goes on, since the document's FAIL event and the `FailedDocuments` log still record it. See [The Fail Topic]({{< relref "docs/architecture/internals/error-handling#the-fail-topic-dead-letter-queue" >}}). Every other failure, on any send path (publishing documents, forwarding processed documents to the indexer, sending events, and the Worker's sends to the dead-letter queue), aborts the run.

### Asynchronous vs. Synchronous Send Paths

Not all send paths use the same strategy. The choice depends on volume and whether offset-commit ordering is required.

| Path | Strategy | Rationale |
|------|----------|-----------|
| `KafkaPublisherMessenger.sendForProcessing` | **Asynchronous** — fire-and-forget with a callback; flushed at end of run | High volume. The publisher can emit thousands of documents per second. Blocking on each broker round trip would cap throughput at ~1 doc per RTT. |
| `KafkaWorkerMessenger.sendForIndexing` | **Synchronous** — `send().get()` | The source offset must not be committed until the processed document is durably on the dest topic. A synchronous ack guarantees this ordering. |
| Worker/Indexer `sendFailed` | **Synchronous** — `send().get()` | Rare path: only failed documents are sent, so async provides no meaningful benefit. The Worker commits the document's offset only after the copy is acknowledged. |
| Worker/Indexer `sendEvent` (single) | **Synchronous** — `send().get()` | Used for failure events and per-document cases. Low volume; per-document error attribution is straightforward when each send either succeeds or throws immediately. |
| Indexer `sendEvents` (batch) | **Asynchronous** — fire all sends with callbacks, flush once at end | After a successful index batch, completion events are sent for all documents in the batch. Sending them one-at-a-time with a broker round trip per event would add latency proportional to batch size. |

The synchronous paths call `.get()` on the returned `Future`, which blocks until the broker has acknowledged the record. No additional `flush()` is needed — the record is durably stored before execution continues.

### Error Surface Points (Publisher Path)

Because the publisher send path is asynchronous, a failure can occur after `sendForProcessing()` has returned. The error is surfaced in two places:

1. **At the start of the next `sendForProcessing()` call.** Before enqueuing a new record, the publisher checks whether a prior send failed (via a latched `AtomicReference<Exception>`). If so, it throws immediately. This prevents a connector from feeding documents to a destination that is no longer accepting them.

2. **In `PublisherMessenger.flush()`, called at the end of the publishing run.** This drains the producer's buffer (`kafkaProducer.flush()`) and then checks for any latched async failure. If the last document's send failed, this is where it surfaces.

In the first case the failure reaches the connector's `execute()` method as a `PublisherException` thrown by `Publisher.publish()`; in the second it is thrown as a `PublisherException` by `Publisher.flush()`, either when the connector calls it or when the framework flushes after `execute()` returns. Either way the run terminates.

### The `Publisher.publish()` Contract

A `PublisherException` thrown by `Publisher.publish()` represents a framework-level failure — the messaging infrastructure is unavailable or has rejected a record after exhausting retries. It is **non-recoverable** and **must not be caught or swallowed** by connectors.

Connectors that need to handle per-document errors (e.g., a malformed source record that cannot be converted into a Document) should do so *before* calling `publish()`. Once `publish()` is called, any exception means the run should terminate. Catching and continuing past such an exception leaves the run in an inconsistent state: the Publisher's document-tracking accounting assumes every published document will eventually receive a terminal event, and a silently dropped document can never satisfy that assumption.

```java
// CORRECT: handle document-construction errors before publish
try {
    Document doc = buildDocumentFromRecord(record);
    publisher.publish(doc);
} catch (DocumentBuildException e) {
    log.warn("Skipping malformed record: {}", record.getId(), e);
    // This is fine — the document was never published, so no tracking state is affected
}

// WRONG: catching publish failures
try {
    publisher.publish(doc);
} catch (Exception e) {
    log.warn("Failed to publish, continuing...", e);
    // DO NOT DO THIS — the run is now in an inconsistent state
}
```

### Idempotent Producer

All Kafka producers created by Lucille have `enable.idempotence=true` set explicitly. This setting is forced and cannot be overridden, even via `kafka.producerPropertiesPath`.

Why this matters: the asynchronous publish path sends multiple records without waiting for individual acknowledgments. The Kafka producer may have several batches in flight simultaneously (`max.in.flight.requests.per.connection` defaults to 5). Without idempotence, if a batch fails and is retried, it can land *after* a later batch that was already acknowledged — reordering records within a partition.

Since documents are keyed by their document ID, all operations on the same document land on the same partition. If a connector publishes a create and then a delete for the same document ID, reordering would apply the delete before the create, leaving the document in the wrong state. The idempotent producer prevents this by assigning sequence numbers that the broker uses to deduplicate retries and reject out-of-order batches.

Forcing idempotence also implicitly sets `acks=all` (the record must be replicated to all in-sync replicas before being acknowledged). This is the correct setting for Lucille: the Publisher stops tracking a document once the producer reports it accepted, so "accepted" must mean "durably replicated."

### Buffer Memory

The producer's `buffer.memory` controls the total bytes the accumulator can hold across all partitions — it bounds how many records can be waiting to be sent at any given time. This is unrelated to `max.request.size`, which bounds the size of a single record.

- `buffer.memory` defaults to 32 MB (Kafka's own default since 0.9.0.0), or to `kafka.maxRequestSize` if that exceeds 32 MB. This ensures a single oversized record can always fit in the accumulator while providing adequate space for async send batching.
- The Kafka producer property `max.request.size` is set from the Lucille config key `kafka.maxRequestSize` — it controls the maximum size of a single produce request sent to the broker.
