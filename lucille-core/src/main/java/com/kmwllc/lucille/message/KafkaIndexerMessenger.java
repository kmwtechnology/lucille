package com.kmwllc.lucille.message;

import com.codahale.metrics.Timer;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Event;
import com.kmwllc.lucille.core.EventFieldConfig;
import com.kmwllc.lucille.core.KafkaDocument;
import com.typesafe.config.Config;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

public class KafkaIndexerMessenger implements IndexerMessenger {

  private static final Logger log = LoggerFactory.getLogger(KafkaIndexerMessenger.class);
  private final Consumer<String, KafkaDocument> destConsumer;
  private final KafkaProducer<String, String> kafkaEventProducer;
  // only created when the fail topic is enabled, so an indexer that doesn't use it needs no document producer config
  private final KafkaProducer<String, Document> failTopicProducer;
  private final String failTopic;
  private final String pipelineName;
  private final Config config;
  private final EventFieldConfig eventFieldConfig;

  // Tracks destination-topic offsets and commits them on batch completion (at-least-once). See OffsetCommitTracker.
  private final OffsetCommitTracker offsetCommitTracker;

  private final DeserializationErrorHandler deserializationErrorHandler;
  private final Duration pollInterval;
  // poll and commit timing; the commits are made, and so timed, by the OffsetCommitTracker
  private final KafkaConsumerMetrics consumerMetrics;

  // The consumer's max.poll.interval.ms, and when the last poll() that has returned was entered. Once the consumer has
  // gone that long without polling it has left its group, and its partitions may be assigned elsewhere, so ownsInput
  // stops confirming ownership. The time is taken just before the consumer's own poll timer resets, so this deadline
  // expires no later than the consumer's; and it is published only once the poll returns, after any rebalance callback
  // has dropped lost partitions, so a poll that rejoins the group after an eviction does not confirm the old
  // assignment while it is still in progress. Written on the indexer thread, read from send threads.
  private final long maxPollIntervalNanos;
  private volatile long lastReturnedPollStartNanos = System.nanoTime();

  public KafkaIndexerMessenger(Config config, String pipelineName) {
    this(config, pipelineName, KafkaUtils.createIndexerDocumentConsumer(config, "com.kmwllc.lucille-indexer-" + pipelineName));
  }

  // For tests: allows a MockConsumer (or other test double) to be supplied in place of the real Kafka consumer.
  KafkaIndexerMessenger(Config config, String pipelineName, Consumer<String, KafkaDocument> destConsumer) {
    this(config, pipelineName, destConsumer, KafkaUtils.getMaxPollInterval(config));
  }

  // For tests: also allows the max poll interval to be set independently of the consumer's config.
  KafkaIndexerMessenger(Config config, String pipelineName, Consumer<String, KafkaDocument> destConsumer,
      Duration maxPollInterval) {
    // Everything is built inside one guard: a failure part way through (an invalid topic name or setting, a missing
    // fail topic) leaves the caller no messenger to close, so the clients built so far are closed here.
    try {
      // the consumer first, so that it is closed whatever fails after this
      this.destConsumer = destConsumer;
      this.pipelineName = pipelineName;
      this.maxPollIntervalNanos = maxPollInterval.toNanos();
      this.consumerMetrics = KafkaConsumerMetrics.forIndexer(pipelineName);
      this.offsetCommitTracker = new OffsetCommitTracker(destConsumer, consumerMetrics);
      this.destConsumer.subscribe(Collections.singletonList(KafkaUtils.getDestTopicName(pipelineName)),
          offsetCommitTracker.rebalanceListener());
      this.kafkaEventProducer = KafkaUtils.createEventProducer(config);
      this.failTopic = KafkaUtils.getFailTopicName(config, pipelineName);
      this.failTopicProducer = KafkaUtils.indexerFailTopicEnabled(config) ? KafkaUtils.createDocumentProducer(config) : null;
      this.config = config;
      this.eventFieldConfig = EventFieldConfig.fromConfig(config);
      this.deserializationErrorHandler =
          new DeserializationErrorHandler(config, destConsumer);
      this.pollInterval = KafkaUtils.getPollInterval(config);

      if (failTopicProducer != null) {
        KafkaUtils.requireFailTopic(failTopicProducer, failTopic, config, KafkaUtils.INDEXER_FAIL_TOPIC_SETTING);
      }
    } catch (Throwable t) {
      KafkaUtils.closeAfterFailedConstruction(t, this::close);
      throw t;
    }
  }

  /**
   * Polls for a document that has been processed by the pipeine and is waiting to be indexed.
   */
  @Override
  public Document pollDocToIndex() throws MessengerException {
    // This is the only place the consumer is polled during a run, so it is the only place (besides close()) a rebalance
    // callback, and with it the pre-revocation hook, can run. The Indexer calls this from its run loop, never while
    // dispatching or draining a batch, so the hook never re-enters the dispatcher.
    ConsumerRecords<String, KafkaDocument> consumerRecords;
    long pollStartNanos = System.nanoTime();
    try (Timer.Context ignored = consumerMetrics.timePoll()) {
      consumerRecords = destConsumer.poll(pollInterval);
    } catch (RecordDeserializationException e) {
      // Throws unless configured to skip. Nothing is committed here: committing the consumer's position would commit
      // past documents still in the open batch or in flight. The skipped offset is never recorded as polled, so the
      // commit frontier moves past it once the surrounding documents complete; until then, a restart re-reads (and
      // skips) it again.
      deserializationErrorHandler.handleOrThrow(e);
      return null;
    } finally {
      lastReturnedPollStartNanos = pollStartNanos;
    }
    KafkaUtils.validateAtMostOneRecord(consumerRecords);
    // Any rebalance callback has run, so ownership of the partitions of batches that were not sent is now known.
    Set<TopicPartition> rewound = offsetCommitTracker.rewindUnsent();
    if (consumerRecords.count() > 0) {
      // Offsets are not committed here. Committing at poll, before the document is indexed, is at-most-once: a crash
      // after the commit but before indexing would skip the document entirely. Instead the offset is committed in
      // batchComplete, once the document has been indexed and its events emitted (at-least-once).
      ConsumerRecord<String, KafkaDocument> record = consumerRecords.iterator().next();
      if (rewound.contains(new TopicPartition(record.topic(), record.partition()))) {
        // The partition was just seeked back below this record, which will be polled again in order.
        return null;
      }
      deserializationErrorHandler.onSuccessfulPoll(record);
      KafkaDocument doc = record.value();
      doc.setKafkaMetadata(record.topic(), record.partition(), record.offset(), record.key());
      // Record the polled offset, so the commit frontier can advance across it once its batch completes.
      offsetCommitTracker.recordPolled(new TopicPartition(record.topic(), record.partition()), record.offset());
      return doc;
    }
    return null;
  }

  // Commits offsets on batch completion (not at poll), so it is safe for concurrent batches.
  @Override
  public boolean commitsOnBatchCompletion() {
    return true;
  }

  // Registers the Indexer's flush-and-drain action, run from the OffsetCommitTracker's revocation callback (on the
  // indexer thread, inside the poll() in pollDocToIndex or close()) before offsets are committed and the partition is
  // handed off.
  @Override
  public void setPreRevocationHook(Runnable hook) {
    offsetCommitTracker.setPreRevocationHook(hook);
  }

  // Ownership is confirmed only while the consumer is within its poll deadline and the document's offset is still
  // outstanding (polled since the partition was last assigned here, and not completed). Called from send threads.
  @Override
  public boolean ownsInput(Document doc) {
    if (System.nanoTime() - lastReturnedPollStartNanos >= maxPollIntervalNanos) {
      return false;
    }
    if (!(doc instanceof KafkaDocument kafkaDoc)) {
      return true;
    }
    return offsetCommitTracker.isOutstanding(new TopicPartition(kafkaDoc.getTopic(), kafkaDoc.getPartition()),
        kafkaDoc.getOffset());
  }

  @Override
  public void batchNotSent(List<Document> batch) {
    offsetCommitTracker.batchNotSent(batch);
  }

  // The destination-topic partitions currently assigned to this consumer. Package-private for tests that drive real
  // rebalances and need to observe when the assignment has settled.
  Set<TopicPartition> assignment() {
    return destConsumer.assignment();
  }

  @Override
  public void sendEvent(Document document, String message, Event.Type type) throws MessengerException {
    if (kafkaEventProducer == null) {
      return;
    }
    Event event = new Event(document, message, type, eventFieldConfig);
    sendEvent(event);
  }


  /**
   * Sends an Event relating to a Document to the appropriate location for Events.
   *
   */
  @Override
  public void sendEvent(Event event) throws MessengerException {
    if (kafkaEventProducer == null) {
      return;
    }
    String confirmationTopicName = KafkaUtils.getEventTopicName(config, pipelineName, event.getRunId());
    try {
      kafkaEventProducer.send(new ProducerRecord<>(confirmationTopicName, event.getDocumentId(), event.toString())).get();
    } catch (ExecutionException e) {
      throw KafkaUtils.toMessengerException("Sending " + event.getType() + " event for document " + event.getDocumentId(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new MessengerException("Sending " + event.getType() + " event for document " + event.getDocumentId() + " was interrupted", e);
    }
  }

  @Override
  public void sendEvents(List<Document> documents, String message, Event.Type type) throws MessengerException {
    if (kafkaEventProducer == null || documents.isEmpty()) {
      return;
    }

    AtomicReference<Exception> sendException = new AtomicReference<>();

    for (Document document : documents) {
      Event event = new Event(document, message, type, eventFieldConfig);
      String confirmationTopicName = KafkaUtils.getEventTopicName(config, pipelineName, event.getRunId());
      kafkaEventProducer.send(
          new ProducerRecord<>(confirmationTopicName, event.getDocumentId(), event.toString()),
          (metadata, exception) -> {
            if (exception != null) {
              log.error("Failed to send event for doc: {}", event.getDocumentId(), exception);
              sendException.compareAndSet(null, exception);
            }
          });
    }

    kafkaEventProducer.flush();

    Exception e = sendException.get();
    if (e != null) {
      throw new MessengerException("Failed to send one or more events", e);
    }
  }

  @Override
  public void sendFailed(Document document) throws MessengerException {
    KafkaUtils.sendToFailTopic(failTopicProducer, failTopic, document);
  }

  @Override
  public void close() {
    try {
      // Commit offsets of batches completed but not yet committed, so a clean shutdown does not force their re-delivery.
      // the tracker is null only when the constructor failed before creating it
      if (offsetCommitTracker != null) {
        offsetCommitTracker.commitOnClose();
      }
      if (destConsumer != null) {
        destConsumer.close();
      }
    } finally {
      if (kafkaEventProducer != null) {
        kafkaEventProducer.close();
      }
      if (failTopicProducer != null) {
        failTopicProducer.close();
      }
    }
  }

  /**
   * Commits the destination-topic offsets of a completed batch, on batch completion rather than at poll (at-least-once
   * delivery). The offset bookkeeping, including rebalance safety and failed-commit retry, lives in
   * {@link OffsetCommitTracker}.
   */
  @Override
  public void batchComplete(List<Document> batch) {
    if (batch.isEmpty()) {
      return;
    }
    offsetCommitTracker.batchCompleted(batch);
  }

}
