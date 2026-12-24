package com.kmwllc.lucille.message;

import com.codahale.metrics.Timer;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Event;
import com.kmwllc.lucille.core.EventFieldConfig;
import com.kmwllc.lucille.core.KafkaDocument;
import com.typesafe.config.Config;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;

public class KafkaWorkerMessenger implements WorkerMessenger {

  private static final Logger log = LoggerFactory.getLogger(KafkaWorkerMessenger.class);

  // This messenger keeps no state per partition, so there is nothing to do on a rebalance.
  // Kept out of KafkaUtils, which must load without kafka-clients on the classpath (see KafkaIndependenceTest).
  private static final ConsumerRebalanceListener NO_OP_REBALANCE_LISTENER = new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
    }
  };

  private final Consumer<String, KafkaDocument> sourceConsumer;
  private final KafkaProducer<String, Document> kafkaDocumentProducer;
  private final String failTopic;
  private final KafkaProducer<String, String> kafkaEventProducer;
  private final Config config;
  private final Duration pollInterval;
  private final String pipelineName;
  private final EventFieldConfig eventFieldConfig;
  private final DeserializationErrorHandler deserializationErrorHandler;
  private final KafkaConsumerMetrics consumerMetrics;
  // Whether the consumer's position may have moved since the last successful commit: set when a poll returns a record or
  // a poll skips an undeserializable one. The Worker commits after every empty poll, so without this an idle worker would
  // send a commit to the broker every poll interval.
  private boolean positionAdvanced = false;

  public KafkaWorkerMessenger(Config config, String pipelineName) {
    this(config, pipelineName, createSourceConsumer(config, pipelineName));
  }

  private static Consumer<String, KafkaDocument> createSourceConsumer(Config config, String pipelineName) {
    // append random string to kafka client ID to prevent kafka from issuing a warning when multiple consumers
    // with the same client ID are started in separate worker threads
    String kafkaClientId = "com.kmwllc.lucille-worker-" + pipelineName + "-" + RandomStringUtils.randomAlphanumeric(8);
    return KafkaUtils.createDocumentConsumer(config, kafkaClientId);
  }

  // takes the source consumer, so tests can supply one
  KafkaWorkerMessenger(Config config, String pipelineName, Consumer<String, KafkaDocument> sourceConsumer) {
    // Everything is built inside one guard: a failure part way through (an invalid topic name or setting, a missing
    // fail topic) leaves the caller no messenger to close, so the clients built so far are closed here.
    try {
      // the consumer first, so that it is closed whatever fails after this
      this.sourceConsumer = sourceConsumer;
      this.config = config;
      this.pollInterval = KafkaUtils.getPollInterval(config);
      this.pipelineName = pipelineName;
      this.eventFieldConfig = EventFieldConfig.fromConfig(config);
      this.failTopic = KafkaUtils.getFailTopicName(config, pipelineName);
      this.kafkaDocumentProducer = KafkaUtils.createDocumentProducer(config);
      this.kafkaEventProducer = KafkaUtils.createEventProducer(config);
      KafkaUtils.requireSourceTopicPatternExcludesDestTopic(pipelineName, config);
      KafkaUtils.subscribeToSource(sourceConsumer, pipelineName, config, NO_OP_REBALANCE_LISTENER);
      this.deserializationErrorHandler =
          new DeserializationErrorHandler(config, sourceConsumer);
      this.consumerMetrics = KafkaConsumerMetrics.forWorker(pipelineName);

      // this messenger always has a document producer, but only sends to the fail topic when it is enabled
      if (KafkaUtils.workerFailTopicEnabled(config)) {
        KafkaUtils.requireFailTopic(kafkaDocumentProducer, failTopic, config, KafkaUtils.workerFailTopicSettings(config));
      }
    } catch (Throwable t) {
      KafkaUtils.closeAfterFailedConstruction(t, this::close);
      throw t;
    }
  }

  /**
   * Polls for a document that is waiting to be processed by the pipeline. The poll is timed (see
   * {@link KafkaConsumerMetrics}).
   */
  @Override
  public Document pollDocToProcess() throws MessengerException {
    ConsumerRecords<String, KafkaDocument> consumerRecords;
    try (Timer.Context ignored = consumerMetrics.timePoll()) {
      consumerRecords = sourceConsumer.poll(pollInterval);
    } catch (RecordDeserializationException e) {
      // throws unless configured to skip; the Worker commits the advanced position when we return null
      deserializationErrorHandler.handleOrThrow(e);
      positionAdvanced = true;
      return null;
    }
    KafkaUtils.validateAtMostOneRecord(consumerRecords);
    if (consumerRecords.count() > 0) {
      positionAdvanced = true;
      ConsumerRecord<String, KafkaDocument> record = consumerRecords.iterator().next();
      deserializationErrorHandler.onSuccessfulPoll(record);
      KafkaDocument doc = record.value();
      if (doc == null) {
        // the Worker commits the advanced position when we return null
        KafkaUtils.logSkippedNullRecord(record);
        return null;
      }
      doc.setKafkaMetadata(record.topic(), record.partition(), record.offset(), record.key());
      return doc;
    }
    return null;
  }

  @Override
  public void commitPendingDocOffsets() {
    // Called after the documents made from the polled record have been sent to the destination topic, each send waiting for
    // the broker's acknowledgment, so the record is safe to commit. The commit is synchronous, so that a worker crash or a
    // consumer group rebalance re-processes as few records as possible. The commit is timed, and counted if it throws.
    // Skipped when nothing has been polled since the last successful commit; a failed commit is retried on the next call.
    if (!positionAdvanced) {
      return;
    }
    consumerMetrics.commit(() -> sourceConsumer.commitSync());
    positionAdvanced = false;
  }

  /**
   * Sends a processed document to the appropriate destination for documents waiting to be indexed.
   *
   */
  @Override
  public void sendForIndexing(Document document) throws MessengerException {
    try {
      kafkaDocumentProducer.send(
          new ProducerRecord<>(KafkaUtils.getDestTopicName(pipelineName), document.getId(), document)).get();
    } catch (ExecutionException e) {
      throw KafkaUtils.toMessengerException("Sending document " + document.getId() + " for indexing", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new MessengerException("Sending document " + document.getId() + " for indexing was interrupted", e);
    }
  }

  public void sendFailed(Document document) throws MessengerException {
    KafkaUtils.sendToFailTopic(kafkaDocumentProducer, failTopic, document);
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
      kafkaEventProducer.send(
          new ProducerRecord<>(confirmationTopicName, event.getDocumentId(), event.toString())).get();
    } catch (ExecutionException e) {
      throw KafkaUtils.toMessengerException("Sending " + event.getType() + " event for document " + event.getDocumentId(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new MessengerException("Sending " + event.getType() + " event for document " + event.getDocumentId() + " was interrupted", e);
    }
  }

  @Override
  public void close() {
    if (sourceConsumer != null) {
      sourceConsumer.close();
    }
    if (kafkaDocumentProducer != null) {
      kafkaDocumentProducer.close();
    }
    if (kafkaEventProducer != null) {
      kafkaEventProducer.close();
    }
  }

}
