package com.kmwllc.lucille.message;

import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.codahale.metrics.Timer;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Event;
import com.kmwllc.lucille.core.EventFieldConfig;
import com.kmwllc.lucille.core.KafkaDocument;
import com.kmwllc.lucille.util.LogUtils;
import com.typesafe.config.Config;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * A WorkerMessenger for hybrid mode: reads documents from a Kafka source topic and hands them to a co-located Indexer
 * through an in-memory queue. Its {@link HybridIndexerMessenger} reports each batch back once it completes, and the
 * source offsets are committed by an {@link OffsetCommitTracker}, as the standalone Indexer commits destination offsets:
 * a frontier that never passes an unfinished record and never moves backwards across a rebalance. The tracker also
 * answers the paired Indexer's ownership check before each send.
 *
 * <p> A record is finished once the worker has processed it and every document it sent for indexing (the record itself,
 * children a stage created, or both) has been reported complete. A record that sends nothing, because the pipeline
 * dropped or failed it or it went to the dead letter queue, is finished as soon as the worker is done with it, which is
 * when the worker polls again or commits. For one record, the sequence is:
 * <ol>
 *   <li>{@link #pollDocToProcess()} first finishes the worker's processing of the previous record (step 4), then polls
 *   one record, records its offset in the tracker as polled, and starts the record's count at 1, for the worker's
 *   processing of it.</li>
 *   <li>As the worker runs the pipeline, each {@link #sendForIndexing} queues a document for the Indexer, notes which
 *   record it came from, and adds 1 to that record's count.</li>
 *   <li>On the Indexer's thread, {@code batchCompleted} only queues the batch for the worker thread. Nothing is counted
 *   or committed yet.</li>
 *   <li>{@link #commitPendingDocOffsets()}, which the worker calls after each record, subtracts the 1 for the worker's
 *   processing, then applies the queued batches, subtracting 1 for each document in them. A record whose count reaches
 *   0 is finished, and the tracker marks its offset complete. Finally the tracker commits its frontier, if it moved.</li>
 * </ol>
 * The count can't reach 0 while the worker is still sending a record's documents, because the 1 for its processing is
 * only subtracted after the worker has sent them all, and a batch is only applied on the worker thread, after the sends
 * it reports were counted.
 *
 * <p> The consumer, the tracker and the rebalance callbacks all run on the worker thread. The Indexer's reports cross
 * threads through a queue that the worker thread drains before each poll, before each commit and on revocation.
 *
 * <p> When partitions are revoked, lost or rewound, the documents from them that are still waiting in the queue,
 * children included, are removed, so that the partition's next owner processes and indexes them instead of both
 * consumers doing so. Each such partition also starts a new epoch. A record polled in an earlier epoch can no longer
 * finish, and the ownership check fails for every document sent from it, children included, including any the Indexer
 * has already taken into a batch.
 *
 * <p> Internal to Lucille: {@link com.kmwllc.lucille.core.WorkerIndexer} creates it, sharing its document queue with a
 * {@link HybridIndexerMessenger}. It is public only because the two are in different packages.
 *
 * <p> Registers the Worker consumer's poll and commit metrics (see {@link KafkaConsumerMetrics}) and, in the shared
 * registry ({@link LogUtils#METRICS_REG}), {@code <pipeline>.hybrid.indexerQueue.full} (Meter): documents that found the
 * indexer queue full and had to wait for space. It is shared by every WorkerIndexer pair running
 * the pipeline in this JVM, so the value covers all of them.
 */
public class HybridWorkerMessenger implements WorkerMessenger {

  private static final Logger log = LoggerFactory.getLogger(HybridWorkerMessenger.class);

  public static final String INDEXER_QUEUE_FULL_SUFFIX = ".hybrid.indexerQueue.full";

  // at most one "indexer queue is full" warning per this interval
  static final long QUEUE_FULL_WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

  private final Consumer<String, KafkaDocument> sourceConsumer;
  private final KafkaProducer<String, String> kafkaEventProducer;
  // only created when the fail topic is enabled, so a worker that doesn't use it needs no document producer config
  private final KafkaProducer<String, Document> failTopicProducer;
  private final String failTopic;
  private final BlockingQueue<Document> pipelineDest;
  private final OffsetCommitTracker offsetCommitTracker;
  private final ConsumerRebalanceListener trackerListener;
  // The paired Indexer's reports of completed batches and of batches it did not send, waiting for the worker thread
  // A blocking queue, so that a revocation can wait on it (see awaitInFlight).
  private final BlockingQueue<BatchResult> batchResults = new LinkedBlockingQueue<>();

  // The record the worker is processing: returned by the last poll, which the worker has not yet followed with another
  // poll or a commit. Worker thread only.
  private PolledRecord current;
  // The record each document sent for indexing came from, by identity, since a child a stage created has no Kafka
  // metadata of its own. Removed once the Indexer has reported the document. Written on the worker thread; also read by
  // the ownership check, from the Indexer's send threads.
  private final Map<Document, PolledRecord> outputs = Collections.synchronizedMap(new IdentityHashMap<>());
  // Per partition, incremented each time the partition is revoked, lost or rewound. Absent means 0.
  private final Map<TopicPartition, Integer> epochs = new ConcurrentHashMap<>();

  // As in KafkaIndexerMessenger: once the worker has gone max.poll.interval.ms without polling it has left its group, so
  // ownsInput stops confirming ownership. Written on the worker thread, read from the Indexer's send threads.
  private final long maxPollIntervalNanos;
  // the consumer's default.api.timeout.ms, which a commit takes at most unless it is given less
  private final long defaultApiTimeoutNanos;
  // kafka.revocationWaitMs: how long a revocation waits for the Indexer to report the revoked partitions' documents it
  // has already taken. 0, the default, is no wait.
  private final long revocationWaitNanos;
  // set by close(), whose consumer.close() also revokes the partitions: a shutdown does not wait
  private boolean closing;
  private volatile long lastReturnedPollStartNanos = System.nanoTime();

  private final Config config;
  private final Duration pollInterval;
  private final String pipelineName;
  private final EventFieldConfig eventFieldConfig;
  private final DeserializationErrorHandler deserializationErrorHandler;

  private final KafkaConsumerMetrics consumerMetrics;
  private final Meter indexerQueueFull;
  // only the worker thread calls sendForIndexing, so this needs no synchronization
  private long lastQueueFullWarnNanos;
  private boolean warnedQueueFull = false;

  // takes the source consumer, so tests can supply one
  HybridWorkerMessenger(Config config, String pipelineName,
      BlockingQueue<Document> pipelineDest,
      Consumer<String, KafkaDocument> sourceConsumer) {
    // Everything is built inside one guard: a failure part way through (an invalid topic name or setting, a missing
    // fail topic) leaves the caller no messenger to close, so the clients built so far are closed here.
    try {
      // the consumer first, so that it is closed whatever fails after this
      this.sourceConsumer = sourceConsumer;
      this.config = config;
      this.pollInterval = KafkaUtils.getPollInterval(config);
      this.maxPollIntervalNanos = KafkaUtils.getMaxPollInterval(config).toNanos();
      this.revocationWaitNanos = KafkaUtils.getRevocationWait(config).toNanos();
      this.defaultApiTimeoutNanos = KafkaUtils.getDefaultApiTimeout(config).toNanos();
      this.pipelineName = pipelineName;
      this.pipelineDest = pipelineDest;
      this.consumerMetrics = KafkaConsumerMetrics.forWorker(pipelineName);
      this.offsetCommitTracker = new OffsetCommitTracker(sourceConsumer, consumerMetrics);
      this.trackerListener = offsetCommitTracker.rebalanceListener();
      if (revocationWaitNanos > 0) {
        offsetCommitTracker.setRevocationCommitTimeout(this::revocationCommitTimeout);
      }
      KafkaUtils.subscribeToSource(sourceConsumer, pipelineName, config, new RebalanceListener());
      this.kafkaEventProducer = KafkaUtils.createEventProducer(config);
      this.failTopic = KafkaUtils.getFailTopicName(config, pipelineName);
      this.failTopicProducer = KafkaUtils.workerFailTopicEnabled(config) ? KafkaUtils.createDocumentProducer(config) : null;
      this.eventFieldConfig = EventFieldConfig.fromConfig(config);
      this.deserializationErrorHandler =
          new DeserializationErrorHandler(config, sourceConsumer);

      MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
      this.indexerQueueFull = metrics.meter(pipelineName + INDEXER_QUEUE_FULL_SUFFIX);

      if (failTopicProducer != null) {
        KafkaUtils.requireFailTopic(failTopicProducer, failTopic, config, KafkaUtils.workerFailTopicSettings(config));
      }
    } catch (RuntimeException e) {
      throw KafkaUtils.closeAfterFailedConstruction(e, this::close);
    }
  }

  public HybridWorkerMessenger(Config config, String pipelineName, BlockingQueue<Document> pipelineDest) {
    this(config, pipelineName, pipelineDest, createSourceConsumer(config, pipelineName));
  }

  private static Consumer<String, KafkaDocument> createSourceConsumer(Config config, String pipelineName) {
    // append random string to kafka client ID to prevent kafka from issuing a warning when multiple consumers
    // with the same client ID are started in separate worker threads
    String kafkaClientId = "com.kmwllc.lucille-worker-" + pipelineName + "-" + RandomStringUtils.randomAlphanumeric(8);
    return KafkaUtils.createDocumentConsumer(config, kafkaClientId);
  }

  /**
   * Polls for a document that is waiting to be processed by the pipeline.
   *
   * Does not commit offsets.
   */
  @Override
  public KafkaDocument pollDocToProcess() throws MessengerException {
    // the worker polls again only once it is done with the previous record
    finishCurrent();
    // so that offsets the Indexer has reported as not sent can be checked by rewindUnsent below
    drainBatchResults();
    ConsumerRecords<String, KafkaDocument> consumerRecords;
    long pollStartNanos = System.nanoTime();
    // The consumer restarts its max.poll.interval.ms timer when poll() is called, and a revocation runs inside poll(), so
    // the ownership clock restarts here too. Otherwise a revocation that waits for the Indexer (kafka.revocationWaitMs)
    // would have its sends refused early, by however long the previous record took. Not once the interval has passed:
    // this consumer has then left its group, and must not confirm ownership again before the poll has returned.
    if (pollStartNanos - lastReturnedPollStartNanos < maxPollIntervalNanos) {
      lastReturnedPollStartNanos = pollStartNanos;
    }
    try (Timer.Context ignored = consumerMetrics.timePoll()) {
      consumerRecords = sourceConsumer.poll(pollInterval);
    } catch (RecordDeserializationException e) {
      // throws unless configured to skip. The skipped offset is never recorded as polled, so the commit frontier moves
      // past it once the surrounding documents complete; until then, a restart redelivers (and skips) it again.
      deserializationErrorHandler.handleOrThrow(e);
      return null;
    } finally {
      lastReturnedPollStartNanos = pollStartNanos;
    }
    KafkaUtils.validateAtMostOneRecord(consumerRecords);
    // Any rebalance callback has run, so ownership of the partitions of batches that were not sent is now known.
    Set<TopicPartition> rewound = offsetCommitTracker.rewindUnsent();
    // the queued documents of a rewound partition will be polled again
    purge(rewound);
    if (consumerRecords.count() > 0) {
      ConsumerRecord<String, KafkaDocument> record = consumerRecords.iterator().next();
      TopicPartition partition = new TopicPartition(record.topic(), record.partition());
      if (rewound.contains(partition)) {
        // The partition was just seeked back below this record, which will be polled again in order.
        return null;
      }
      deserializationErrorHandler.onSuccessfulPoll(record);
      KafkaDocument doc = record.value();
      if (doc == null) {
        // like an undeserializable record that is skipped, it is never recorded as polled, so the commit frontier moves
        // past it once the surrounding documents complete
        KafkaUtils.logSkippedNullRecord(record);
        return null;
      }
      doc.setKafkaMetadata(record.topic(), record.partition(), record.offset(), record.key());
      offsetCommitTracker.recordPolled(partition, record.offset());
      current = new PolledRecord(partition, record.offset(), epoch(partition));
      return doc;
    }
    return null;
  }

  /**
   * Marks the record the worker last polled as processed, then commits the source offsets of the records finished since
   * the last call, once, up to the frontier below which every polled record has finished (see
   * {@link OffsetCommitTracker}). A failed commit is kept and retried on the next call.
   *
   * <p>The commit is timed, and a commit that throws is counted before the exception is rethrown (see
   * {@link KafkaConsumerMetrics}).
   */
  @Override
  public void commitPendingDocOffsets() {
    finishCurrent();
    drainBatchResults();
    offsetCommitTracker.commitPending();
  }

  /** Called by the paired Indexer, on its thread, when a batch completes. */
  void batchCompleted(List<Document> batch) {
    queueBatchResult(true, batch);
  }

  /**
   * Called by the paired Indexer, on its thread, for the documents of a batch that it did not send because it could not
   * confirm ownership of them.
   */
  void batchNotSent(List<Document> batch) {
    queueBatchResult(false, batch);
  }

  /**
   * Whether the paired Indexer may still send the given document: false once the worker has gone longer than
   * max.poll.interval.ms without polling, or once the partition of the record the document came from was revoked, lost
   * or rewound since that record was polled. This applies to a child a stage created as to the record itself. Called
   * from the Indexer's send threads.
   */
  boolean ownsInput(Document doc) {
    if (System.nanoTime() - lastReturnedPollStartNanos >= maxPollIntervalNanos) {
      return false;
    }
    PolledRecord source = outputs.get(doc);
    if (source != null) {
      return isCurrent(source);
    }
    // not tracked, such as a document removed from the queue when its partition was given up: checked by its own offset
    return !(doc instanceof KafkaDocument kafkaDoc)
        || offsetCommitTracker.isOutstanding(new TopicPartition(kafkaDoc.getTopic(), kafkaDoc.getPartition()), kafkaDoc.getOffset());
  }

  private void queueBatchResult(boolean sent, List<Document> batch) {
    // matched to records on the worker thread, which owns that state
    batchResults.add(new BatchResult(sent, new ArrayList<>(batch)));
  }

  // Applies the Indexer's reports to the records they came from. On the worker thread.
  private void drainBatchResults() {
    BatchResult result;
    while ((result = batchResults.poll()) != null) {
      applyBatchResult(result);
    }
  }

  private void applyBatchResult(BatchResult result) {
    for (Document doc : result.documents()) {
      PolledRecord source = outputs.remove(doc);
      if (source == null) {
        // removed from the queue when its partition was given up, or already reported
        continue;
      }
      if (result.sent()) {
        release(source);
      } else if (isCurrent(source)) {
        // Not released, so the record stays unfinished: its partition is rewound to it after the next poll.
        offsetCommitTracker.recordNotSent(source.partition, source.offset);
      }
    }
  }

  // How many documents from the given partitions the Indexer has taken and not yet reported. Only documents of records
  // polled since the partition was last revoked, lost or rewound: an earlier one fails the ownership check at its next
  // send, so there is nothing of it to wait for.
  private int countUnreported(Collection<TopicPartition> partitions) {
    synchronized (outputs) {
      int count = 0;
      for (PolledRecord source : outputs.values()) {
        if (partitions.contains(source.partition) && isCurrent(source)) {
          count++;
        }
      }
      return count;
    }
  }

  // Before the given partitions are handed to their next owner, waits up to kafka.revocationWaitMs for the Indexer to
  // report every document from them that it has already taken, so that a request it has on the wire is applied before
  // the next owner starts writing, not after. The partitions' documents still in the queue are removed first, so the
  // Indexer takes no more of them. The partitions' epochs are not advanced until the wait is over: a batch reported
  // meanwhile finishes its records, which the commit that follows the wait then covers, and the next owner starts after
  // them. On the worker thread, inside the consumer's poll, so the consumer does not poll while this waits.
  private void awaitInFlight(Collection<TopicPartition> partitions) {
    removeQueued(partitions);
    int unreported = countUnreported(partitions);
    if (unreported == 0) {
      return;
    }
    log.info("Partitions {} revoked while the indexer holds {} of their documents; waiting up to {} ms for it to report them.",
        partitions, unreported, TimeUnit.NANOSECONDS.toMillis(revocationWaitNanos));
    long deadline = System.nanoTime() + revocationWaitNanos;
    while (unreported > 0) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) {
        log.warn("Gave up waiting after kafka.revocationWaitMs ({} ms) for the indexer to report {} documents from revoked "
            + "partitions {}. A request still in flight may be applied after the partitions' next owner has written.",
            TimeUnit.NANOSECONDS.toMillis(revocationWaitNanos), unreported, partitions);
        return;
      }
      try {
        BatchResult result = batchResults.poll(remaining, TimeUnit.NANOSECONDS);
        if (result != null) {
          applyBatchResult(result);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.warn("Interrupted while waiting for the indexer to report {} documents from revoked partitions {}.",
            unreported, partitions);
        return;
      }
      unreported = countUnreported(partitions);
    }
  }

  // The worker is done with the record it last polled.
  private void finishCurrent() {
    if (current != null) {
      PolledRecord source = current;
      current = null;
      release(source);
    }
  }

  // One thing the record was waiting for is done. Once nothing is left, the record is finished and its offset completes,
  // unless its partition has started a new epoch since it was polled, in which case the record will be processed again.
  private void release(PolledRecord source) {
    if (--source.count == 0 && isCurrent(source)) {
      offsetCommitTracker.recordCompleted(source.partition, source.offset);
    }
  }

  private int epoch(TopicPartition partition) {
    return epochs.getOrDefault(partition, 0);
  }

  // Whether the record was polled in its partition's current epoch.
  private boolean isCurrent(PolledRecord source) {
    return source.epoch == epoch(source.partition);
  }

  // The partition of the record a document came from, or null if it is not tracked.
  private TopicPartition partitionOf(Document doc) {
    PolledRecord source = outputs.get(doc);
    if (source != null) {
      return source.partition;
    }
    return doc instanceof KafkaDocument kafkaDoc ? new TopicPartition(kafkaDoc.getTopic(), kafkaDoc.getPartition()) : null;
  }

  // Removes the waiting documents of the given partitions from the queue, children included: they were not indexed and
  // their offsets are not committed, so whoever polls the partition next indexes them. Then starts a new epoch for each
  // partition, so a document the Indexer has already taken fails the ownership check, and a late report can't finish a
  // record polled before.
  private void purge(Collection<TopicPartition> partitions) {
    if (partitions.isEmpty()) {
      return;
    }
    removeQueued(partitions);
    for (TopicPartition partition : partitions) {
      epochs.merge(partition, 1, Integer::sum);
    }
  }

  // How long the commit a revocation makes may take, when kafka.revocationWaitMs is set: what is left of
  // max.poll.interval.ms since poll() was called, so that the wait and the commit share one budget, and at most
  // default.api.timeout.ms, which is what the commit takes without a timeout. Zero when nothing is left. Null on close,
  // which does not wait: the commit is then made as it is without kafka.revocationWaitMs.
  private Duration revocationCommitTimeout() {
    if (closing) {
      return null;
    }
    long remaining = maxPollIntervalNanos - (System.nanoTime() - lastReturnedPollStartNanos);
    return Duration.ofNanos(Math.max(0, Math.min(remaining, defaultApiTimeoutNanos)));
  }

  private void removeQueued(Collection<TopicPartition> partitions) {
    pipelineDest.removeIf(doc -> {
      if (!partitions.contains(partitionOf(doc))) {
        return false;
      }
      // never taken by the Indexer, so never reported
      outputs.remove(doc);
      return true;
    });
  }

  private record BatchResult(boolean sent, List<Document> documents) {
  }

  // A polled record: where it is, the epoch of its partition when it was polled, and how many things it is waiting for,
  // which are the worker's processing of it and each document sent for indexing from it that the Indexer has not
  // reported. The count is used on the worker thread only.
  private static final class PolledRecord {
    private final TopicPartition partition;
    private final long offset;
    private final int epoch;
    private int count = 1;

    private PolledRecord(TopicPartition partition, long offset, int epoch) {
      this.partition = partition;
      this.offset = offset;
      this.epoch = epoch;
    }
  }

  // Invoked by the consumer on the worker thread, from within poll() or close().
  private class RebalanceListener implements ConsumerRebalanceListener {

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
      // record the batches completed so far, so the tracker commits them before the partitions are handed off
      drainBatchResults();
      // Not for lost partitions, which already have another owner, and not on close.
      if (revocationWaitNanos > 0 && !closing && !partitions.isEmpty()) {
        awaitInFlight(partitions);
      }
      purge(partitions);
      trackerListener.onPartitionsRevoked(partitions);
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
      purge(partitions);
      trackerListener.onPartitionsLost(partitions);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
      trackerListener.onPartitionsAssigned(partitions);
    }
  }

  /**
   * Sends a processed document to the appropriate destination for documents waiting to be indexed, and notes the polled
   * record it came from, which is not finished until the Indexer reports the document.
   *
   * <p>If the indexer queue is full, marks <code>indexerQueue.full</code>, logs a warning (at most once a minute) and
   * blocks until there is space.
   */
  @Override
  public void sendForIndexing(Document document) throws MessengerException {
    if (!pipelineDest.offer(document)) {
      indexerQueueFull.mark();
      long now = System.nanoTime();
      if (!warnedQueueFull || now - lastQueueFullWarnNanos >= QUEUE_FULL_WARN_INTERVAL_NANOS) {
        warnedQueueFull = true;
        lastQueueFullWarnNanos = now;
        log.warn("Indexer queue for pipeline {} is full ({} documents); the worker is waiting for the indexer. "
            + "This warning is logged at most once a minute; see the {} meter for a count.",
            pipelineName, pipelineDest.size(), pipelineName + INDEXER_QUEUE_FULL_SUFFIX);
      }
      try {
        pipelineDest.put(document);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new MessengerException("Interrupted while queueing document " + document.getId() + " for indexing", e);
      }
    }
    // The Indexer may already have taken it, but its report is only applied on this thread, after this. A document sent
    // twice is counted once.
    if (current != null && outputs.putIfAbsent(document, current) == null) {
      current.count++;
    }
  }

  @Override
  public void sendFailed(Document document) throws MessengerException {
    KafkaUtils.sendToFailTopic(failTopicProducer, failTopic, document);
  }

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
  public void sendEvent(Document document, String message, Event.Type type) throws MessengerException {
    if (kafkaEventProducer == null) {
      return;
    }
    Event event = new Event(document, message, type, eventFieldConfig);
    sendEvent(event);
  }

  @Override
  public void close() {
    closing = true;
    if (sourceConsumer != null) {
      // commit the batches completed but not yet committed, so a clean shutdown does not force their re-delivery
      // the tracker is null only when the constructor failed before creating it
      if (offsetCommitTracker != null) {
        drainBatchResults();
        offsetCommitTracker.commitOnClose();
      }
      sourceConsumer.close();
    }
    if (kafkaEventProducer != null) {
      kafkaEventProducer.close();
    }
    if (failTopicProducer != null) {
      failTopicProducer.close();
    }
  }

}

