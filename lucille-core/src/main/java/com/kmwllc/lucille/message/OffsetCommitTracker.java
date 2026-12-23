package com.kmwllc.lucille.message;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.KafkaDocument;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tracks and commits a consumer's offsets for the documents it hands to an Indexer, committing each batch's offsets when
 * the batch completes (at-least-once) rather than when its documents were polled. This is what makes a crash re-deliver
 * documents rather than lose them. {@link KafkaIndexerMessenger} uses it for the destination topic, and
 * {@link HybridWorkerMessenger} for the source topic, on behalf of its paired Indexer.
 *
 * <p> Correctness:
 * <ul>
 *   <li><b>No lost document: frontier, not highest offset.</b> Records can complete out of order: with MultiBatch,
 *   per-index sub-batches let a higher-offset record complete while a lower-offset one is still unflushed, and
 *   concurrent batches can complete in any order. Two strategies for choosing the offset to commit differ here:
 *   <ul>
 *     <li><i>Highest offset</i> commits one past the highest offset that has completed. It never re-delivers a
 *     completed record, but it can pass one that has not completed, which a crash then loses.</li>
 *     <li><i>Frontier</i>, the strategy used here, commits one past the last offset of the leading run of completed
 *     polled offsets: it advances only across completed offsets, in order, so every record below it has been
 *     indexed. A crash loses nothing, but re-delivers the completed records above the frontier.</li>
 *   </ul>
 *   For example, if offsets 10 to 14 were polled and all but 12 have completed, highest offset commits 15 and a crash
 *   loses 12; the frontier commits 12, and a crash re-delivers 12, 13 and 14. Lucille's delivery is at-least-once, and
 *   re-indexing a document is idempotent, so the frontier trades duplicates for no loss. It advances across the
 *   <i>sequence of offsets actually polled</i>, not by {@code offset + 1}, so a gap between polled offsets (a
 *   transaction marker, or a record removed by compaction) does not stall it.</li>
 *   <li><b>No rewind, no stall across rebalances.</b> The frontier advances only across offsets polled since the
 *   partition was last assigned to this consumer: revoking or losing a partition drops all of its tracked offsets, and a
 *   partition that comes back is polled again from its committed offset. So a commit never goes below the committed
 *   offset at reassignment, and only partitions still assigned are committed, so no other consumer is rewound. A batch
 *   polled before a rebalance that completes afterwards either matches no tracked offset and is ignored, or matches an
 *   offset polled again since (the same record, since Kafka records never change) and counts as completing it: that
 *   record was processed by the earlier send, so the frontier may pass it (Indexer.completeBatch calls batchComplete only
 *   for a batch whose documents were all processed, indexed or failed with FAIL events, and never after an Error), and
 *   the re-polled copy's later completion is redundant. Either way a stale completion can only move the frontier
 *   forward, never hold it back, so an eager revoke-and-reassign to the <i>same</i> consumer cannot stall it. (In
 *   KafkaIndexerMessenger, the pre-revocation drain leaves no batch in flight at a clean revoke, so stale completions
 *   arise only after a partition is lost. HybridWorkerMessenger does not wait for batches in progress, so they also
 *   arise after a clean revoke.)</li>
 *   <li><b>No lost commit on failure.</b> A failed commit is retained and retried on the next completed batch, on
 *   revocation, and on close.</li>
 * </ul>
 *
 * <p> It also answers whether a polled document is still owned ({@link #isOutstanding}), for the Indexer's check before
 * each send (see {@link IndexerMessenger#ownsInput}), and re-polls documents whose send was skipped although the
 * partition turned out to be still owned ({@link #rewindUnsent}).
 *
 * <p> All methods except {@link #isOutstanding}, and the {@link ConsumerRebalanceListener} this exposes, run on the
 * thread that owns the consumer: the indexer thread for KafkaIndexerMessenger, the worker thread for
 * HybridWorkerMessenger (the listener is invoked by the consumer from within poll() or close()). {@link #isOutstanding}
 * is called from send threads, so the polled offsets it reads are held in concurrent collections; the rest of the state
 * is confined to the consumer's thread and needs no synchronization.
 */
class OffsetCommitTracker {

  private static final Logger log = LoggerFactory.getLogger(OffsetCommitTracker.class);

  private final Consumer<?, ?> consumer;
  // Times each commit and counts the ones that throw. Null when the caller has none (some tests).
  private final KafkaConsumerMetrics metrics;

  // Run at the start of onPartitionsRevoked, before offsets are committed: the Indexer flushes its open batch and
  // drains in-flight batches so their offsets reach pendingOffsets and are committed before the partition is handed
  // off. Null until the Indexer registers it (and when there is no Indexer, e.g. in some tests).
  private Runnable preRevocationHook;
  // How long the commit made on revocation may take; see setRevocationCommitTimeout. Null unless set.
  private Supplier<Duration> revocationCommitTimeout;

  // Per partition, the offsets polled since it was last assigned and not yet absorbed into the commit frontier. The
  // frontier advances across this set (not by offset+1), so gaps between polled offsets never stall it. Concurrent, since
  // isOutstanding reads it from send threads.
  private final Map<TopicPartition, NavigableSet<Long>> polled = new ConcurrentHashMap<>();
  // Per partition, polled offsets whose batch has completed, not yet absorbed into the frontier.
  private final Map<TopicPartition, NavigableSet<Long>> completed = new HashMap<>();
  // Offsets of completed batches not yet committed successfully; retained and retried if a commit fails. The value is
  // the next offset to read (exclusive upper bound), matching Kafka's committed-offset semantics.
  private final Map<TopicPartition, OffsetAndMetadata> pendingOffsets = new HashMap<>();
  // Per partition, polled offsets in batches the Indexer did not send because it could not confirm ownership. Checked,
  // then cleared, after the next poll by rewindUnsent.
  private final Map<TopicPartition, Set<Long>> notSent = new HashMap<>();

  OffsetCommitTracker(Consumer<?, ?> consumer) {
    this(consumer, null);
  }

  /**
   * @param metrics times every commit this tracker sends to the consumer, including the one made on revocation, and
   *     counts those that throw; may be null
   */
  OffsetCommitTracker(Consumer<?, ?> consumer, KafkaConsumerMetrics metrics) {
    this.consumer = consumer;
    this.metrics = metrics;
  }

  private void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
    commitSync(offsets, null);
  }

  // timeout: how long the commit may take; null for the consumer's default.api.timeout.ms
  private void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
    Runnable commit = timeout == null ? () -> consumer.commitSync(offsets) : () -> consumer.commitSync(offsets, timeout);
    if (metrics == null) {
      commit.run();
    } else {
      metrics.commit(commit);
    }
  }

  /**
   * Sets how long the commit made in {@link RebalanceListener#onPartitionsRevoked} may take, asked for each time just
   * before that commit. A supplied null leaves the commit to the consumer's default.api.timeout.ms, as when no supplier is
   * set. A supplied zero means there is no time left: the commit is skipped, and the documents it would have covered are
   * delivered again.
   */
  void setRevocationCommitTimeout(Supplier<Duration> revocationCommitTimeout) {
    this.revocationCommitTimeout = revocationCommitTimeout;
  }

  /** The rebalance listener to register with the consumer's subscription, so revocations are handled here. */
  ConsumerRebalanceListener rebalanceListener() {
    return new RebalanceListener();
  }

  /**
   * Registers a hook run at the start of {@link RebalanceListener#onPartitionsRevoked} — before offsets are committed —
   * so the Indexer can flush its open batch and drain in-flight batches, letting their offsets be committed before the
   * partition is handed off. Without it, a clean rebalance re-delivers the documents still in the open batch or in
   * flight. See {@link IndexerMessenger#setPreRevocationHook}.
   */
  void setPreRevocationHook(Runnable hook) {
    this.preRevocationHook = hook;
  }

  /** Records that the given offset was polled on the given partition, so the frontier can advance across it. */
  void recordPolled(TopicPartition partition, long offset) {
    polled.computeIfAbsent(partition, p -> new ConcurrentSkipListSet<>()).add(offset);
  }

  /**
   * Whether the given offset was polled since the partition was last assigned to this consumer and has not completed:
   * that is, whether a send of that record is still this consumer's to make. False once the partition is revoked or
   * lost (its polled offsets are dropped), so a document polled before then is not sent after it. Thread-safe.
   */
  boolean isOutstanding(TopicPartition partition, long offset) {
    NavigableSet<Long> polledOffsets = polled.get(partition);
    return polledOffsets != null && polledOffsets.contains(offset);
  }

  /** Records the offsets of documents the Indexer did not send, for {@link #rewindUnsent} to check after the next poll. */
  void batchNotSent(List<Document> batch) {
    for (Document doc : batch) {
      if (doc instanceof KafkaDocument kafkaDoc) {
        recordNotSent(new TopicPartition(kafkaDoc.getTopic(), kafkaDoc.getPartition()), kafkaDoc.getOffset());
      }
    }
  }

  /** Records one offset of a batch the Indexer did not send. See {@link #batchNotSent}. */
  void recordNotSent(TopicPartition partition, long offset) {
    notSent.computeIfAbsent(partition, p -> new HashSet<>()).add(offset);
  }

  /**
   * Called after each poll, once any rebalance callback has run. A document is not sent when ownership cannot be confirmed,
   * usually because the consumer was evicted, in which case the poll that follows reports the partition lost and its
   * offsets are already dropped here. But the check is conservative (the Indexer's poll deadline runs slightly ahead of
   * the consumer's own), so the consumer may still own a partition whose documents were not sent. Their offsets are
   * still outstanding and would stall the frontier forever, so the partition is rewound: seeked back to its frontier,
   * the lowest outstanding polled offset, with its polled state dropped, so every uncompleted record from there is
   * polled and sent again in order. Batches of that partition still in flight then complete as stale (see the class
   * javadoc). Returns the partitions rewound, so the caller can discard a record it just polled from one of them.
   */
  Set<TopicPartition> rewindUnsent() {
    if (notSent.isEmpty()) {
      return Set.of();
    }
    Set<TopicPartition> rewound = new HashSet<>();
    for (Map.Entry<TopicPartition, Set<Long>> entry : notSent.entrySet()) {
      TopicPartition partition = entry.getKey();
      NavigableSet<Long> polledOffsets = polled.get(partition);
      if (polledOffsets == null || entry.getValue().stream().noneMatch(polledOffsets::contains)) {
        // Lost or revoked since (state dropped), or already completed by a re-polled copy: nothing to redo.
        continue;
      }
      long frontier = polledOffsets.first();
      log.warn("Partition {} is still assigned, but documents polled from it were not sent; re-polling from offset {}.",
          partition, frontier);
      consumer.seek(partition, frontier);
      polled.remove(partition);
      completed.remove(partition);
      rewound.add(partition);
    }
    notSent.clear();
    return rewound;
  }

  /**
   * Records the offsets of a completed batch and commits each partition's frontier — the offset below which every
   * polled record has completed. See the class javadoc for why this cannot skip an uncompleted earlier record and why
   * it is safe across rebalances.
   */
  void batchCompleted(List<Document> batch) {
    for (Document doc : batch) {
      if (!(doc instanceof KafkaDocument kafkaDoc)) {
        continue;
      }
      TopicPartition partition = new TopicPartition(kafkaDoc.getTopic(), kafkaDoc.getPartition());
      recordCompleted(partition, kafkaDoc.getOffset());
    }
    commitPending();
  }

  /**
   * Marks one polled offset complete and advances the partition's frontier across the leading run of polled offsets
   * that have now completed, without committing: {@link #commitPending} commits it. The frontier walks the polled
   * sequence rather than offset+1, so a gap between polled offsets (compaction, transaction markers) does not stall it.
   */
  void recordCompleted(TopicPartition partition, long offset) {
    NavigableSet<Long> polledOffsets = polled.get(partition);
    if (polledOffsets == null || !polledOffsets.contains(offset)) {
      // Not an outstanding polled offset (already absorbed, or polled before a revoke and not polled again): nothing to
      // do.
      return;
    }
    completed.computeIfAbsent(partition, p -> new TreeSet<>()).add(offset);
    NavigableSet<Long> done = completed.get(partition);
    // Absorb polled offsets, lowest first, while each has completed. Stop at the first polled-but-not-completed offset:
    // the frontier must not pass it.
    long commitOffset = -1;
    while (!polledOffsets.isEmpty() && done.contains(polledOffsets.first())) {
      long absorbed = polledOffsets.pollFirst();
      done.remove(absorbed);
      commitOffset = absorbed + 1;
    }
    if (commitOffset == -1) {
      return;
    }
    // The committed offset is the next offset to read: one past the highest contiguous completed polled offset.
    OffsetAndMetadata pending = pendingOffsets.get(partition);
    if (pending == null || pending.offset() < commitOffset) {
      pendingOffsets.put(partition, new OffsetAndMetadata(commitOffset));
    }
  }

  /** Commits any offsets of completed batches not yet committed. Called on a clean shutdown. */
  void commitOnClose() {
    if (pendingOffsets.isEmpty()) {
      return;
    }
    try {
      commitPending();
    } catch (Exception e) {
      log.warn("Could not commit completed-batch offsets on close; those documents will be re-delivered.", e);
    }
  }

  /**
   * Commits pending offsets for partitions still assigned, dropping the rest. Keeps them if the commit fails, so they are
   * retried later.
   */
  void commitPending() {
    if (pendingOffsets.isEmpty()) {
      return;
    }
    pendingOffsets.keySet().retainAll(consumer.assignment());
    if (pendingOffsets.isEmpty()) {
      return;
    }
    Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>(pendingOffsets);
    commitSync(toCommit);
    toCommit.forEach(pendingOffsets::remove);
  }

  // Invoked by the consumer on the indexer thread, from within poll() or close().
  private class RebalanceListener implements ConsumerRebalanceListener {

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
      // Flush the open batch and drain in-flight batches first (on the indexer thread, which this callback runs on, so
      // it owns the batch/dispatcher). That completes every polled-but-unfinished document — emitting its events and
      // advancing its offset into pendingOffsets below — while the partition is still owned, so the commit below hands
      // off a frontier past them. Without this, those documents are re-delivered after the rebalance and indexed (and
      // FINISHed) again. It runs before dropAssignmentState drops the partitions' tracked offsets, so the just-completed
      // documents still advance the frontier rather than being ignored.
      if (preRevocationHook != null) {
        preRevocationHook.run();
      }

      // The partitions are still owned during this callback, so offsets of batches already completed can still be
      // committed before they are handed off.
      Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
      for (TopicPartition partition : partitions) {
        OffsetAndMetadata offset = pendingOffsets.get(partition);
        if (offset != null) {
          toCommit.put(partition, offset);
        }
      }
      Duration timeout = revocationCommitTimeout == null ? null : revocationCommitTimeout.get();
      if (!toCommit.isEmpty() && timeout != null && timeout.isZero()) {
        log.warn("No time left to commit offsets {} on revocation; those documents will be re-delivered.", toCommit);
      } else if (!toCommit.isEmpty()) {
        try {
          commitSync(toCommit, timeout);
        } catch (Exception e) {
          log.warn("Could not commit offsets {} on revocation; those documents will be re-delivered.", toCommit, e);
        }
      }
      dropAssignmentState(partitions);
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
      // The partitions may already be owned by another consumer, so nothing is committed.
      dropAssignmentState(partitions);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
    }

    // Drops all of each partition's outstanding state: polled, completed, and pending commit offsets. A batch still in
    // flight from before will find its offsets untracked when it completes, unless they have been polled again since
    // (see the class javadoc), and a re-poll starts fresh from the committed offset. The pending commit offset is
    // dropped here too; on the revoke path onPartitionsRevoked has already flushed it (while the partition was still
    // owned) before calling this, and on the lost path nothing was committed and keeping it could rewind the new owner.
    private void dropAssignmentState(Collection<TopicPartition> partitions) {
      for (TopicPartition partition : partitions) {
        polled.remove(partition);
        completed.remove(partition);
        pendingOffsets.remove(partition);
        notSent.remove(partition);
      }
    }
  }
}
