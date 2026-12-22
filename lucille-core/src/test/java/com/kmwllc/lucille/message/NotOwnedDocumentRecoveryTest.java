package com.kmwllc.lucille.message;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Indexer;
import com.kmwllc.lucille.core.IndexerContext;
import com.kmwllc.lucille.core.IndexerFailure;
import com.kmwllc.lucille.core.KafkaDocument;
import com.kmwllc.lucille.core.PendingSend;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.After;
import org.junit.Test;

/**
 * Tests that an Indexer recovers when it can't confirm that it owns the input of one document (LC-1138), with a real
 * Indexer and real messengers over a consumer that serves a fixed log of records and can be rewound.
 *
 * <p> When the ownership check fails for a document of a partition that is still assigned, the partition is rewound and
 * its documents are read again. The copies read before the rewind are stale, and one of them is usually already in the
 * Indexer's open batch, where the copies read after the rewind join it. An Indexer that refused that whole batch would
 * rewind the partition again, and so on without end: with a 60 second batch timeout, as here, the partition would never
 * be committed past that point. The Indexer must leave out only the stale documents.
 */
public class NotOwnedDocumentRecoveryTest {

  private static final String PIPELINE = "notOwnedDocumentRecoveryTest";
  private static final int BATCH_SIZE = 5;
  // enough records for many batches: an Indexer that kept refusing batches would refuse far more documents than the
  // limit below, or never finish
  private static final int RECORDS = 300;
  // The most documents that may be reported as not sent after one forced failure: that document, and the stale copies
  // the Indexer had already taken when the partition was rewound. Usually under 10.
  private static final int NOT_SENT_LIMIT = 4 * BATCH_SIZE;
  private static final long LIMIT_MS = 15_000;

  private final List<Thread> threads = new ArrayList<>();
  private final AtomicBoolean stopWorker = new AtomicBoolean();
  private volatile Throwable threadFailure;
  private Indexer indexer;

  @After
  public void tearDown() throws Exception {
    stopWorker.set(true);
    if (indexer != null) {
      indexer.terminate();
    }
    for (Thread thread : threads) {
      thread.join(LIMIT_MS);
    }
  }

  // ---- hybrid mode: a worker and an Indexer in one JVM, sharing a queue

  @Test
  public void testHybridRecoversFromOneOwnershipFailure() throws Exception {
    runHybrid(Map.of(), 1, false);
  }

  @Test
  public void testHybridRecoversWithConcurrentBatches() throws Exception {
    runHybrid(Map.of("maxConcurrentBatches", 2), 1, false);
  }

  @Test
  public void testHybridRecoversWithChildDocuments() throws Exception {
    runHybrid(Map.of(), 1, true);
  }

  @Test
  public void testHybridRecoversWithTwoPartitions() throws Exception {
    runHybrid(Map.of("maxConcurrentBatches", 2), 2, true);
  }

  @Test
  public void testHybridRecoversWithABatchPerIndex() throws Exception {
    // indexOverrideField makes the Indexer keep a batch for each index (MultiBatch)
    runHybrid(Map.of("indexOverrideField", "index"), 1, false);
  }

  private void runHybrid(Map<String, Object> indexerSettings, int partitions, boolean children) throws Exception {
    String topic = PIPELINE + "_source";
    LogConsumer consumer = new LogConsumer(topic, partitions, RECORDS);
    LinkedBlockingQueue<Document> queue = new LinkedBlockingQueue<>();
    HybridWorkerMessenger worker = new HybridWorkerMessenger(kafkaConfig(), PIPELINE, queue, consumer);
    consumer.assignAll();
    Set<String> idsWithEvent = ConcurrentHashMap.newKeySet();
    Recorder recorder = new Recorder();
    FailOnce failOnce = new FailOnce("doc-0-12");
    HybridIndexerMessenger indexerMessenger = new HybridIndexerMessenger(kafkaConfig(), queue, worker, idsWithEvent, PIPELINE) {
      @Override
      public boolean ownsInput(Document doc) {
        return !failOnce.failsFor(doc) && super.ownsInput(doc);
      }

      @Override
      public void batchNotSent(List<Document> batch) {
        recorder.notSent(batch);
        super.batchNotSent(batch);
      }
    };
    indexer = new RecordingIndexer(indexerConfig(indexerSettings), indexerMessenger, recorder);

    startTask("worker", () -> {
      while (!stopWorker.get()) {
        KafkaDocument doc = worker.pollDocToProcess();
        if (doc == null) {
          Thread.sleep(1);
        } else {
          if (children) {
            worker.sendForIndexing(Document.create(doc.getId() + "-child", "run1"));
          }
          worker.sendForIndexing(doc);
        }
        worker.commitPendingDocOffsets();
      }
    });
    start("indexer", indexer);

    // Everything but the documents that can be waiting in an open batch (one per index at most) is committed, although the
    // batch timeout is a minute.
    int mayBeOpen = 2 * BATCH_SIZE;
    await("every partition to be read to its end and committed up to the open batches",
        () -> consumer.partitions().stream().allMatch(p -> consumer.committed(p) >= consumer.logEnd(p) - mayBeOpen)
            && consumer.readToEnd() && queue.isEmpty());

    // stopping the Indexer flushes its open batches, and the worker then commits the rest
    indexer.terminate();
    threads.get(1).join(LIMIT_MS);
    await("the rest to be committed", () -> consumer.partitions().stream().allMatch(p -> consumer.committed(p) == consumer.logEnd(p)));
    stopWorker.set(true);
    threads.get(0).join(LIMIT_MS);
    assertNull(threadFailure);

    assertTrue("the forced failure happened", failOnce.failed());
    for (TopicPartition partition : consumer.partitions()) {
      for (long offset = 0; offset < consumer.logEnd(partition); offset++) {
        String id = consumer.idAt(partition, offset);
        assertTrue(id + " has an event", idsWithEvent.contains(id));
        assertTrue(id + " was sent", recorder.wasSent(key(partition, offset)));
        if (children) {
          assertTrue(id + "'s child has an event", idsWithEvent.contains(id + "-child"));
        }
      }
    }
    assertTrue("documents not sent: " + recorder.notSentCount(), recorder.notSentCount() <= NOT_SENT_LIMIT);
    assertTrue("rewinds: " + consumer.rewinds(), consumer.rewinds() <= 2);
    if (!indexerSettings.containsKey("indexOverrideField")) {
      // a batch per index does not keep the order of documents for different indexes
      assertFinalWritesAreInOrder(consumer, recorder);
    }
  }

  // ---- hybrid mode: a partition is revoked while its documents are in the Indexer's open batch

  @Test
  public void testHybridSendsNoDocumentOfARevokedPartitionAndStillSendsTheRest() throws Exception {
    String topic = PIPELINE + "_source";
    TopicPartition p0 = new TopicPartition(topic, 0);
    TopicPartition p1 = new TopicPartition(topic, 1);
    LogConsumer consumer = new LogConsumer(topic, 2, 10);
    LinkedBlockingQueue<Document> queue = new LinkedBlockingQueue<>();
    HybridWorkerMessenger worker = new HybridWorkerMessenger(kafkaConfig(), PIPELINE, queue, consumer);
    consumer.assignAll();
    Set<String> idsWithEvent = ConcurrentHashMap.newKeySet();
    Recorder recorder = new Recorder();
    HybridIndexerMessenger indexerMessenger = new HybridIndexerMessenger(kafkaConfig(), queue, worker, idsWithEvent, PIPELINE) {
      @Override
      public void batchNotSent(List<Document> batch) {
        recorder.notSent(batch);
        super.batchNotSent(batch);
      }
    };
    indexer = new RecordingIndexer(indexerConfig(Map.of("batchSize", 4)), indexerMessenger, recorder);
    start("indexer", indexer);

    // The test is the worker. Two documents of partition 0 reach the Indexer's open batch.
    consumer.serveOnly(p0);
    worker.sendForIndexing(worker.pollDocToProcess());
    worker.sendForIndexing(worker.pollDocToProcess());
    await("the Indexer to take both documents", queue::isEmpty);

    // partition 0 is revoked, and partition 1's documents fill the batch: the third makes the Indexer send it
    consumer.rebalance(Set.of(p1));
    consumer.serveOnly(p1);
    for (int i = 0; i < 3; i++) {
      worker.sendForIndexing(worker.pollDocToProcess());
    }
    await("the batch to be sent", () -> recorder.sendCount() == 1);
    await("the batch to be completed", () -> idsWithEvent.size() == 2);
    worker.commitPendingDocOffsets();

    assertEquals(List.of(List.of(key(p1, 0), key(p1, 1))), recorder.sends());
    assertEquals(Set.of("doc-1-0", "doc-1-1"), idsWithEvent);
    assertEquals(2, recorder.notSentCount());
    assertEquals(2, consumer.committed(p1));
    assertEquals("nothing is committed for the revoked partition", -1, consumer.committed(p0));
    assertEquals("partition 1 is not rewound", 3, consumer.position(p1));
    assertNull(threadFailure);
  }

  // ---- the standalone Indexer, which reads the destination topic itself

  @Test
  public void testStandaloneRecoversFromOneOwnershipFailure() throws Exception {
    runStandalone(Map.of(), RECORDS);
  }

  @Test
  public void testStandaloneRecoversWithConcurrentBatches() throws Exception {
    runStandalone(Map.of("maxConcurrentBatches", 2), RECORDS);
  }

  @Test
  public void testStandaloneDoesNotKeepRewindingWithConcurrentBatches() throws Exception {
    // With several batches in flight, a stale document is reported as not sent long after it was left out, when its
    // partition has been read again past it. That report must not rewind the partition again.
    runStandalone(Map.of("maxConcurrentBatches", 4), 1000);
  }

  private void runStandalone(Map<String, Object> indexerSettings, int records) throws Exception {
    String topic = KafkaUtils.getDestTopicName(PIPELINE);
    LogConsumer consumer = new LogConsumer(topic, 1, records);
    Recorder recorder = new Recorder();
    FailOnce failOnce = new FailOnce("doc-0-12");
    KafkaIndexerMessenger messenger = new KafkaIndexerMessenger(kafkaConfig(), PIPELINE, consumer) {
      @Override
      public boolean ownsInput(Document doc) {
        return !failOnce.failsFor(doc) && super.ownsInput(doc);
      }

      @Override
      public void batchNotSent(List<Document> batch) {
        recorder.notSent(batch);
        super.batchNotSent(batch);
      }
    };
    consumer.assignAll();
    indexer = new RecordingIndexer(indexerConfig(indexerSettings), messenger, recorder);
    start("indexer", indexer);

    TopicPartition partition = consumer.partitions().get(0);
    await("the partition to be read to its end and committed up to the open batch",
        () -> consumer.committed(partition) >= records - BATCH_SIZE && consumer.readToEnd());
    // stopping the Indexer flushes its open batch and commits it
    indexer.terminate();
    threads.get(0).join(LIMIT_MS);
    assertNull(threadFailure);

    assertTrue("the forced failure happened", failOnce.failed());
    assertEquals(records, consumer.committed(partition));
    for (long offset = 0; offset < records; offset++) {
      assertTrue("offset " + offset + " was sent", recorder.wasSent(key(partition, offset)));
    }
    assertTrue("documents not sent: " + recorder.notSentCount(), recorder.notSentCount() <= NOT_SENT_LIMIT);
    assertTrue("rewinds: " + consumer.rewinds(), consumer.rewinds() <= 2);
    assertFinalWritesAreInOrder(consumer, recorder);
  }

  // ---- what the tests check

  /**
   * What reaches the destination last decides its content, so for records that must be applied in order, the last send of
   * each must be in that order: a record and the delete of the same id after it, and a delete-by-query and everything
   * before and after it in its partition. A stale copy of a document sent after its partition was read again would break
   * this, by writing a document again after its delete.
   */
  private static void assertFinalWritesAreInOrder(LogConsumer consumer, Recorder recorder) {
    for (TopicPartition partition : consumer.partitions()) {
      for (long offset = 0; offset < consumer.logEnd(partition); offset++) {
        if (LogConsumer.isDeleteOfPrevious(offset)) {
          assertTrue("offset " + (offset - 1) + " of " + partition + " is written before its delete",
              recorder.lastSend(key(partition, offset - 1)) <= recorder.lastSend(key(partition, offset)));
        }
      }
      long deleteByQuery = LogConsumer.DELETE_BY_QUERY_OFFSET;
      for (long offset = 0; offset < consumer.logEnd(partition); offset++) {
        if (offset < deleteByQuery) {
          assertTrue("offset " + offset + " of " + partition + " is written before the delete-by-query",
              recorder.lastSend(key(partition, offset)) < recorder.lastSend(key(partition, deleteByQuery)));
        } else if (offset > deleteByQuery) {
          assertTrue("offset " + offset + " of " + partition + " is written after the delete-by-query",
              recorder.lastSend(key(partition, offset)) > recorder.lastSend(key(partition, deleteByQuery)));
        }
      }
    }
  }

  private static String key(TopicPartition partition, long offset) {
    return partition.partition() + ":" + offset;
  }

  private static Config kafkaConfig() {
    return ConfigFactory.parseString("kafka { bootstrapServers: \"localhost:9092\", consumerGroupId: \"group\", "
        + "maxPollIntervalMs: 300000, maxRequestSize: 1048576, events: false, pollIntervalMs: 5 }");
  }

  // A batch timeout of a minute, far beyond the test's limit: no batch is ever sent for having expired.
  private static Config indexerConfig(Map<String, Object> settings) {
    Map<String, Object> config = new HashMap<>(Map.of(
        "batchSize", BATCH_SIZE,
        "batchTimeoutMs", 60_000,
        "deletionMarker.field", "deleted",
        "deletionMarker.value", "true",
        "deleteByQuery.fieldNameField", "queryField",
        "deleteByQuery.valueField", "queryValue"));
    config.putAll(settings);
    return ConfigFactory.parseMap(config);
  }

  private interface Task {
    void run() throws Exception;
  }

  private void startTask(String name, Task task) {
    start(name, () -> {
      try {
        task.run();
      } catch (Throwable t) {
        threadFailure = t;
      }
    });
  }

  private void start(String name, Runnable runnable) {
    Thread thread = new Thread(runnable, PIPELINE + "-" + name);
    thread.setDaemon(true);
    threads.add(thread);
    thread.start();
  }

  private void await(String what, BooleanSupplier condition) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LIMIT_MS);
    while (!condition.getAsBoolean()) {
      if (threadFailure != null) {
        throw new AssertionError("A thread failed while waiting for " + what, threadFailure);
      }
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out waiting for " + what);
      }
      Thread.sleep(5);
    }
  }

  // ---- the parts

  /** Makes the ownership check fail once, the first time it is made for the document with the given id. */
  private static class FailOnce {

    private final String docId;
    private final AtomicBoolean failed = new AtomicBoolean();

    FailOnce(String docId) {
      this.docId = docId;
    }

    boolean failsFor(Document doc) {
      return doc.getId().equals(docId) && failed.compareAndSet(false, true);
    }

    boolean failed() {
      return failed.get();
    }
  }

  /** What the Indexer sent, and what it reported as not sent. */
  private static class Recorder {

    // each send, as the "partition:offset" of its documents (the id, for a child)
    private final List<List<String>> sends = Collections.synchronizedList(new ArrayList<>());
    // the position of the last send holding each document, among all documents sent
    private final Map<String, Integer> lastSend = new ConcurrentHashMap<>();
    private final AtomicInteger position = new AtomicInteger();
    private final AtomicInteger notSent = new AtomicInteger();

    synchronized void sent(List<Document> docs) {
      List<String> keys = new ArrayList<>();
      for (Document doc : docs) {
        String key = doc instanceof KafkaDocument kafkaDoc ? kafkaDoc.getPartition() + ":" + kafkaDoc.getOffset() : doc.getId();
        keys.add(key);
        lastSend.put(key, position.getAndIncrement());
      }
      sends.add(keys);
    }

    void notSent(List<Document> docs) {
      notSent.addAndGet(docs.size());
    }

    List<List<String>> sends() {
      return new ArrayList<>(sends);
    }

    int sendCount() {
      return sends.size();
    }

    boolean wasSent(String key) {
      return lastSend.containsKey(key);
    }

    int lastSend(String key) {
      return lastSend.get(key);
    }

    int notSentCount() {
      return notSent.get();
    }
  }

  /** An Indexer that records what it is asked to send. Each send takes a few milliseconds, as a real one would. */
  private static class RecordingIndexer extends Indexer {

    public static final Spec SPEC = SpecBuilder.indexer().build();

    private final Recorder recorder;

    RecordingIndexer(Config config, IndexerMessenger messenger, Recorder recorder) {
      // a metrics prefix of its own, so that tests do not share metrics
      super(config, new IndexerContext(messenger, false, PIPELINE + "-" + UUID.randomUUID(), null));
      this.recorder = recorder;
    }

    @Override
    protected String getIndexerConfigKey() {
      return null;
    }

    @Override
    protected boolean supportsConcurrentSends() {
      return true;
    }

    @Override
    protected boolean checkConnection() {
      return true;
    }

    @Override
    public void closeConnection() {
    }

    @Override
    protected List<IndexerFailure> sendToIndex(PendingSend send) {
      recorder.sent(send.documents());
      try {
        Thread.sleep(3);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return List.of();
    }
  }

  /**
   * A consumer over a fixed log of records for each partition, which serves the record at its position, so that a
   * partition that is seeked back is read again. One record per poll, as the real document consumers are configured.
   *
   * <p> In each partition, every sixth record deletes the document of the record before it, and one record is a
   * delete-by-query.
   */
  private static class LogConsumer extends MockConsumer<String, KafkaDocument> {

    static final long DELETE_BY_QUERY_OFFSET = 20;

    private final List<TopicPartition> partitions = new ArrayList<>();
    private final int recordsPerPartition;
    private final Map<TopicPartition, Long> committed = new ConcurrentHashMap<>();
    private final AtomicInteger rewinds = new AtomicInteger();
    // whether the last poll left every assigned partition at the end of its log
    private volatile boolean readToEnd = false;
    // per partition, the offset after the last record served
    private final Map<TopicPartition, Long> served = new HashMap<>();
    // when set, only this partition's records are served
    private volatile TopicPartition only;
    private int next = 0;

    LogConsumer(String topic, int partitionCount, int recordsPerPartition) {
      super(OffsetResetStrategy.EARLIEST);
      setMaxPollRecords(1);
      this.recordsPerPartition = recordsPerPartition;
      for (int i = 0; i < partitionCount; i++) {
        partitions.add(new TopicPartition(topic, i));
      }
    }

    static boolean isDeleteOfPrevious(long offset) {
      return offset % 6 == 5;
    }

    void assignAll() {
      rebalance(partitions);
      for (TopicPartition partition : partitions) {
        updateBeginningOffsets(Map.of(partition, 0L));
      }
    }

    void serveOnly(TopicPartition partition) {
      only = partition;
    }

    List<TopicPartition> partitions() {
      return partitions;
    }

    long logEnd(TopicPartition partition) {
      return recordsPerPartition;
    }

    /** The committed offset of the partition, or -1 if nothing was committed for it. */
    long committed(TopicPartition partition) {
      return committed.getOrDefault(partition, -1L);
    }

    /** How many times a partition was seeked back to records already served. */
    int rewinds() {
      return rewinds.get();
    }

    String idAt(TopicPartition partition, long offset) {
      // the delete has the id of the document it deletes
      long idOffset = isDeleteOfPrevious(offset) ? offset - 1 : offset;
      return "doc-" + partition.partition() + "-" + idOffset;
    }

    private KafkaDocument documentAt(TopicPartition partition, long offset) {
      Document doc = Document.create(idAt(partition, offset), "run1");
      // records for the same id get the same index, so they stay in order when there is a batch per index
      doc.setField("index", "index" + (offset / 6) % 2);
      if (isDeleteOfPrevious(offset)) {
        doc.setField("deleted", "true");
      } else if (offset == DELETE_BY_QUERY_OFFSET) {
        doc.setField("deleted", "true");
        doc.setField("queryField", "category");
        doc.setField("queryValue", "old");
      }
      try {
        return new KafkaDocument((ObjectNode) new ObjectMapper().readTree(doc.toString()));
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public synchronized ConsumerRecords<String, KafkaDocument> poll(Duration timeout) {
      // offers the record at the position of one assigned partition, taking the partitions in turn
      List<TopicPartition> assigned = partitions.stream().filter(assignment()::contains).toList();
      for (int i = 0; i < assigned.size(); i++) {
        TopicPartition partition = assigned.get((next + i) % assigned.size());
        if (only != null && !only.equals(partition)) {
          continue;
        }
        long offset = position(partition);
        if (offset < recordsPerPartition) {
          addRecord(new ConsumerRecord<>(partition.topic(), partition.partition(), offset, idAt(partition, offset),
              documentAt(partition, offset)));
          served.merge(partition, offset + 1, Math::max);
          next = (next + i + 1) % assigned.size();
          break;
        }
      }
      ConsumerRecords<String, KafkaDocument> records = super.poll(timeout);
      readToEnd = assigned.stream().allMatch(partition -> position(partition) >= recordsPerPartition);
      return records;
    }

    /** Whether every assigned partition has been read to the end of its log, as of the last poll. */
    boolean readToEnd() {
      return readToEnd;
    }

    @Override
    public synchronized void seek(TopicPartition partition, long offset) {
      // the consumer also seeks to set a partition's first position, which is not a rewind
      if (offset < served.getOrDefault(partition, 0L)) {
        rewinds.incrementAndGet();
      }
      super.seek(partition, offset);
    }

    @Override
    public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
      offsets.forEach((partition, offset) -> committed.put(partition, offset.offset()));
      super.commitSync(offsets);
    }
  }
}
