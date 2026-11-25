package com.kmwllc.lucille.core;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.CounterUtils;
import com.kmwllc.lucille.util.EmbeddedKafkaUtils;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;

/**
 * KAF-32 (LC-1056): reproduces the partition-revocation race against the stock HybridWorkerMessenger.
 *
 * <p>Pair A has a batch in flight when its partitions are revoked. The revocation callback does not wait for it. Pair B
 * takes over one partition, re-reads it from the committed offset and applies a later write. A's batch is then applied,
 * and its delete removes the document B wrote. The topic's last record for that document is a write, the index does not
 * hold it, and nothing is redelivered because B has committed past it.
 *
 * <p>Each test asserts that the document IS lost: these tests pass when the race reproduces.
 */
public class RevocationRaceReproductionTest {

  private static final long WAIT_MS = 30000;

  private static EmbeddedKafkaBroker embeddedKafka;
  private static Admin admin;
  private static int counter;

  private Producer<String, String> producer;

  @BeforeClass
  public static void startKafka() {
    embeddedKafka = EmbeddedKafkaUtils.startBroker();
    Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
    admin = Admin.create(props);
  }

  @AfterClass
  public static void stopKafka() {
    if (admin != null) {
      admin.close();
    }
    if (embeddedKafka != null) {
      embeddedKafka.destroy();
    }
  }

  @Before
  public void setUp() {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    producer = new KafkaProducer<>(props);
    SimulatedIndexer.reset();
  }

  @After
  public void tearDown() {
    SimulatedIndexer.GATE.countDown();
    producer.close();
  }

  /**
   * The customer's case: external "greater than or equal" versioning, deletes by id that carry a version, and a file
   * that is deleted and re-created with the same version as its delete.
   */
  @Test
  public void testLateVersionedDeleteByIdRemovesDocumentRecreatedWithTheSameVersion() throws Exception {
    reproduce(false, 0);
  }

  /** The wait gives up when it reaches its bound, and the race is then as it was. */
  @Test
  public void testRevocationWaitThatExpiresDoesNotPreventTheLoss() throws Exception {
    reproduce(false, 300);
  }

  @Test
  public void testRevocationWaitKeepsDocumentRecreatedWithTheSameVersion() throws Exception {
    waitPreventsTheLoss(false);
  }

  @Test
  public void testRevocationWaitKeepsDocumentWrittenAfterADeleteByQuery() throws Exception {
    waitPreventsTheLoss(true);
  }

  /**
   * With kafka.revocationWaitMs set, pair A does not give up its partitions until its batch has been applied, so pair B
   * writes after A's delete, not before it.
   */
  private void waitPreventsTheLoss(boolean deleteByQuery) throws Exception {
    int n = ++counter;
    String topic = "revocation_race_" + n;
    String group = "revocation_race_group_" + n;
    embeddedKafka.addTopics(new NewTopic(topic, 2, (short) 1));
    Config config = config(topic, group, 20000);

    for (int p = 0; p < 2; p++) {
      send(topic, p, upload(p, "r0", deleteByQuery ? null : 1L));
    }
    for (int p = 0; p < 2; p++) {
      send(topic, p, delete(p, "r1", deleteByQuery));
    }
    producer.flush();

    WorkerIndexer pairA = new WorkerIndexer();
    WorkerIndexer pairB = new WorkerIndexer();
    try {
      pairA.start(config, "pipeline1", new LinkedBlockingQueue<>(), false, CounterUtils.getThreadSafeSet());
      assertTrue("A's send was never held", SimulatedIndexer.HELD.await(WAIT_MS, TimeUnit.MILLISECONDS));
      assertTrue("inconclusive: the held batch does not hold both deletes: " + SimulatedIndexer.heldBatch,
          SimulatedIndexer.heldBatch.containsAll(List.of("p0-r1", "p1-r1")));
      for (int p = 0; p < 2; p++) {
        send(topic, p, upload(p, "r2", deleteByQuery ? null : 2L));
      }
      producer.flush();

      pairB.start(config, "pipeline1", new LinkedBlockingQueue<>(), false, CounterUtils.getThreadSafeSet());
      Indexer indexerA = pairA.getIndexer();
      Indexer indexerB = pairB.getIndexer();

      // A is waiting in its revocation, so the rebalance has not completed and B has no partition to write from.
      Thread.sleep(3000);
      assertEquals("B wrote while A's batch was still in flight", List.of(), SimulatedIndexer.applied());

      SimulatedIndexer.GATE.countDown();
      await("offsets were not committed past R2 on both partitions", () -> committed(group, topic, 0) == 3
          && committed(group, topic, 1) == 3);

      List<String> applied = SimulatedIndexer.applied();
      System.out.println("KAF-32 with kafka.revocationWaitMs (" + (deleteByQuery ? "delete-by-query" : "versioned delete by id")
          + "). Applied, in order (A=" + System.identityHashCode(indexerA) + ", B=" + System.identityHashCode(indexerB) + "):");
      applied.forEach(line -> System.out.println("  " + line));

      // A's batch finished its records before the hand-off, so they were committed and nobody applied them again
      assertEquals(2, applied.stream().filter(line -> line.contains("-r0 ")).count());
      assertEquals(2, applied.stream().filter(line -> line.contains("-r1 ")).count());
      // B took one partition and wrote only what came after the delete
      List<String> byB = applied.stream().filter(line -> line.startsWith(System.identityHashCode(indexerB) + " ")).toList();
      assertEquals(byB.toString(), 1, byB.size());
      assertTrue(byB.toString(), byB.get(0).contains("-r2 "));
      assertTrue(SimulatedIndexer.isLive("file0"));
      assertTrue(SimulatedIndexer.isLive("file1"));
    } finally {
      SimulatedIndexer.GATE.countDown();
      pairA.stop();
      pairB.stop();
    }
  }

  /** The general case: an unversioned delete-by-query on a directory, then a new file in that directory. */
  @Test
  public void testLateDeleteByQueryRemovesDocumentWrittenAfterIt() throws Exception {
    reproduce(true, 0);
  }

  private void reproduce(boolean deleteByQuery, int revocationWaitMs) throws Exception {
    int n = ++counter;
    String topic = "revocation_race_" + n;
    String group = "revocation_race_group_" + n;
    embeddedKafka.addTopics(new NewTopic(topic, 2, (short) 1));
    Config config = config(topic, group, revocationWaitMs);

    // Per partition: R0 writes the file, R1 deletes it (by id, or by a query on its directory).
    for (int p = 0; p < 2; p++) {
      send(topic, p, upload(p, "r0", deleteByQuery ? null : 1L));
    }
    for (int p = 0; p < 2; p++) {
      send(topic, p, delete(p, "r1", deleteByQuery));
    }
    producer.flush();

    WorkerIndexer pairA = new WorkerIndexer();
    WorkerIndexer pairB = new WorkerIndexer();
    try {
      // Pair A owns both partitions. Its first batch holds both deletes and blocks in the send, after the ownership check.
      pairA.start(config, "pipeline1", new LinkedBlockingQueue<>(), false, CounterUtils.getThreadSafeSet());
      assertTrue("A's send was never held", SimulatedIndexer.HELD.await(WAIT_MS, TimeUnit.MILLISECONDS));
      assertTrue("inconclusive: the held batch does not hold both deletes: " + SimulatedIndexer.heldBatch,
          SimulatedIndexer.heldBatch.containsAll(List.of("p0-r1", "p1-r1")));

      // R2 writes the file again, with the same version as the delete.
      for (int p = 0; p < 2; p++) {
        send(topic, p, upload(p, "r2", deleteByQuery ? null : 2L));
      }
      producer.flush();

      // Pair B joins. A gives up both partitions without waiting for its batch, and one of them goes to B.
      pairB.start(config, "pipeline1", new LinkedBlockingQueue<>(), false, CounterUtils.getThreadSafeSet());
      Indexer indexerA = pairA.getIndexer();
      Indexer indexerB = pairB.getIndexer();
      await("B never applied R2 for a partition", () -> SimulatedIndexer.indexOf(indexerB, "r2", null) >= 0);
      int moved = SimulatedIndexer.partitionOf(SimulatedIndexer.indexOf(indexerB, "r2", null));
      int kept = 1 - moved;

      // A's batch, on the wire since before the rebalance, now reaches the index.
      SimulatedIndexer.GATE.countDown();
      await("A's late delete was never applied", () -> SimulatedIndexer.indexOf(indexerA, "r1", moved) >= 0);
      await("A never re-applied R2 for the partition it kept",
          () -> SimulatedIndexer.indexOf(indexerA, "r2", kept) >= 0);
      await("offsets were not committed past R2 on both partitions", () -> committed(group, topic, 0) == 3
          && committed(group, topic, 1) == 3);

      List<String> applied = SimulatedIndexer.applied();
      System.out.println("KAF-32 reproduction (" + (deleteByQuery ? "delete-by-query" : "versioned delete by id")
          + "): partition " + moved + " moved to B. Applied, in order (A=" + System.identityHashCode(indexerA) + ", B="
          + System.identityHashCode(indexerB) + "):");
      applied.forEach(line -> System.out.println("  " + line));

      // B wrote R2 before A's delete landed
      assertTrue(SimulatedIndexer.indexOf(indexerB, "r2", moved) < SimulatedIndexer.indexOf(indexerA, "r1", moved));
      // control: on the partition A kept, A's own sends were applied in order and the file is there
      assertTrue("control failed: file" + kept + " should be in the index", SimulatedIndexer.isLive("file" + kept));
      // the race: the topic's last record for the file is a write, nothing is left to redeliver, and the file is gone
      assertEquals(3, committed(group, topic, moved));
      assertFalse("not reproduced: file" + moved + " is in the index", SimulatedIndexer.isLive("file" + moved));
    } finally {
      SimulatedIndexer.GATE.countDown();
      pairA.stop();
      pairB.stop();
    }
  }

  private static Config config(String topic, String group, int revocationWaitMs) {
    return ConfigFactory.parseString(String.join("\n",
        "connectors: []",
        "pipelines: [{name: \"pipeline1\", stages: [{class: \"com.kmwllc.lucille.stage.NopStage\"}]}]",
        "indexer {",
        "  class: \"" + SimulatedIndexer.class.getName() + "\"",
        "  idOverrideField: \"destId\"",
        "  batchSize: 4",
        "  batchTimeoutMs: 1000",
        "  deletionMarker { field: \"is_deleted\", value: \"true\" }",
        "  deleteByQuery { fieldNameField: \"dbq_field\", valueField: \"dbq_value\" }",
        "}",
        "kafka {",
        "  bootstrapServers: \"" + embeddedKafka.getBrokersAsString() + "\"",
        "  sourceTopic: \"" + topic + "\"",
        "  consumerGroupId: \"" + group + "\"",
        "  maxPollIntervalMs: 600000",
        "  maxRequestSize: 250000000",
        "  pollIntervalMs: 100",
        "  events: false",
        "  revocationWaitMs: " + revocationWaitMs,
        "  consumer: { heartbeat.interval.ms: 100 }",
        "}"));
  }

  private static Document upload(int partition, String record, Long version) {
    Document doc = Document.create("p" + partition + "-" + record);
    doc.setField("destId", "file" + partition);
    doc.setField("dir", "dir" + partition);
    if (version != null) {
      doc.setField("version", version);
    }
    return doc;
  }

  private static Document delete(int partition, String record, boolean byQuery) {
    Document doc = Document.create("p" + partition + "-" + record);
    doc.setField("is_deleted", "true");
    if (byQuery) {
      doc.setField("dbq_field", "dir");
      doc.setField("dbq_value", "dir" + partition);
    } else {
      doc.setField("destId", "file" + partition);
      doc.setField("version", 2L);
    }
    return doc;
  }

  private void send(String topic, int partition, Document doc) {
    producer.send(new ProducerRecord<>(topic, partition, doc.getId(), doc.toString()));
  }

  private static long committed(String group, String topic, int partition) {
    try {
      OffsetAndMetadata offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
          .get(new TopicPartition(topic, partition));
      return offset == null ? -1 : offset.offset();
    } catch (Exception e) {
      return -1;
    }
  }

  private static void await(String message, BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + WAIT_MS;
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() > deadline) {
        throw new AssertionError(message + ". Applied so far: " + SimulatedIndexer.applied());
      }
      Thread.sleep(50);
    }
  }

  /**
   * An indexer over an index shared by every instance, as two pods share one search engine. An upload or delete by id
   * that carries a version is applied only if the version is at least the one the index holds for that id (external
   * "greater than or equal" versioning); a delete leaves its version behind. Without a version, the last one applied
   * wins. A delete-by-query removes every document whose field has the value, whatever its version.
   *
   * <p>The first send, from any instance, that holds a delete blocks until the test releases it. It has passed the base
   * class's ownership check by then, so it stands for a request on the wire.
   */
  public static class SimulatedIndexer extends Indexer {

    public static final Spec SPEC = SpecBuilder.indexer().build();

    private record Entry(Long version, boolean live, String dir) {
    }

    static CountDownLatch GATE;
    static CountDownLatch HELD;
    static volatile List<String> heldBatch;
    private static AtomicBoolean gateTaken;
    private static final Map<String, Entry> INDEX = new HashMap<>();
    // one line per operation applied or rejected: "<instance> <record id> <outcome>"
    private static final List<String> APPLIED = new ArrayList<>();

    static void reset() {
      synchronized (INDEX) {
        INDEX.clear();
        APPLIED.clear();
      }
      GATE = new CountDownLatch(1);
      HELD = new CountDownLatch(1);
      gateTaken = new AtomicBoolean();
      heldBatch = null;
    }

    static List<String> applied() {
      synchronized (INDEX) {
        return new ArrayList<>(APPLIED);
      }
    }

    static boolean isLive(String id) {
      synchronized (INDEX) {
        Entry entry = INDEX.get(id);
        return entry != null && entry.live();
      }
    }

    // The position of the first accepted operation by the given instance for a record ("r1", "r2") of the given
    // partition, or of any partition if it is null. -1 if there is none.
    static int indexOf(Indexer instance, String record, Integer partition) {
      String prefix = System.identityHashCode(instance) + " p";
      List<String> lines = applied();
      for (int i = 0; i < lines.size(); i++) {
        String line = lines.get(i);
        if (line.startsWith(prefix) && line.contains("-" + record + " ") && line.endsWith("applied")
            && (partition == null || line.startsWith(prefix + partition + "-"))) {
          return i;
        }
      }
      return -1;
    }

    static int partitionOf(int position) {
      String line = applied().get(position);
      return Character.getNumericValue(line.charAt(line.indexOf(" p") + 2));
    }

    public SimulatedIndexer(Config config, IndexerContext context) {
      super(config, context);
    }

    @Override
    protected String getIndexerConfigKey() {
      return null;
    }

    @Override
    protected boolean checkConnection() {
      return true;
    }

    @Override
    public void closeConnection() {
    }

    @Override
    protected List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException {
      List<Document> documents = send.documents();
      if (documents.stream().anyMatch(this::isMarkedForDeletion) && gateTaken.compareAndSet(false, true)) {
        heldBatch = documents.stream().map(Document::getId).toList();
        HELD.countDown();
        try {
          GATE.await(2 * WAIT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IndexerException("Interrupted while held", e);
        }
      }
      synchronized (INDEX) {
        for (Document doc : documents) {
          APPLIED.add(System.identityHashCode(this) + " " + doc.getId() + " " + apply(doc));
        }
      }
      return List.of();
    }

    private String apply(Document doc) {
      if (isDeleteByQuery(doc)) {
        String field = getDeleteByQueryFieldName(doc);
        String value = getDeleteByQueryValue(doc);
        assertEquals("dir", field);
        INDEX.values().removeIf(entry -> entry.live() && value.equals(entry.dir()));
        return "delete-by-query " + field + "=" + value + " applied";
      }
      String id = getDestinationId(doc);
      assertNotNull(id);
      Long version = doc.has("version") ? doc.getLong("version") : null;
      Entry current = INDEX.get(id);
      boolean delete = isMarkedForDeletion(doc);
      String operation = (delete ? "delete " : "upload ") + id + " version " + version + " ";
      if (version != null && current != null && current.version() != null && version < current.version()) {
        return operation + "rejected (index has version " + current.version() + ")";
      }
      INDEX.put(id, new Entry(version, !delete, doc.getString("dir")));
      return operation + "applied";
    }
  }
}
