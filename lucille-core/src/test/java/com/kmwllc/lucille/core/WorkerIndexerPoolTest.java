package com.kmwllc.lucille.core;

import static com.kmwllc.lucille.util.ThreadNameUtils.areLucilleThreadsRunning;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.junit.Test;
import com.codahale.metrics.MetricFilter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.kmwllc.lucille.message.HybridWorkerMessenger;
import com.kmwllc.lucille.message.KafkaConsumerMetrics;
import com.kmwllc.lucille.util.LogUtils;
import com.kmwllc.lucille.util.StoringAppender;
import com.typesafe.config.ConfigValueFactory;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests WorkerIndexerPool.
 *
 * Note: There is additional coverage in HybridKafkaTest.testWorkerIndexerPool();
 * that test is in a separate class because it depends on an embedded test environment
 */
@RunWith(JUnit4.class)
public class WorkerIndexerPoolTest {

  @Test
  public void testParseConfig() throws Exception {
    // reuse basic config from WorkerPoolTest
    Config config = ConfigFactory.load("WorkerPoolTest/config.conf");

    WorkerIndexerPool pool1 = new WorkerIndexerPool(config, "pipeline1", true, null);
    WorkerIndexerPool pool2 = new WorkerIndexerPool(config, "pipeline2", true, null);
    WorkerIndexerPool pool3 = new WorkerIndexerPool(config, "pipeline3", true, null);
    WorkerIndexerPool pool4 = new WorkerIndexerPool(ConfigFactory.empty(), "pipeline4", true, null);

    assertEquals(14, pool1.getNumWorkers());
    assertEquals(23, pool2.getNumWorkers());
    assertEquals(7, pool3.getNumWorkers());
    assertEquals(WorkerPool.DEFAULT_POOL_SIZE, pool4.getNumWorkers());
  }

  @Test
  public void testThreadCleanupUponEncounteringConfigProblem() throws Exception {
    // simulate a config error by passing an empty config to WorkerIndexerPool
    Config config = ConfigFactory.empty();
    WorkerIndexerPool pool = new WorkerIndexerPool(config, "pipeline12345", true, null);

    assertThrows(Exception.class, () -> { pool.start(); });

    assertFalse(areLucilleThreadsRunning());
  }

  @Test
  public void testMinRemainingCapacity() throws Exception {
    LinkedBlockingQueue<Document> roomy = new LinkedBlockingQueue<>(10);
    LinkedBlockingQueue<Document> tight = new LinkedBlockingQueue<>(3);
    tight.add(Document.create("doc1"));
    tight.add(Document.create("doc2"));

    assertEquals(1, WorkerIndexerPool.minRemainingCapacity(List.of(roomy, tight)));

    tight.add(Document.create("doc3"));
    assertEquals(0, WorkerIndexerPool.minRemainingCapacity(List.of(roomy, tight)));

    assertEquals(10, WorkerIndexerPool.minRemainingCapacity(Arrays.asList(roomy, null)));
    assertEquals(0, WorkerIndexerPool.minRemainingCapacity(List.of()));
  }

  @Test
  public void testStatusMessageIncludesKafkaAndQueueMetricsOnceRegistered() throws Exception {
    String pipeline = "workerIndexerPoolStatusTest";
    MetricRegistry registry = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    registry.removeMatching(MetricFilter.startsWith(pipeline + "."));
    try {
      WorkerIndexerPool pool = new WorkerIndexerPool(ConfigFactory.empty(), pipeline, true, null);
      // before any messenger exists, only the pipeline's own numbers
      assertEquals("0 docs processed. One minute rate: 0.00 docs/sec. Mean pipeline latency: 0.00 ms/doc.",
          pool.statusMessage(true));

      // what a HybridWorkerMessenger for the pipeline registers
      KafkaConsumerMetrics.forWorker(pipeline);
      registry.meter(pipeline + HybridWorkerMessenger.INDEXER_QUEUE_FULL_SUFFIX).mark(3);

      String periodic = pool.statusMessage(true);
      assertTrue(periodic, periodic.contains(" Kafka: 0 polls, mean 0.00 ms; 0 commits, mean 0.00 ms, 0 failed."));
      assertTrue(periodic, periodic.endsWith(" Indexer queue: 3 docs waited for space, lowest remaining capacity 0."));
      String onStop = pool.statusMessage(false);
      assertTrue(onStop, onStop.endsWith(" Indexer queue: 3 docs waited for space."));
    } finally {
      registry.removeMatching(MetricFilter.startsWith(pipeline + "."));
    }
  }

  @Test
  public void testWarnsOnceAboutWorkerSettingsThatHaveNoEffect() throws Exception {
    // attach a StoringAppender to the pool's logger to capture the warning (see RunnerTest.testPublisherCountLogMessage)
    StoringAppender appender = new StoringAppender();
    appender.start();
    Logger logger = (Logger) LogManager.getLogger(WorkerIndexerPool.class);
    logger.addAppender(appender);
    try {
      // reuse basic config from WorkerPoolTest, which sets none of the three
      Config base = ConfigFactory.load("WorkerPoolTest/config.conf");
      new WorkerIndexerPool(base, "pipeline1", true, null);
      assertEquals(List.of(), appender.getMessages());

      Config heartbeat = base.withValue("worker.enableHeartbeat", ConfigValueFactory.fromAnyRef(true));
      new WorkerIndexerPool(heartbeat, "pipeline1", true, null);
      assertEquals(List.of("worker.enableHeartbeat is set but has no effect in a WorkerIndexer: this mode writes no "
          + "heartbeat log and does not detect or interrupt a stuck worker."), appender.getMessages());
      appender.clear();

      Config maxProcessingSecs = base.withValue("worker.maxProcessingSecs", ConfigValueFactory.fromAnyRef(600));
      new WorkerIndexerPool(maxProcessingSecs, "pipeline1", true, null);
      assertEquals(1, appender.getMessages().size());
      assertTrue(appender.getMessages().get(0).startsWith("worker.maxProcessingSecs is set but has no effect"));
      appender.clear();

      Config exitOnTimeout = base.withValue("worker.exitOnTimeout", ConfigValueFactory.fromAnyRef(true));
      new WorkerIndexerPool(exitOnTimeout, "pipeline1", true, null);
      assertEquals(1, appender.getMessages().size());
      assertTrue(appender.getMessages().get(0).startsWith("worker.exitOnTimeout is set but has no effect"));
      appender.clear();

      // all three are named in one warning
      Config all = heartbeat.withFallback(maxProcessingSecs).withFallback(exitOnTimeout);
      new WorkerIndexerPool(all, "pipeline1", true, null);
      assertEquals(1, appender.getMessages().size());
      assertTrue(appender.getMessages().get(0).startsWith(
          "worker.enableHeartbeat, worker.maxProcessingSecs, worker.exitOnTimeout are set but have no effect"));
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }

  @Test
  public void testIndexerQueueCapacity() {
    // unset: the default
    WorkerIndexerPool pool = new WorkerIndexerPool(ConfigFactory.empty(), "pipeline1", true, null);
    assertEquals(WorkerIndexer.DEFAULT_INDEXER_QUEUE_CAPACITY, pool.getIndexerQueueCapacity());

    Config config = ConfigFactory.parseString("worker { indexerQueueCapacity: 250 }");
    assertEquals(250, new WorkerIndexerPool(config, "pipeline1", true, null).getIndexerQueueCapacity());
    // the setting is part of the worker block, so config validation accepts it
    Worker.SPEC.validate(config.getConfig("worker"), "worker");

    // a value below 1 fails when the pool is created, before any pair is started
    for (int invalid : new int[] {0, -1}) {
      Config invalidConfig = ConfigFactory.parseString("worker { indexerQueueCapacity: " + invalid + " }");
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
          () -> new WorkerIndexerPool(invalidConfig, "pipeline1", true, null));
      assertEquals("worker.indexerQueueCapacity must be at least 1, but is " + invalid + ".", e.getMessage());
    }
  }

  // A pool of two pairs whose WorkerIndexers are mocks, so that the order and number of the calls stop() makes can be
  // checked without Kafka. The pool is started; the caller closes the MockedConstruction.
  private static WorkerIndexerPool startPoolOfMockedPairs() throws Exception {
    Config config = ConfigFactory.parseString("pipelines: [{name: \"pipeline1\", threads: 2, stages: []}]");
    WorkerIndexerPool pool = new WorkerIndexerPool(config, "pipeline1", true, null);
    pool.start();
    return pool;
  }

  private static MockedConstruction<WorkerIndexer> mockWorkerIndexers() {
    return Mockito.mockConstruction(WorkerIndexer.class, (pair, context) -> {
      // the pool logs the first pair's metrics when it stops
      when(pair.getWorker()).thenReturn(new WorkerThread(mock(Worker.class), "test-worker"));
    });
  }

  @Test
  public void testSecondStopDoesNotWaitAgain() throws Exception {
    try (MockedConstruction<WorkerIndexer> pairs = mockWorkerIndexers()) {
      WorkerIndexerPool pool = startPoolOfMockedPairs();
      pool.stop(50);
      // Launch stops the pool and then exits, which runs the shutdown hook's stop: threads the first stop gave up on
      // must not be waited for a second time
      pool.stop(50);
      pool.stop();

      assertEquals(2, pairs.constructed().size());
      for (WorkerIndexer pair : pairs.constructed()) {
        verify(pair, times(1)).terminateIndexer();
        verify(pair, times(1)).joinIndexer(anyLong());
        verify(pair, times(1)).terminateWorker();
        verify(pair, times(1)).joinWorker(anyLong());
      }
    }
  }

  @Test
  public void testStopClearsEveryQueueBeforeWaitingForAnyWorker() throws Exception {
    try (MockedConstruction<WorkerIndexer> pairs = mockWorkerIndexers()) {
      WorkerIndexerPool pool = startPoolOfMockedPairs();
      pool.stop(50);

      WorkerIndexer first = pairs.constructed().get(0);
      WorkerIndexer second = pairs.constructed().get(1);
      // the second pair's Worker, blocked on a full queue, is freed before the first pair's Worker is waited for; and
      // only after its Indexer has stopped and it has been terminated, so that it exits rather than taking another record
      InOrder order = inOrder(first, second);
      order.verify(first).joinIndexer(anyLong());
      order.verify(second).joinIndexer(anyLong());
      order.verify(first).terminateWorker();
      order.verify(second).terminateWorker();
      order.verify(first).clearQueue();
      order.verify(second).clearQueue();
      order.verify(first).joinWorker(anyLong());
      order.verify(second).joinWorker(anyLong());
    }
  }

  @Test
  public void testInterruptDuringStopIsRestoredOnlyAfterEveryPairIsStopped() throws Exception {
    try (MockedConstruction<WorkerIndexer> pairs = Mockito.mockConstruction(WorkerIndexer.class, (pair, context) -> {
      when(pair.getWorker()).thenReturn(new WorkerThread(mock(Worker.class), "test-worker"));
      // the wait for the first pair's Indexer is interrupted
      when(pair.joinIndexer(anyLong())).thenReturn(context.getCount() == 1);
      // no later wait sees the interrupt flag, which would end a real join at once
      when(pair.joinWorker(anyLong())).thenAnswer(invocation -> {
        assertFalse(Thread.currentThread().isInterrupted());
        return false;
      });
    })) {
      WorkerIndexerPool pool = startPoolOfMockedPairs();
      try {
        pool.stop(50);
        for (WorkerIndexer pair : pairs.constructed()) {
          verify(pair).joinIndexer(anyLong());
          verify(pair).joinWorker(anyLong());
        }
        assertTrue(Thread.currentThread().isInterrupted());
      } finally {
        // clear the flag for the tests that follow
        Thread.interrupted();
      }
    }
  }

  @Test
  public void testInterruptDoesNotShortenAPairsStop() throws Exception {
    // an Indexer that does not stop, and a Worker that stops when it is terminated
    CountDownLatch releaseIndexer = new CountDownLatch(1);
    Thread indexerThread = new Thread(() -> {
      try {
        releaseIndexer.await();
      } catch (InterruptedException e) {
        // ends the thread
      }
    });
    CountDownLatch workerTerminated = new CountDownLatch(1);
    Worker worker = mock(Worker.class);
    doAnswer(invocation -> {
      workerTerminated.await();
      return null;
    }).when(worker).run();
    doAnswer(invocation -> {
      workerTerminated.countDown();
      return null;
    }).when(worker).terminate();
    WorkerThread workerThread = new WorkerThread(worker, "test-worker");
    indexerThread.start();
    workerThread.start();

    WorkerIndexer pair = new WorkerIndexer(mock(Indexer.class), indexerThread, workerThread, new LinkedBlockingQueue<>());
    long timeoutMs = 300;
    try {
      Thread.currentThread().interrupt();
      long start = System.nanoTime();
      pair.stop(timeoutMs);
      long elapsedMs = (System.nanoTime() - start) / 1_000_000;

      // the Indexer is still given its whole wait, and the Worker is then waited for until it has stopped
      assertTrue("stop took " + elapsedMs + " ms", elapsedMs >= timeoutMs - 20);
      assertFalse(workerThread.isAlive());
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
      releaseIndexer.countDown();
      indexerThread.join(5000);
    }
  }

  @Test
  public void testFailedStartLeavesNoIndexerThreadRunning() throws Exception {
    // the messengers and the Indexer are created, but the pipeline cannot be: its stage does not exist. No broker is
    // needed, as nothing connects before the Worker starts polling.
    Config config = ConfigFactory.parseString("pipelines: [{name: \"pipeline1\", stages: "
        + "[{class: \"com.kmwllc.lucille.stage.NoSuchStage\"}]}]\n"
        + "indexer { class: \"" + RecordingIndexer.class.getName() + "\" }\n"
        + "kafka { bootstrapServers: \"localhost:9090\", consumerGroupId: \"lucille_workers\", "
        + "maxPollIntervalMs: 600000, maxRequestSize: 250000000, events: false }");
    RecordingIndexer.ran = false;
    RecordingIndexer.closed = false;
    WorkerIndexer pair = new WorkerIndexer();

    assertThrows(Exception.class, () -> pair.start(config, "pipeline1", new LinkedBlockingQueue<>(), true, null));

    // the Indexer was created, so the failure came after it; give a wrongly started thread time to get going
    assertTrue(pair.getIndexer() instanceof RecordingIndexer);
    Thread.sleep(300);
    assertFalse("the Indexer thread was started and left running", RecordingIndexer.ran);
    assertTrue("the Indexer's connection was not closed", RecordingIndexer.closed);
    assertFalse(areLucilleThreadsRunning());
  }

  @Test
  public void testErrorDuringStartClosesTheIndexer() throws Exception {
    // as when a stage's native library is missing
    Config config = ConfigFactory.parseString("pipelines: [{name: \"pipeline1\", stages: "
        + "[{class: \"" + ErrorOnStartStage.class.getName() + "\"}]}]\n"
        + "indexer { class: \"" + RecordingIndexer.class.getName() + "\" }\n"
        + "kafka { bootstrapServers: \"localhost:9090\", consumerGroupId: \"lucille_workers\", "
        + "maxPollIntervalMs: 600000, maxRequestSize: 250000000, events: false }");
    RecordingIndexer.ran = false;
    RecordingIndexer.closed = false;

    assertThrows(UnsatisfiedLinkError.class,
        () -> new WorkerIndexer().start(config, "pipeline1", new LinkedBlockingQueue<>(), true, null));

    assertFalse(RecordingIndexer.ran);
    assertTrue("the Indexer's connection was not closed", RecordingIndexer.closed);
    assertFalse(areLucilleThreadsRunning());
  }

  public static class ErrorOnStartStage extends Stage {

    public static final Spec SPEC = SpecBuilder.stage().build();

    public ErrorOnStartStage(Config config) {
      super(config);
    }

    @Override
    public void start() {
      throw new UnsatisfiedLinkError("no such library");
    }

    @Override
    public Iterator<Document> processDocument(Document doc) {
      return null;
    }
  }

  // An indexer that records whether it was run and whether its connection was closed.
  public static class RecordingIndexer extends Indexer {

    public static final Spec SPEC = SpecBuilder.indexer().build();

    static volatile boolean ran = false;
    static volatile boolean closed = false;

    public RecordingIndexer(Config config, IndexerContext context) {
      super(config, context);
    }

    @Override
    public void run() {
      ran = true;
      super.run();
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
      closed = true;
    }

    @Override
    protected List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException {
      return List.of();
    }
  }
}
