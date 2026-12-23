package com.kmwllc.lucille.core;
import static org.junit.Assert.assertTrue;

import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.message.MessengerException;
import com.kmwllc.lucille.message.TestMessenger;
import com.kmwllc.lucille.message.WorkerMessengerFactory;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

import static com.kmwllc.lucille.util.ThreadNameUtils.areLucilleThreadsRunning;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@RunWith(JUnit4.class)
public class WorkerPoolTest {

  @Test
  public void testParseConfig() throws Exception {
    Config config = ConfigFactory.load("WorkerPoolTest/config.conf");

    WorkerPool pool1 = new WorkerPool(config, "pipeline1", null, null, "");
    WorkerPool pool2 = new WorkerPool(config, "pipeline2", null, null, "");
    WorkerPool pool3 = new WorkerPool(config, "pipeline3", null, null, "");
    WorkerPool pool4 = new WorkerPool(ConfigFactory.empty(), "pipeline4", null, null, "");

    assertEquals(14, pool1.getNumWorkers());
    assertEquals(23, pool2.getNumWorkers());
    assertEquals(7, pool3.getNumWorkers());
    assertEquals(WorkerPool.DEFAULT_POOL_SIZE, pool4.getNumWorkers());


    pool1.stop();
    pool2.stop();
    pool3.stop();
    pool4.stop();
    pool1.join();
    pool2.join();
    pool3.join();
    pool4.join();
  }

  /**
   * Confirm that a worker's messenger is closed when the worker stopped.
   * This is important in kafka mode where we want to close any kafka client connections before
   * shutting down.
   *
   */
  @Test
  public void testManagerClose() throws Exception {
    TestMessenger messenger = Mockito.spy(new TestMessenger());
    WorkerMessengerFactory factory = WorkerMessengerFactory.getConstantFactory(messenger);
    WorkerPool pool = new WorkerPool(ConfigFactory.load("WorkerPoolTest/onePipeline.conf"),
        "pipeline1", null, factory, "metricsPrefix");
    pool.start();
    pool.stop();
    pool.join();
    verify(messenger, times(1)).close();
  }

  @Test
  public void testThreadCleanupUponEncounteringConfigProblem() throws Exception {

    TestMessenger messenger = Mockito.spy(new TestMessenger());
    WorkerMessengerFactory factory = WorkerMessengerFactory.getConstantFactory(messenger);
    Config config = ConfigFactory.load("WorkerPoolTest/config.conf");
    // pipeline12345 is not present in config.conf
    WorkerPool pool = new WorkerPool(config, "pipeline12345", null, factory, "");

    assertThrows(Exception.class, () -> { pool.start(); });

    assertFalse(areLucilleThreadsRunning());
  }

  @Test
  public void testThreadCleanupUponEncounteringNullMessenger() throws Exception {
    Config config = ConfigFactory.load("WorkerPoolTest/config.conf");
    WorkerPool pool = new WorkerPool(config, "pipeline1", null, null, "");

    assertThrows(Exception.class, () -> { pool.start(); });

    assertFalse(areLucilleThreadsRunning());
  }

  @Test
  public void testThreadCleanupWhenAMessengerCannotBeCreated() throws Exception {
    // as when a Kafka messenger finds its fail topic missing: the first worker has started by the time the second fails
    Config config = ConfigFactory.load("WorkerPoolTest/config.conf");
    AtomicInteger created = new AtomicInteger();
    WorkerMessengerFactory factory = () -> {
      if (created.incrementAndGet() > 1) {
        throw new IllegalStateException("Could not confirm that the fail topic \"pipeline3_fail\" exists");
      }
      return new TestMessenger();
    };
    WorkerPool pool = new WorkerPool(config, "pipeline3", null, factory, "");

    IllegalStateException e = assertThrows(IllegalStateException.class, pool::start);
    assertTrue(e.getMessage().contains("pipeline3_fail"));
    pool.join();

    assertEquals(2, created.get());
    assertFalse(pool.isAlive());
    assertFalse(areLucilleThreadsRunning());
  }

  @Test
  public void testMessengerIsClosedWhenAWorkerCannotBeCreated() throws Exception {
    TestMessenger messenger = Mockito.spy(new TestMessenger());
    Config config = ConfigFactory.parseString("pipelines: [{name: p, threads: 1, stages: ["
        + "{class: \"com.kmwllc.lucille.stage.ErrorStage\", exceptionOnStart: true}]}]");
    WorkerPool pool = new WorkerPool(config, "p", null, WorkerMessengerFactory.getConstantFactory(messenger), "");

    assertThrows(StageException.class, pool::start);

    verify(messenger, times(1)).close();
    assertFalse(areLucilleThreadsRunning());
  }

  @Test
  public void testAnErrorStartingAWorkerStopsTheOthers() throws Exception {
    // as when the second worker runs out of memory loading a model: the first is already running
    TestMessenger first = Mockito.spy(new TestMessenger());
    TestMessenger second = Mockito.spy(new TestMessenger());
    Iterator<TestMessenger> messengers = List.of(first, second).iterator();
    ErrorOnSecondStartStage.starts.set(0);
    Config config = ConfigFactory.parseString("pipelines: [{name: p, threads: 2, stages: ["
        + "{class: \"" + ErrorOnSecondStartStage.class.getName() + "\"}]}]");
    WorkerPool pool = new WorkerPool(config, "p", null, messengers::next, "");

    assertThrows(OutOfMemoryError.class, pool::start);
    pool.join(5000);

    assertFalse(pool.isAlive());
    verify(first, times(1)).close();
    verify(second, times(1)).close();
    assertFalse(areLucilleThreadsRunning());
  }

  public static class ErrorOnSecondStartStage extends Stage {

    public static final Spec SPEC = SpecBuilder.stage().build();

    static final AtomicInteger starts = new AtomicInteger();

    public ErrorOnSecondStartStage(Config config) {
      super(config);
    }

    @Override
    public void start() {
      if (starts.incrementAndGet() == 2) {
        throw new OutOfMemoryError("simulated");
      }
    }

    @Override
    public Iterator<Document> processDocument(Document doc) {
      return null;
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // failure detection (LC-987)

  @Test
  public void testDeadWorkerIsReportedAndFailsThePool() throws Exception {
    TestMessenger messenger = Mockito.spy(new TestMessenger());
    Mockito.doThrow(new MessengerException("Polling failed", new java.io.IOException("topic authorization failed")))
        .when(messenger).pollDocToProcess();
    WorkerMessengerFactory factory = WorkerMessengerFactory.getConstantFactory(messenger);
    WorkerPool pool = new WorkerPool(ConfigFactory.load("WorkerPoolTest/onePipeline.conf"),
        "pipeline1", null, factory, "metricsPrefix");

    java.util.concurrent.CountDownLatch notified = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.atomic.AtomicReference<Throwable> reported = new java.util.concurrent.atomic.AtomicReference<>();
    pool.setFailureListener(t -> {
      reported.set(t);
      notified.countDown();
    });
    pool.start();
    try {
      assertTrue(notified.await(15, java.util.concurrent.TimeUnit.SECONDS));
      assertTrue(pool.isFailed());
      assertTrue(String.valueOf(reported.get()), reported.get() instanceof MessengerException);
      assertTrue(reported.get().getCause() instanceof java.io.IOException);
      assertFalse(pool.isAlive());
    } finally {
      pool.stop();
      pool.join();
    }
  }

  @Test
  public void testStoppedWorkersAreNotAFailure() throws Exception {
    TestMessenger messenger = new TestMessenger();
    WorkerMessengerFactory factory = WorkerMessengerFactory.getConstantFactory(messenger);
    WorkerPool pool = new WorkerPool(ConfigFactory.load("WorkerPoolTest/onePipeline.conf"),
        "pipeline1", null, factory, "metricsPrefix");
    pool.start();
    assertTrue(pool.isAlive());
    pool.stop();
    pool.join();
    assertFalse(pool.isAlive());
    assertFalse(pool.isFailed());
  }

  @Test
  public void testExitOnTimeoutFailsThePoolInsteadOfTheJvm() throws Exception {
    // a worker that has not polled for maxProcessingSecs is interrupted and reported; nothing calls System.exit
    TestMessenger messenger = Mockito.spy(new TestMessenger());
    Mockito.doAnswer(invocation -> {
      Thread.sleep(60000);
      return null;
    }).when(messenger).pollDocToProcess();
    WorkerMessengerFactory factory = WorkerMessengerFactory.getConstantFactory(messenger);
    WorkerPool pool = new WorkerPool(ConfigFactory.load("WorkerPoolTest/exitOnTimeout.conf"),
        "pipeline1", null, factory, "metricsPrefix");

    java.util.concurrent.CountDownLatch notified = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.atomic.AtomicReference<Throwable> reported = new java.util.concurrent.atomic.AtomicReference<>();
    pool.setFailureListener(t -> {
      reported.set(t);
      notified.countDown();
    });
    pool.start();
    try {
      assertTrue(notified.await(15, java.util.concurrent.TimeUnit.SECONDS));
      assertTrue(String.valueOf(reported.get()), reported.get() instanceof java.util.concurrent.TimeoutException);
      pool.join(5000);
      assertFalse(pool.isAlive());
    } finally {
      pool.stop();
      pool.join();
    }
  }

}
