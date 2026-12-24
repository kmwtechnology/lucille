package com.kmwllc.lucille.core;

import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.kmwllc.lucille.message.KafkaConsumerMetrics;
import com.kmwllc.lucille.message.WorkerMessenger;
import com.kmwllc.lucille.message.WorkerMessengerFactory;
import com.kmwllc.lucille.util.LogUtils;
import com.kmwllc.lucille.util.ThreadNameUtils;
import com.typesafe.config.Config;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.commons.lang3.concurrent.BasicThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.TimerTask;
import org.slf4j.MDC;

/**
 * Starts and watches a set of {@link Worker} threads for one pipeline.
 *
 * <p>The pool's watcher notices a worker thread that ended without being asked to stop, or (when
 * <code>worker.exitOnTimeout</code> is set) one that has not polled for <code>worker.maxProcessingSecs</code>, and
 * records the pool as failed; see {@link #getThrowable()} and {@link #setFailureListener}. The hosting component decides
 * what a failed pool means: a Runner fails the run, a standalone worker process exits non-zero. The pool itself never
 * exits the JVM.
 *
 * <p>An application that runs a pool itself, rather than through the Runner or the Worker launch, has to watch it:
 * <ul>
 *   <li>{@link #start()} throws if a worker can't be started, having stopped the workers it had already started. A
 *   Kafka messenger whose fail topic is enabled and does not exist fails this way.</li>
 *   <li>After that, check {@link #isFailed()}, or register a callback with {@link #setFailureListener}.
 *   {@link #getThrowable()} gives the cause. A worker thread stops, for instance, when its messenger fails, such as when
 *   a document can't be written to the fail topic.</li>
 *   <li>{@link #isAlive()} alone is not enough: it stays true while any worker thread is running, so it misses one
 *   dead thread among several.</li>
 * </ul>
 */
public class WorkerPool {

  public static final int DEFAULT_POOL_SIZE = 1;

  private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);
  private static final long WATCHER_PERIOD_MILLISECONDS = 500;
  // how long stop() waits for the watcher thread to exit after its executor has terminated
  private static final long WATCHER_THREAD_JOIN_MILLISECONDS = 5000;

  private final List<WorkerThread> threads = new ArrayList<>();
  private ScheduledExecutorService watcherService;
  // the thread the watcher executor runs on; recorded so stop() can wait for it to actually exit
  private final AtomicReference<Thread> watcherThread = new AtomicReference<>();

  // set by stop(): a worker thread that ends afterwards is doing what it was told
  private volatile boolean stopRequested = false;
  // the first failure of any worker, or null while every worker is healthy
  private final AtomicReference<Throwable> failure = new AtomicReference<>();
  private volatile Consumer<Throwable> failureListener;
  // worker threads whose failure has already been recorded and logged
  private final List<WorkerThread> reportedThreads = new ArrayList<>();
  public static final String HEARTBEAT_LOG_NAME = "com.kmwllc.lucille.core.Heartbeat";
  private static final Logger heartbeatLog = LoggerFactory.getLogger(HEARTBEAT_LOG_NAME);

  private final boolean enableHeartbeat;
  private final int maxProcessingSecs;
  private final boolean exitOnTimeout;

  private final Config config;
  private final String pipelineName;
  // The current runId, if in a local mode.
  private final String localRunId;
  private Integer numWorkers = null;
  private final WorkerMessengerFactory workerMessengerFactory;
  private boolean started = false;
  private final int logSeconds;
  private final String metricsPrefix;

  public WorkerPool(Config config, String pipelineName, String localRunId, WorkerMessengerFactory factory, String metricsPrefix) {
    this.config = config;
    this.pipelineName = pipelineName;
    this.localRunId = localRunId;
    this.workerMessengerFactory = factory;
    this.metricsPrefix = metricsPrefix;
    try {
      this.numWorkers = Pipeline.getIntProperty(config, pipelineName, "threads");
    } catch (PipelineException e) {
      log.error("Error reading pipeline config", e);
    }
    if (this.numWorkers == null) {
      this.numWorkers = ConfigUtils.getIntOrDefault(config, "worker.threads", DEFAULT_POOL_SIZE);
    }
    this.logSeconds = ConfigUtils.getOrDefault(config, "log.intervalSecs", LogUtils.DEFAULT_LOG_SECONDS);
    this.enableHeartbeat = ConfigUtils.getBooleanOrDefault(config, "worker.enableHeartbeat", false);
    // maxProcessingSecs default should be at least 10 minutes
    this.maxProcessingSecs = ConfigUtils.getIntOrDefault(config, "worker.maxProcessingSecs", 10 * 60);
    this.exitOnTimeout = ConfigUtils.getBooleanOrDefault(config, "worker.exitOnTimeout", false);
  }

  public void start() throws Exception {
    if (started) {
      throw new IllegalStateException("WorkerPool can be started at most once");
    }
    started = true;
    log.info("Starting {} worker threads for pipeline {}", numWorkers, pipelineName);
    List<Worker> workers = new ArrayList<>();

    try {
      for (int i = 0; i < numWorkers; i++) {
        WorkerMessenger messenger = workerMessengerFactory.create();

        String name = ThreadNameUtils.createName("Worker-" + (i + 1), localRunId);
        // will throw exception if pipeline has errors
        Worker worker;
        try {
          worker = new Worker(config, messenger, localRunId, pipelineName, metricsPrefix);
        } catch (Throwable t) {
          // a Worker closes its messenger as its thread ends; without a Worker that is left to do here
          closeMessenger(messenger);
          throw t;
        }
        workers.add(worker);
        // start workerThread
        threads.add(Worker.startThread(worker, name));
      }

      watcherService = startWatcher(maxProcessingSecs);
    } catch (Throwable t) {
      log.error("Exception caught when starting Worker threads; aborting");
      try {
        stop();
      } catch (Exception e2) {
        log.error("Exception caught when attempting to stop Worker threads because of a startup problem", e2);
      }
      throw t;
    }
  }

  private static void closeMessenger(WorkerMessenger messenger) {
    if (messenger != null) {
      try {
        messenger.close();
      } catch (Exception e) {
        log.error("Error closing the messenger of a Worker that could not be created", e);
      }
    }
  }

  public void stop() {
    log.debug("Stopping {} worker threads", threads.size());
    stopRequested = true;
    for (WorkerThread workerThread : threads) {
      workerThread.terminate();
    }
    // shutdown watcherService gracefully
    if (watcherService != null) {
      stopWatcher(watcherService);
    }
    // tell one of the threads to log its metrics;
    // the output should be the same for any thread;
    // all threads get their metrics via a shared registry using the same naming scheme,
    // so the metrics are collected across all the threads
    if (!threads.isEmpty()) {
      threads.get(0).logMetrics();
    }
  }

  public void join() throws InterruptedException {
    for (WorkerThread workerThread : threads) {
      workerThread.join();
    }
  }

  public void join(long millis) throws InterruptedException {
    for (WorkerThread workerThread : threads) {
      workerThread.join(millis);
    }
  }

  public int getNumWorkers() {
    return numWorkers;
  }

  /**
   * @return Whether any worker thread is still running.
   */
  public boolean isAlive() {
    for (WorkerThread workerThread : threads) {
      if (workerThread.isAlive()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Registers the callback to invoke, from the watcher thread, the first time a worker fails. If the pool has already
   * failed, the callback is invoked immediately.
   */
  public void setFailureListener(Consumer<Throwable> listener) {
    this.failureListener = listener;
    Throwable existing = failure.get();
    if (existing != null && listener != null) {
      listener.accept(existing);
    }
  }

  /**
   * @return The Throwable that stopped the first worker to fail, or null if no worker has failed. A worker that stops
   * because {@link #stop()} was called has not failed.
   */
  public Throwable getThrowable() {
    return failure.get();
  }

  /**
   * Whether any worker has failed. Not a plain state read: this first checks for a worker thread that died without
   * reporting, rather than waiting for the watcher's next tick, so that a caller asking right after a run sees a worker
   * that died moments ago.
   */
  public boolean isFailed() {
    detectDeadWorkers();
    return failure.get() != null;
  }

  /** Records a failure for every worker thread that ended without stop() having been called. */
  private void detectDeadWorkers() {
    if (stopRequested) {
      return;
    }
    for (WorkerThread thread : threads) {
      // without this check the run would wait for the connector timeout
      if (!thread.isAlive()) {
        Throwable cause = thread.getThrowable();
        if (cause == null) {
          cause = new IllegalStateException("Worker thread " + thread.getName() + " ended unexpectedly.");
        }
        workerFailed(thread, cause);
      }
    }
  }

  private void workerFailed(WorkerThread thread, Throwable cause) {
    synchronized (reportedThreads) {
      if (reportedThreads.contains(thread)) {
        return;
      }
      reportedThreads.add(thread);
    }
    if (failure.compareAndSet(null, cause)) {
      log.error("Worker {} failed; the pool is marked as failed.", thread.getName(), cause);
      Consumer<Throwable> listener = failureListener;
      if (listener != null) {
        try {
          listener.accept(cause);
        } catch (Exception e) {
          log.error("Error notifying failure listener", e);
        }
      }
    } else {
      log.error("Worker {} failed.", thread.getName(), cause);
    }
  }

  private ScheduledExecutorService startWatcher(int maxProcessingSecs) {
    TimerTask watcher = new TimerTask() {

      private final MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
      private final com.codahale.metrics.Timer timer = metrics.timer(metricsPrefix + Worker.METRICS_SUFFIX);
      private Instant lastLogInstant = null;

      @Override
      public void run() {
        MDC.put(Document.RUNID_FIELD, localRunId);
        // log statistics about pipeline rate and latency
        if (lastLogInstant==null || Duration.between(lastLogInstant, Instant.now()).getSeconds() >= logSeconds) {
          lastLogInstant = Instant.now();
          // the Kafka summary is empty unless the workers read from Kafka
          log.info((String.format("%d docs processed. One minute rate: %.2f docs/sec. Mean pipeline latency: %.2f ms/doc. ",
              timer.getCount(), timer.getOneMinuteRate(), timer.getSnapshot().getMean() / 1000000)
              + KafkaConsumerMetrics.workerSummary(pipelineName)).trim());

          // write message to heartbeat log
          if (enableHeartbeat) {
            heartbeatLog.info("Issuing heartbeat");
            if (heartbeatLog.isDebugEnabled()) {
              heartbeatLog.debug("Thread Dump:\n{}",
                  Arrays.toString(
                      ManagementFactory.getThreadMXBean().dumpAllThreads(true, true)));
            }
          }
        }

        detectDeadWorkers();

        for (WorkerThread thread : threads) {
          Worker worker = thread.getWorker();

          // look for workers that might be "stuck"
          if (thread.isAlive()
              && Duration.between(worker.getPreviousPollInstant().get(), Instant.now()).getSeconds() > maxProcessingSecs) {
            log.error("Worker {} has not polled in {} seconds.", thread.getName(), maxProcessingSecs);
            if (exitOnTimeout) {
              // fail the worker rather than the JVM: the Runner or launcher hosting this pool decides what happens next
              log.error("Interrupting worker {} because the maximum allowed time between polls is exceeded.", thread.getName());
              workerFailed(thread, new TimeoutException(
                  "Worker " + thread.getName() + " has not polled in " + maxProcessingSecs + " seconds."));
              thread.terminate();
              thread.interrupt();
            }
          }
        }
      }
    };

    // creating a thread factory for executor to use
    BasicThreadFactory factory = new BasicThreadFactory.Builder()
        .namingPattern(ThreadNameUtils.createName("WorkerWatcherExecutorService", localRunId))
        .daemon(true)
        .priority(Thread.NORM_PRIORITY)
        .build();

    // record the watcher's thread as it is created, so stopWatcher() can wait for the thread itself to exit
    ThreadFactory recordingFactory = runnable -> {
      Thread thread = factory.newThread(runnable);
      watcherThread.set(thread);
      return thread;
    };

    ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(recordingFactory);
    executor.scheduleAtFixedRate(watcher, 1, WATCHER_PERIOD_MILLISECONDS, TimeUnit.MILLISECONDS);
    return executor;
  }

  private void stopWatcher(ExecutorService executorService) {
    executorService.shutdown(); // disable new tasks from being submitted
    try {
      // wait a while for existing tasks to terminate
      if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
        executorService.shutdownNow(); // Cancel currently executing tasks
        // wait a while for tasks to respond to being cancelled
        if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
          log.error("Worker watcher did not terminate.");
          return;
        }
      }
      // the executor reports terminated slightly before its thread finishes exiting; wait for the thread itself
      joinWatcherThread();
    } catch (InterruptedException ex) {
      // cancel if current thread also interrupted
      executorService.shutdownNow();
      // preserve interrupt status
      Thread.currentThread().interrupt();
    }
  }

  private void joinWatcherThread() throws InterruptedException {
    Thread thread = watcherThread.get();
    if (thread == null || thread == Thread.currentThread()) {
      return;
    }
    thread.join(WATCHER_THREAD_JOIN_MILLISECONDS);
    if (thread.isAlive()) {
      log.warn("Worker watcher thread {} is still alive {} ms after its executor terminated.",
          thread.getName(), WATCHER_THREAD_JOIN_MILLISECONDS);
    }
  }

}
