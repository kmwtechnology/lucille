package com.kmwllc.lucille.core;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.kmwllc.lucille.message.HybridWorkerMessenger;
import com.kmwllc.lucille.message.KafkaConsumerMetrics;
import com.kmwllc.lucille.util.LogUtils;
import com.typesafe.config.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.BlockingQueue;

/**
 * Starts a set of {@link WorkerIndexer} pairs, each a Worker thread and an Indexer thread, for one pipeline.
 *
 * <p>An application that runs a pool itself, rather than through the WorkerIndexer launch, has to watch it:
 * <ul>
 *   <li>{@link #start()} throws if a pair can't be started, having stopped the pairs it had already started. A Kafka
 *   messenger whose fail topic is enabled and does not exist fails this way.</li>
 *   <li>After that, check {@link #isAlive()}, which is false as soon as either thread of any pair has stopped. A Worker
 *   thread stops, for instance, when its messenger fails, such as when a document can't be written to the fail topic.
 *   The WorkerIndexer launch exits non-zero when it sees this. The pool has no <code>isFailed()</code> and does not
 *   record the cause; it is in the log.</li>
 * </ul>
 */
public class WorkerIndexerPool {

  /**
   * Suffix of the Gauge, registered while the pool is running, whose name is the pipeline name followed by this suffix.
   * Its value is the lowest remaining capacity of any WorkerIndexer pair's indexer queue: 0 means at least one worker is
   * blocked waiting for its indexer.
   */
  public static final String INDEXER_QUEUE_REMAINING_CAPACITY_SUFFIX = ".hybrid.indexerQueue.remainingCapacity";

  public static final int DEFAULT_POOL_SIZE = 1;

  // worker settings that only WorkerPool's watcher thread acts on; a WorkerIndexerPool has no watcher
  static final List<String> IGNORED_WORKER_SETTINGS =
      List.of("worker.enableHeartbeat", "worker.maxProcessingSecs", "worker.exitOnTimeout");

  private static final Logger log = LoggerFactory.getLogger(WorkerIndexerPool.class);

  private final List<WorkerIndexer> workerIndexers = new ArrayList<>();
  // the indexer queue of each pair, read by the remaining-capacity gauge and the status log line
  private final List<BlockingQueue<Document>> indexerQueues = new ArrayList<>();

  private final Config config;
  private final String pipelineName;
  private Integer numWorkers = null;
  private final int indexerQueueCapacity;
  private boolean started = false;
  // whether stop() has run, which a second call does not repeat
  private boolean stopped = false;
  private final int logSeconds;
  private Timer logTimer;
  private final boolean bypassSearchEngine;
  private final Set<String> idSet;

  public WorkerIndexerPool(Config config, String pipelineName, boolean bypassSearchEngine,
      Set<String> idSet) {
    this.config = config;
    this.pipelineName = pipelineName;
    this.bypassSearchEngine = bypassSearchEngine;
    try {
      this.numWorkers = Pipeline.getIntProperty(config, pipelineName, "threads");
    } catch (PipelineException e) {
      log.error("Error reading pipeline config", e);
    }
    if (this.numWorkers == null) {
      this.numWorkers = ConfigUtils.getIntOrDefault(config, "worker.threads", DEFAULT_POOL_SIZE);
    }
    // read here so that an invalid value fails before any pair is started
    this.indexerQueueCapacity = WorkerIndexer.getIndexerQueueCapacity(config);
    this.logSeconds = ConfigUtils.getOrDefault(config, "log.intervalSecs", LogUtils.DEFAULT_LOG_SECONDS);
    this.idSet = idSet;
    warnAboutIgnoredWorkerSettings();
  }

  // The heartbeat and stuck-worker settings are read from the same worker block a WorkerIndexer uses, but do nothing
  // here, so say so once rather than leave a liveness probe or a timeout that silently never fires.
  private void warnAboutIgnoredWorkerSettings() {
    List<String> present = IGNORED_WORKER_SETTINGS.stream().filter(config::hasPath).toList();
    if (!present.isEmpty()) {
      log.warn("{} {} set but {} no effect in a WorkerIndexer: this mode writes no heartbeat log and does not detect "
          + "or interrupt a stuck worker.", String.join(", ", present), present.size() == 1 ? "is" : "are",
          present.size() == 1 ? "has" : "have");
    }
  }

  public void start() throws Exception {
    if (started) {
      throw new IllegalStateException("WorkerIndexerPool can be started at most once");
    }
    started = true;
    log.info("Starting {} WorkerIndexer thread pairs for pipeline {}, each with an indexer queue of up to {} documents",
        numWorkers, pipelineName, indexerQueueCapacity);

    for (int i = 0; i < numWorkers; i++) {
      try {
        WorkerIndexer workerIndexer = new WorkerIndexer();
        workerIndexer.start(config, pipelineName, bypassSearchEngine, idSet);
        workerIndexers.add(workerIndexer);
      } catch (Exception e) {
        log.error("Exception caught when starting WorkerIndexer thread {}; aborting", i+1);
        try {
          stop();
        } catch (Exception e2) {
          log.error("Exception caught when attempting to stop WorkerIndexer threads because of a startup problem", e2);
        }
        throw e;
      }
    }

    registerIndexerQueueGauge();

    // Timer to log a status message every minute
    // the Timer should use a daemon thread so it doesn't prevent the jvm from exiting
    logTimer = new Timer("WorkerIndexerPoolTimer", true);
    logTimer.schedule(new TimerTask() {
      @Override
      public void run() {
        log.info(statusMessage(true));
      }
    }, logSeconds * 1000, logSeconds * 1000);

  }

  /**
   * Stops the pool as {@link #stop(long)} does, waiting up to {@link Runner#DEFAULT_WORKER_INDEXER_JOIN_TIMEOUT}
   * milliseconds for the Indexers and then for the Workers.
   */
  public void stop() throws Exception {
    stop(Runner.DEFAULT_WORKER_INDEXER_JOIN_TIMEOUT);
  }

  /**
   * Stops every WorkerIndexer pair: all the Indexers first, then all the Workers, waiting up to the given time for each
   * of the two groups. The wait is shared by the pairs, so the call returns within about twice that time however many
   * pairs there are. See {@link WorkerIndexer#stop(long)} for what happens to documents that were still queued.
   *
   * <p>An interrupt does not shorten either wait, so that the Workers still get to commit; the calling thread's
   * interrupt flag is set again before this returns.
   *
   * <p>Safe to call more than once. Only the first call stops and waits: a later one returns at once, even if threads
   * were still running when the first gave up on them, so that a process which stops its pool and then exits does not
   * wait a second time in its shutdown hook. A call made while another is in progress waits for that one to finish.
   *
   * @param timeoutMs How long to wait for the Indexers, and then for the Workers, to stop, in milliseconds.
   */
  public synchronized void stop(long timeoutMs) throws Exception {
    if (stopped) {
      return;
    }
    stopped = true;
    log.debug("Stopping {} worker threads", workerIndexers.size());
    if (logTimer != null) {
      logTimer.cancel();
    }
    // the gauge holds the pairs' queues; remove it so it does not report on (or keep) queues that are no longer in use
    SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG).remove(indexerQueueGaugeName());
    // make sure the indexers are stopped before the workers, so that each
    // worker has a chance to commit the offsets of the batches its indexer
    // completed right before it stopped
    for (WorkerIndexer workerIndexer : workerIndexers) {
      workerIndexer.terminateIndexer();
    }
    // an interrupt is remembered rather than left set: a set flag would end every later join at once
    boolean interrupted = false;
    long indexerDeadline = WorkerIndexer.deadlineNanosFromNow(timeoutMs);
    for (WorkerIndexer workerIndexer : workerIndexers) {
      interrupted |= workerIndexer.joinIndexer(indexerDeadline);
    }
    for (WorkerIndexer workerIndexer : workerIndexers) {
      workerIndexer.terminateWorker();
    }
    // free every Worker blocked on a full queue at once, so they all stop in parallel rather than each staying blocked,
    // and using up the shared deadline, until the pairs before it have been joined
    for (WorkerIndexer workerIndexer : workerIndexers) {
      workerIndexer.clearQueue();
    }
    long workerDeadline = WorkerIndexer.deadlineNanosFromNow(timeoutMs);
    for (WorkerIndexer workerIndexer : workerIndexers) {
      interrupted |= workerIndexer.joinWorker(workerDeadline);
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    if (workerIndexers.isEmpty()) {
      return;
    }
    // a final summary, after the last commits; the queues are no longer in use, so their capacity is left out
    log.info("WorkerIndexerPool for pipeline {} stopped. {}", pipelineName, statusMessage(false));
    // tell one of the threads to log its metrics;
    // the output should be the same for any thread;
    // all threads get their metrics via a shared registry using the same naming scheme,
    // so the metrics are collected across all the threads
    workerIndexers.get(0).getWorker().logMetrics();
  }

  private String indexerQueueGaugeName() {
    return pipelineName + INDEXER_QUEUE_REMAINING_CAPACITY_SUFFIX;
  }

  private void registerIndexerQueueGauge() {
    for (WorkerIndexer workerIndexer : workerIndexers) {
      indexerQueues.add(workerIndexer.getIndexerQueue());
    }
    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    // registering a name twice throws; replace a gauge left behind by a pool for this pipeline that was not stopped
    metrics.remove(indexerQueueGaugeName());
    metrics.register(indexerQueueGaugeName(), (Gauge<Integer>) () -> minRemainingCapacity(indexerQueues));
  }

  /**
   * The status line logged every log.intervalSecs and, without the queues' remaining capacity, when the pool stops:
   * documents processed and pipeline latency, the workers' Kafka poll and commit metrics, and how often the indexer
   * queue was full. All of it covers every WorkerIndexer pair for the pipeline in this JVM.
   */
  String statusMessage(boolean includeRemainingCapacity) {
    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    com.codahale.metrics.Timer timer = metrics.timer(pipelineName + Worker.METRICS_SUFFIX);
    StringBuilder message = new StringBuilder(String.format(
        "%d docs processed. One minute rate: %.2f docs/sec. Mean pipeline latency: %.2f ms/doc.",
        timer.getCount(), timer.getOneMinuteRate(), timer.getSnapshot().getMean() / 1000000));
    String kafka = KafkaConsumerMetrics.workerSummary(pipelineName);
    if (!kafka.isEmpty()) {
      message.append(' ').append(kafka);
    }
    Meter queueFull = metrics.getMeters().get(pipelineName + HybridWorkerMessenger.INDEXER_QUEUE_FULL_SUFFIX);
    if (queueFull != null) {
      message.append(String.format(" Indexer queue: %d docs waited for space", queueFull.getCount()));
      if (includeRemainingCapacity) {
        message.append(String.format(", lowest remaining capacity %d", minRemainingCapacity(indexerQueues)));
      }
      message.append('.');
    }
    return message.toString();
  }

  /**
   * @return The lowest remaining capacity among the given queues (null entries are ignored), or 0 if there are none.
   */
  static int minRemainingCapacity(Collection<? extends BlockingQueue<?>> queues) {
    return queues.stream().filter(Objects::nonNull).mapToInt(BlockingQueue::remainingCapacity).min().orElse(0);
  }

  public int getNumWorkers() {
    return numWorkers;
  }

  /**
   * @return The capacity of each pair's indexer queue, from {@code worker.indexerQueueCapacity}.
   */
  public int getIndexerQueueCapacity() {
    return indexerQueueCapacity;
  }

  /**
   * @return Whether every WorkerIndexer pair started by this pool still has both of its threads running.
   */
  public boolean isAlive() {
    if (workerIndexers.isEmpty()) {
      return false;
    }
    for (WorkerIndexer workerIndexer : workerIndexers) {
      if (!workerIndexer.isAlive()) {
        return false;
      }
    }
    return true;
  }

}
