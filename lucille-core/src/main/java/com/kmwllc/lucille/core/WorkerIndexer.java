package com.kmwllc.lucille.core;

import com.kmwllc.lucille.indexer.IndexerFactory;
import com.kmwllc.lucille.message.HybridIndexerMessenger;
import com.kmwllc.lucille.message.HybridWorkerMessenger;
import com.kmwllc.lucille.util.ThreadNameUtils;
import com.typesafe.config.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;


/**
 * Provides a way to launch a Worker-Indexer pair, where:
 *  1) the Worker reads documents from a source kafka topic
 *  2) the Worker publishes documents to an in-memory queue
 *  3) the Indexer retrieves documents from an in-memory queue
 *  4) the Indexer reports each completed batch to the Worker's messenger
 *  5) the Worker commits the offsets of completed batches, never past an unfinished record
 *  6) callbacks are disabled
 *
 *  TODO: document why pairing of one worker with one indexer is necessary for hybrid mode
 */
public class WorkerIndexer {

  private static final Logger log = LoggerFactory.getLogger(WorkerIndexer.class);

  /**
   * Default for {@code worker.indexerQueueCapacity}: the most documents each pair's in-memory queue holds between its
   * Worker and its Indexer.
   */
  public static final int DEFAULT_INDEXER_QUEUE_CAPACITY = 10000;

  // how long stop() waits for the worker between clearing the queue
  private static final long WORKER_JOIN_INTERVAL_MS = 100;

  private Indexer indexer;
  private Thread indexerThread;
  private WorkerThread workerThread;
  private BlockingQueue<Document> pipelineDest;

  public WorkerIndexer() {
  }

  // For tests: a pair around threads the test supplies, so that stopping can be exercised without Kafka.
  WorkerIndexer(Indexer indexer, Thread indexerThread, WorkerThread workerThread, BlockingQueue<Document> pipelineDest) {
    this.indexer = indexer;
    this.indexerThread = indexerThread;
    this.workerThread = workerThread;
    this.pipelineDest = pipelineDest;
  }

  /**
   * Starts paired Worker and Indexer threads for the pipeline named by the first argument (or by
   * <code>worker.pipeline</code>). The process runs until it is told to stop (SIGINT or SIGTERM); if a thread stops on
   * its own, the rest are stopped and the process exits 1. The body of this entry point is
   * {@link Launch#workerIndexer}.
   */
  public static void main(String[] args) throws Exception {
    Launch.workerIndexer(args);
  }

  /**
   * @return Whether both the worker thread and the indexer thread are still running.
   */
  public boolean isAlive() {
    return workerThread != null && workerThread.isAlive() && indexerThread != null && indexerThread.isAlive();
  }


  /**
   * Reads {@code worker.indexerQueueCapacity}: the most documents the in-memory queue between a pair's Worker and its
   * Indexer holds, defaulting to {@value #DEFAULT_INDEXER_QUEUE_CAPACITY}. A Worker that finds the queue full waits for
   * its Indexer. Every pair has its own queue, so a WorkerIndexer process can hold up to {@code worker.threads} times
   * this many documents. Documents in a queue come from Kafka records whose offsets are not yet committed, so a smaller
   * queue also means fewer records are redelivered after a crash or a rebalance.
   *
   * @param config The config to read.
   * @return The capacity of each pair's indexer queue.
   * @throws IllegalArgumentException If the setting is less than 1.
   */
  static int getIndexerQueueCapacity(Config config) {
    int capacity = ConfigUtils.getIntOrDefault(config, "worker.indexerQueueCapacity", DEFAULT_INDEXER_QUEUE_CAPACITY);
    if (capacity < 1) {
      throw new IllegalArgumentException("worker.indexerQueueCapacity must be at least 1, but is " + capacity + ".");
    }
    return capacity;
  }

  public void start(Config config, String pipelineName, boolean bypassSearchEngine, Set<String> idSet) throws Exception {

    LinkedBlockingQueue<Document> pipelineDest = new LinkedBlockingQueue<>(getIndexerQueueCapacity(config));

    start(config, pipelineName, pipelineDest, bypassSearchEngine, idSet);
  }

  // takes the queue the Worker and Indexer share, so tests can supply a queue they inspect
  void start(Config config, String pipelineName, BlockingQueue<Document> pipelineDest,
      boolean bypassSearchEngine,
      Set<String> idSet) throws Exception {

    log.info("Starting WorkerIndexer for pipeline: {}", pipelineName);
    this.pipelineDest = pipelineDest;

    HybridWorkerMessenger workerMessageManager = null;
    HybridIndexerMessenger indexerMessageManager = null;
    try {
      workerMessageManager = new HybridWorkerMessenger(config, pipelineName, pipelineDest);
      indexerMessageManager =
          new HybridIndexerMessenger(config, pipelineDest, workerMessageManager, idSet, pipelineName);

      indexer = IndexerFactory.fromConfig(config, indexerMessageManager, bypassSearchEngine, pipelineName, null);

      if (!indexer.validateConnection()) {
        throw new IndexerException("Indexer could not connect");
      }

      // The Worker is built before the Indexer thread is started: building it creates the pipeline and the retry
      // counter, which can fail, and a failure here must not leave an Indexer thread running with nothing to stop it.
      // Since Kafka is in use, we do not provide (or even have for that matter) a runId to directly provide to Worker.
      Worker worker = new Worker(config, workerMessageManager, null, pipelineName, pipelineName);

      indexerThread = new Thread(indexer);
      indexerThread.start();
      workerThread = Worker.startThread(worker, ThreadNameUtils.createName("WorkerIndexer"));
    } catch (Exception e) {
      closeAfterFailedStart(workerMessageManager, indexerMessageManager);
      throw e;
    }
  }

  // Releases what start() created before it failed. The caller never gets a started pair, so nothing else would: an
  // Indexer thread left running keeps the JVM alive, and the messengers hold Kafka clients.
  private void closeAfterFailedStart(HybridWorkerMessenger workerMessenger, HybridIndexerMessenger indexerMessenger) {
    try {
      if (indexerThread != null) {
        // the thread closes the Indexer and its messenger as it ends
        indexer.terminate();
      } else {
        if (indexerMessenger != null) {
          indexerMessenger.close();
        }
        if (indexer != null) {
          indexer.closeConnection();
        }
      }
    } catch (Exception e) {
      log.error("Error closing the Indexer after the WorkerIndexer failed to start", e);
    }
    // a Worker closes its messenger as its thread ends; without a Worker thread that is left to do here
    if (workerThread == null && workerMessenger != null) {
      try {
        workerMessenger.close();
      } catch (Exception e) {
        log.error("Error closing the Worker's messenger after the WorkerIndexer failed to start", e);
      }
    }
  }

  /**
   * Stops the pair as {@link #stop(long)} does, waiting up to {@link Runner#DEFAULT_WORKER_INDEXER_JOIN_TIMEOUT}
   * milliseconds for each of the two threads.
   */
  public void stop() throws Exception {
    stop(Runner.DEFAULT_WORKER_INDEXER_JOIN_TIMEOUT);
  }

  /**
   * Stops the Indexer, then the Worker, waiting up to the given time for each, so the call returns within about twice
   * that time. A thread that has not stopped by then is left running and a warning is logged.
   *
   * <p>Documents still waiting in the in-memory queue when the Worker is stopped are discarded, which frees a Worker
   * that is blocked because the queue is full. They are not lost: the offsets of the records they came from are not
   * committed, so those records are redelivered. The same holds for a batch the Indexer was still sending when its
   * wait ran out.
   *
   * <p>An interrupt does not shorten either wait, so that the Worker still gets to commit; the calling thread's
   * interrupt flag is set again before this returns.
   *
   * <p>Safe to call more than once.
   *
   * @param timeoutMs How long to wait for each thread to stop, in milliseconds.
   */
  public void stop(long timeoutMs) throws Exception {
    // it is important to terminate the indexer and wait for its thread to stop
    // before we terminate the worker. This allows the worker to process
    // the batches the indexer completes upon termination, and commit their offsets
    terminateIndexer();
    boolean interrupted = joinIndexer(deadlineNanosFromNow(timeoutMs));
    terminateWorker();
    interrupted |= joinWorker(deadlineNanosFromNow(timeoutMs));
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  // The parts of stop(), which WorkerIndexerPool runs for all of its pairs at once: every Indexer is told to stop before
  // any is waited for, and the same for the Workers, so the pairs share a deadline instead of each using its own.

  /**
   * Returns the moment {@code timeoutMs} milliseconds from now, as a {@link System#nanoTime()} value, for bounding one
   * or more waits by a single time budget.
   *
   * <p>Call it when the wait begins, since the time is measured from the call. Pass the result to every wait that
   * should share the budget. The value is a point in time, not a duration, and is meaningful only compared with
   * {@code System.nanoTime()}: {@code deadlineNanos - System.nanoTime()} is the time left, which is used up when it is
   * zero or less. It is not a wall-clock time, so do not compare it with {@link System#currentTimeMillis()}.
   *
   * @param timeoutMs How long from now the deadline is, in milliseconds.
   * @return The deadline, as a {@code System.nanoTime()} value.
   */
  static long deadlineNanosFromNow(long timeoutMs) {
    return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
  }

  void terminateIndexer() {
    if (indexer != null) {
      indexer.terminate();
      log.info("Indexer shutting down");
    }
  }

  // Waits for the Indexer thread until the deadline (a System.nanoTime value). If it is still running then, such as
  // during a slow final request, the stop goes on without it: the batch it is sending is not committed.
  //
  // Returns whether the calling thread was interrupted while waiting. The interrupt does not end the wait and the
  // thread's interrupt flag is left clear, because a set flag would make every later join in the stop return at once,
  // abandoning Workers before they commit. The caller sets the flag again once the whole stop is done.
  boolean joinIndexer(long deadlineNanos) {
    if (indexerThread == null) {
      return false;
    }
    boolean interrupted = false;
    while (indexerThread.isAlive()) {
      long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
      if (remainingMs <= 0) {
        break;
      }
      try {
        indexerThread.join(remainingMs);
      } catch (InterruptedException e) {
        log.warn("Interrupted while waiting for Indexer thread {} to stop; still waiting for it.", indexerThread.getName());
        interrupted = true;
      }
    }
    if (indexerThread.isAlive()) {
      log.warn("Indexer thread {} did not stop in time; stopping the worker without waiting for it. The batch it is "
          + "sending will not be committed, so its documents will be redelivered.", indexerThread.getName());
    }
    return interrupted;
  }

  void terminateWorker() {
    if (workerThread != null) {
      workerThread.terminate();
    }
  }

  // Waits for the Worker thread until the deadline (a System.nanoTime value), emptying the queue as it waits. Once the
  // Indexer has stopped nothing else takes from the queue, so a Worker that found it full would otherwise wait forever.
  // A document removed here was never indexed, so its record never finishes and its offset is not committed. A Worker
  // freed this way may queue a few more documents before it sees that it was terminated; the next pass removes them.
  //
  // Returns whether the calling thread was interrupted while waiting, as joinIndexer does and for the same reason.
  boolean joinWorker(long deadlineNanos) {
    if (workerThread == null) {
      return false;
    }
    boolean interrupted = false;
    do {
      clearQueue();
      try {
        workerThread.join(WORKER_JOIN_INTERVAL_MS);
      } catch (InterruptedException e) {
        log.warn("Interrupted while waiting for Worker thread {} to stop; still waiting for it.", workerThread.getName());
        interrupted = true;
      }
    } while (workerThread.isAlive() && deadlineNanos - System.nanoTime() > 0);
    if (workerThread.isAlive()) {
      log.warn("Worker thread {} did not stop in time.", workerThread.getName());
    }
    return interrupted;
  }

  // Discards the documents waiting for the Indexer, which frees a Worker blocked because the queue is full. Call only
  // after terminateIndexer(): a terminated Indexer takes nothing more from the queue, so these would not be indexed.
  void clearQueue() {
    if (pipelineDest != null) {
      pipelineDest.clear();
    }
  }

  public Indexer getIndexer() {
    return indexer;
  }

  public WorkerThread getWorker() {
    return workerThread;
  }

  /**
   * @return The queue the worker puts processed documents on for the indexer, or null if this pair has not been started.
   */
  BlockingQueue<Document> getIndexerQueue() {
    return pipelineDest;
  }


}
