package com.kmwllc.lucille.core;

/**
 * Protects against poison pills: documents that crash a Worker while it processes them. Counts each document's
 * deliveries until a Worker finishes it, so that a document that keeps crashing Workers is sent to the dead letter
 * queue instead of being delivered forever. A document for which a stage throws an exception is finished (the Worker
 * records the failure), so that failure never adds to the count. Used by Kafka messengers when worker.maxRetries is
 * set.
 *
 * <p> The implementation is chosen with worker.retryCounter.class and defaults to {@link ZKRetryCounter}.
 * Implementations must have a public constructor that takes the full Lucille Config.
 */
public interface RetryCounter extends AutoCloseable {

  /**
   * Records a delivery of the given document. The Worker calls this for each delivery, before processing, and calls
   * {@link #remove} once it has finished the document, whether it was processed successfully or a stage threw an
   * exception for it. A count above 1 therefore means an earlier delivery ended with the Worker stopping mid-document,
   * usually because the document crashed it.
   *
   * <p> worker.maxRetries is how many times a document that crashed a Worker is processed again, so an implementation
   * returns true once the count exceeds worker.maxRetries + 1. With 0, the first call returns false, and a second call
   * before {@link #remove} returns true.
   *
   * @param document The document about to be processed.
   * @return true if the document has used up its retries and should not be processed again.
   */
  boolean add(Document document);

  /**
   * Removes the retry count for the given document once it has been handled.
   *
   * @param document The document whose count should be removed.
   */
  void remove(Document document);

  /**
   * Releases any resources held by this counter, such as a ZooKeeper client. Called once by the Worker that owns the
   * counter when that Worker stops. Does nothing by default.
   *
   * <p> Declares no checked exception: it runs during shutdown, where a caller can only log a failure. An
   * implementation logs a failure to release a resource itself, or lets an unchecked exception propagate.
   */
  @Override
  default void close() {
  }
}
