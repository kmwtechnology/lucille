package com.kmwllc.lucille.core;

import java.util.List;

/**
 * The outcome of one {@link Indexer#sendToIndex(PendingSend)} call (with retries): exactly one of failures and
 * error is meaningful. error is non-null when the send threw; otherwise failures holds the per-document failures
 * (possibly empty). elapsedNanos is the time the send took, used for the latency metric.
 *
 * <p> Before each attempt the messenger is asked whether this indexer still owns each document's input (see
 * {@link com.kmwllc.lucille.message.IndexerMessenger#ownsInput}). Documents it does not confirm are left out of the send:
 * {@link #notOwned()} holds them, and failures and error are about the other documents only. If every document was left
 * out, the batch is <i>not sent</i> ({@link #notSent()}), and neither failures nor error is meaningful.
 *
 * <p> This is the value a {@link BatchDispatcher} carries from a batch's send to its completion.
 */
final class SendOutcome {

  private final List<IndexerFailure> failures;
  private final Throwable error;
  private final long elapsedNanos;
  private final boolean notSent;
  private final List<Document> notOwned;

  SendOutcome(List<IndexerFailure> failures, Throwable error, long elapsedNanos) {
    this(failures, error, elapsedNanos, List.of());
  }

  /**
   * @param notOwned the documents of the batch that were left out because their input may no longer be owned: some of
   *     the batch, not all of it (see {@link #inputNotOwned})
   */
  SendOutcome(List<IndexerFailure> failures, Throwable error, long elapsedNanos, List<Document> notOwned) {
    this(failures, error, elapsedNanos, false, notOwned);
  }

  private SendOutcome(List<IndexerFailure> failures, Throwable error, long elapsedNanos, boolean notSent,
      List<Document> notOwned) {
    this.failures = failures;
    this.error = error;
    this.elapsedNanos = elapsedNanos;
    this.notSent = notSent;
    this.notOwned = notOwned;
  }

  /** An outcome for a batch none of whose documents has a result, because the input of all of them may no longer be owned. */
  static SendOutcome inputNotOwned(long elapsedNanos) {
    return new SendOutcome(null, null, elapsedNanos, true, List.of());
  }

  List<IndexerFailure> failures() {
    return failures;
  }

  Throwable error() {
    return error;
  }

  long elapsedNanos() {
    return elapsedNanos;
  }

  boolean notSent() {
    return notSent;
  }

  /**
   * The documents left out of a batch that was otherwise sent, in batch order. Empty when {@link #notSent()} is true,
   * since the whole batch was left out then.
   */
  List<Document> notOwned() {
    return notOwned;
  }
}
