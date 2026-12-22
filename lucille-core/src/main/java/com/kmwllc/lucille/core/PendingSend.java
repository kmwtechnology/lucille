package com.kmwllc.lucille.core;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * One call an {@link Indexer} is about to make to {@link Indexer#sendToIndex(PendingSend)}: the documents to send now,
 * and where this call falls among the attempts made for their batch.
 *
 * <p> The Indexer creates a new PendingSend for every attempt. On the first attempt it holds the whole batch; on a retry
 * it holds only the documents that are still pending, which are the ones the previous attempt reported with a retryable
 * failure or as {@link IndexerFailure#notSent(Document) not sent}. Documents are the same instances on every attempt.
 * No attempt holds a document whose input the Indexer may no longer own (see
 * {@link com.kmwllc.lucille.message.IndexerMessenger#ownsInput}), so even the first can hold less than the whole batch.
 *
 * <p> Instances are immutable. Only the Indexer creates them, other than through {@link #of(List)} and
 * {@link #withDocuments(List)}, so that members can be added without changing any Indexer implementation.
 */
public final class PendingSend {

  private final List<Document> documents;
  private final int attempt;
  private final boolean isFinal;

  PendingSend(List<Document> documents, int attempt, boolean isFinal) {
    this.documents = List.copyOf(documents);
    this.attempt = attempt;
    this.isFinal = isFinal;
  }

  /**
   * A send that is made once, with no retry: {@link #attempt()} is 1 and {@link #isFinal()} is true. For tests and
   * other direct calls to sendToIndex.
   *
   * <p> Not for passing on part of a send that an Indexer was given: that would lose its attempt number and whether a
   * retry can follow. Use {@link #withDocuments(List)} for that.
   *
   * @param documents The documents to send.
   * @return A PendingSend holding the given documents.
   */
  public static PendingSend of(List<Document> documents) {
    return new PendingSend(documents, 1, true);
  }

  /**
   * A copy of this send holding only some of its documents, with the same {@link #attempt()} and {@link #isFinal()}.
   *
   * <p> This is for an Indexer that delegates to another sendToIndex but must not pass on every document. For example,
   * some documents may have to reach the Indexer so that they are accounted for (their events sent, their Kafka offsets
   * committed) but must never be written to the destination. The Indexer leaves those out and passes on the rest.
   * Lucille's own indexers don't delegate to one another, so none of them calls this.
   *
   * <p> The copy keeps {@link #attempt()} and {@link #isFinal()} because the other sendToIndex may rely on them. To keep
   * a batch in order, it may hold documents back behind a failure that will be retried, which it does only when
   * {@link #isFinal()} is false. Given {@link #of(List)} instead, it would take every attempt for the last one and hold
   * nothing back, so a retry could write a document after a later delete-by-query that should have removed it.
   *
   * <p> A document left out of the copy counts as applied, unless the caller reports a failure for it. But if the other
   * sendToIndex throws and the caller lets the exception through, every document of this send stays pending, including
   * those left out. If the copy is empty there is nothing to send, so don't pass it on.
   *
   * @param subset Documents from {@link #documents()}: the same instances, in any order, each at most once.
   * @return A PendingSend holding those documents, in their order in {@link #documents()}.
   * @throws IllegalArgumentException if subset holds an instance that is not in {@link #documents()}, or holds one more
   *     than once.
   */
  public PendingSend withDocuments(List<Document> subset) {
    // by identity, as the Indexer matches failures to documents: Document.equals compares content
    Set<Document> available = Collections.newSetFromMap(new IdentityHashMap<>());
    available.addAll(documents);
    Set<Document> chosen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Document doc : subset) {
      if (!available.contains(doc)) {
        throw new IllegalArgumentException("Document " + doc.getId() + " is not an instance from this send.");
      }
      if (!chosen.add(doc)) {
        throw new IllegalArgumentException("Document " + doc.getId() + " is in the subset more than once.");
      }
    }
    return new PendingSend(documents.stream().filter(chosen::contains).toList(), attempt, isFinal);
  }

  /**
   * The documents to send now, in the order they were added to their batch: the whole batch on the first attempt, then
   * only those still pending, and never one whose input may no longer be owned.
   *
   * @return An unmodifiable list of the documents to send.
   */
  public List<Document> documents() {
    return documents;
  }

  /**
   * This attempt's number, starting at 1.
   *
   * @return The number of this attempt.
   */
  public int attempt() {
    return attempt;
  }

  /**
   * Whether no retry can follow this attempt, whatever its outcome. Always true when retries are not configured.
   *
   * @return true if this is the last attempt that will be made for these documents.
   */
  public boolean isFinal() {
    return isFinal;
  }
}
