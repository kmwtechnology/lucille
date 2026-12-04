package com.kmwllc.lucille.connector;

import com.kmwllc.lucille.connector.storageclient.ThreadBoundFileStateTracker;
import java.io.IOException;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts what one path's traversal marks as encountered, so FileConnector can fail a traversal that saw nothing instead of
 * treating every file under the path as deleted. Thread-safe, since threadsPerPath above 1 marks from several threads.
 */
class CountingFileStateTracker implements ThreadBoundFileStateTracker {

  private final ThreadBoundFileStateTracker delegate;
  private final AtomicLong encountered = new AtomicLong();

  CountingFileStateTracker(ThreadBoundFileStateTracker delegate) {
    this.delegate = delegate;
  }

  long getEncounteredCount() {
    return encountered.get();
  }

  @Override
  public void markFileEncountered(String fullPathStr) {
    delegate.markFileEncountered(fullPathStr);
    encountered.incrementAndGet();
  }

  @Override
  public void markAllEntriesEncountered(String prefix) {
    delegate.markAllEntriesEncountered(prefix);
    encountered.incrementAndGet();
  }

  @Override
  public Instant getLastPublished(String fullPathStr) {
    return delegate.getLastPublished(fullPathStr);
  }

  @Override
  public void successfullyPublishedFile(String fullPathStr) {
    delegate.successfullyPublishedFile(fullPathStr);
  }

  @Override
  public void openForThread() throws IOException {
    delegate.openForThread();
  }

  @Override
  public void closeForThread() {
    delegate.closeForThread();
  }
}
