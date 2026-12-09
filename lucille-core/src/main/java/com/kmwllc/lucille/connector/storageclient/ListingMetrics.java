package com.kmwllc.lucille.connector.storageclient;

import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.codahale.metrics.Timer;
import com.kmwllc.lucille.util.LogUtils;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Records <code>storageClient.&lt;label&gt;.listTime</code>, a timer with one sample per page request, and
 * <code>storageClient.&lt;label&gt;.pagesPerDirectory</code>, a histogram with one sample per directory listing. The names
 * have no run or connector prefix, so every client with the same label in the JVM adds to the same metrics.
 */
final class ListingMetrics {

  private final String listTimeName;
  private final String pagesPerDirectoryName;

  ListingMetrics(String label) {
    this.listTimeName = "storageClient." + label + ".listTime";
    this.pagesPerDirectoryName = "storageClient." + label + ".pagesPerDirectory";
  }

  /**
   * Returns a directory listing's pages as a stream that stays lazy, timing each page as it's fetched. The page count is
   * recorded when the stream is closed, so it counts only the pages that were consumed.
   */
  <P> Stream<P> directoryPages(Stream<P> source) {
    return pages(source, true);
  }

  /**
   * Like {@link #directoryPages(Stream)}, but records no page count: a flat listing covers the whole path, and one sample
   * of thousands of pages would skew <code>pagesPerDirectory</code>.
   */
  <P> Stream<P> flatPages(Stream<P> source) {
    return pages(source, false);
  }

  private <P> Stream<P> pages(Stream<P> source, boolean countPages) {
    // looked up per listing, not held, so a registry cleared between runs still gets the samples
    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    TimedPages<P> timed = new TimedPages<>(source.iterator(), metrics.timer(listTimeName));

    Stream<P> stream = StreamSupport.stream(Spliterators.spliteratorUnknownSize(timed, Spliterator.ORDERED), false)
        .onClose(source::close);
    return countPages ? stream.onClose(() -> metrics.histogram(pagesPerDirectoryName).update(timed.pages)) : stream;
  }

  private static final class TimedPages<P> implements Iterator<P> {

    private final Iterator<P> source;
    private final Timer listTime;
    private P next;
    private boolean exhausted;
    private int pages;

    TimedPages(Iterator<P> source, Timer listTime) {
      this.source = source;
      this.listTime = listTime;
    }

    @Override
    public boolean hasNext() {
      if (next == null && !exhausted) {
        fetch();
      }
      return next != null;
    }

    @Override
    public P next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      P page = next;
      next = null;
      return page;
    }

    // the SDK paginators send the request from hasNext(), so it's timed together with next(). The final hasNext() sends
    // nothing, since the last page had no continuation token, and isn't recorded.
    private void fetch() {
      Timer.Context context = listTime.time();
      if (source.hasNext()) {
        next = source.next();
        pages++;
        context.stop();
      } else {
        exhausted = true;
      }
    }
  }
}
