package com.kmwllc.lucille.api;

import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.PreMatching;
import jakarta.ws.rs.core.Response;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import org.glassfish.jersey.server.ContainerRequest;

/**
 * Rejects request bodies over a size limit with a 413, so a few large posts cannot exhaust the heap.
 * <p>
 * A declared {@code Content-Length} over the limit is rejected before the body is read. The body stream is also counted,
 * which covers requests that don't declare their length, such as chunked ones.
 */
@PreMatching
public class RequestSizeLimitFilter implements ContainerRequestFilter {

  private final long maxBytes;

  /**
   * @param maxBytes the largest request body to accept, in bytes
   */
  public RequestSizeLimitFilter(long maxBytes) {
    this.maxBytes = maxBytes;
  }

  @Override
  public void filter(ContainerRequestContext request) {
    // ContainerRequestContext.getLength() returns an int, and throws (a 500) for lengths of 2 GiB or more
    if (((ContainerRequest) request).getLengthLong() > maxBytes) {
      throw tooLarge();
    }
    request.setEntityStream(new LimitedInputStream(request.getEntityStream()));
  }

  private static WebApplicationException tooLarge() {
    return new WebApplicationException("Request body is too large.", Response.Status.REQUEST_ENTITY_TOO_LARGE);
  }

  /** Throws once more than {@code maxBytes} have been read. */
  private class LimitedInputStream extends FilterInputStream {

    private long count;

    private LimitedInputStream(InputStream in) {
      super(in);
    }

    @Override
    public int read() throws IOException {
      int b = super.read();
      if (b != -1) {
        add(1);
      }
      return b;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
      int n = super.read(buffer, offset, length);
      if (n > 0) {
        add(n);
      }
      return n;
    }

    private void add(long n) {
      count += n;
      if (count > maxBytes) {
        throw tooLarge();
      }
    }
  }
}
