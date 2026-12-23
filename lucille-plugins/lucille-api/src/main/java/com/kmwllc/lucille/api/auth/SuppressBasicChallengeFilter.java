package com.kmwllc.lucille.api.auth;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;

/**
 * Removes the {@code WWW-Authenticate} challenge from 401 responses to script-initiated requests.
 * <p>
 * When a 401 carries a {@code Basic} challenge, browsers show their own login dialog, even for
 * {@code fetch} calls. The Admin UI has its own login page, so it marks its requests with
 * {@code X-Requested-With: XMLHttpRequest} and this filter omits the challenge for them. Requests
 * without the marker, such as {@code curl}, still receive the standard challenge.
 */
public class SuppressBasicChallengeFilter implements ContainerResponseFilter {

  /**
   * Request header the Admin UI sets to indicate that it handles authentication itself.
   */
  public static final String MARKER_HEADER = "X-Requested-With";

  /**
   * Value of {@link #MARKER_HEADER} that triggers suppression of the challenge.
   */
  public static final String MARKER_VALUE = "XMLHttpRequest";

  @Override
  public void filter(ContainerRequestContext request, ContainerResponseContext response) {
    if (response.getStatus() != Response.Status.UNAUTHORIZED.getStatusCode()) {
      return;
    }
    if (MARKER_VALUE.equalsIgnoreCase(request.getHeaderString(MARKER_HEADER))) {
      response.getHeaders().remove(HttpHeaders.WWW_AUTHENTICATE);
    }
  }
}
