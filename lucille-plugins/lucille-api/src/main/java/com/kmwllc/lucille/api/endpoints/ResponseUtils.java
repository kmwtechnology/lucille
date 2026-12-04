package com.kmwllc.lucille.api.endpoints;

import io.dropwizard.jersey.errors.ErrorMessage;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

/**
 * Utility class for building standard error responses for Lucille API endpoints.
 * <p>
 * Provides helper methods to create consistent JSON error responses for API clients.
 */
public class ResponseUtils {

  /**
   * Private constructor to prevent instantiation.
   */
  private ResponseUtils() {}

  /**
   * Builds the API's error response: Dropwizard's {@link ErrorMessage}, {@code {"code": 404, "message": "..."}}. This is the
   * same shape Dropwizard's own exception mappers produce (unknown path, malformed JSON), so clients parse one format.
   *
   * @param status the HTTP response status
   * @param message the error message to include in the response
   * @return a Response object with the error details and status
   */
  public static Response buildErrorResponse(Response.Status status, String message) {
    return Response.status(status).entity(new ErrorMessage(status.getStatusCode(), message))
        .type(MediaType.APPLICATION_JSON).build();
  }
}
