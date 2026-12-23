package com.kmwllc.lucille.api.objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.kmwllc.lucille.core.ConnectorResult;
import com.kmwllc.lucille.core.RunResult;
import io.swagger.v3.oas.annotations.media.Schema;
import java.util.List;

/**
 * The API's representation of a {@link RunResult}.
 */
@Schema(description = "The outcome of a completed run.")
public class RunResultResponse {

  @Schema(description = "Whether the run succeeded. A run can succeed even though some documents failed.")
  private final boolean status;

  @Schema(description = "Whether any document failed. If status is also true, the run is a partial success.")
  private final boolean failingDocs;

  @Schema(description = "Human-readable run summary.")
  private final String message;

  @Schema(description = "Result of each connector that ran, in the order they ran.")
  private final List<ConnectorResult> connectorResults;

  private RunResultResponse(RunResult result) {
    this.status = result.getStatus();
    this.failingDocs = result.hasFailingDocs();
    // the core message starts with blank lines that only make sense in the log
    this.message = result.getMessage().strip();
    this.connectorResults = result.getConnectorResults();
  }

  /**
   * @param result The RunResult to represent, or null.
   * @return A representation of <code>result</code>, or null if it is null.
   */
  public static RunResultResponse from(RunResult result) {
    return result == null ? null : new RunResultResponse(result);
  }

  public boolean getStatus() {
    return status;
  }

  @JsonProperty("hasFailingDocs")
  public boolean hasFailingDocs() {
    return failingDocs;
  }

  public String getMessage() {
    return message;
  }

  public List<ConnectorResult> getConnectorResults() {
    return connectorResults;
  }
}
