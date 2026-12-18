package com.kmwllc.lucille.core;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * The result of creating a Config in the RunnerManager.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class CreateConfigResult {

  private final String configId;
  private final String name;

  // an ISO-8601 string, whatever the ObjectMapper's default for dates
  @JsonFormat(shape = JsonFormat.Shape.STRING)
  private final Instant createdAt;

  /**
   * The result of creating a Config in the RunnerManager.
   * @param configId The ID of the newly created Config. Not null.
   * @param name The name of the newly created Config, as stored.
   * @param createdAt When the Config was created.
   */
  @JsonCreator
  public CreateConfigResult(
      @JsonProperty("configId") String configId,
      @JsonProperty("name") String name,
      @JsonProperty("createdAt") Instant createdAt
  ) {
    if (configId == null) {
      throw new IllegalArgumentException("Newly created configId cannot be null");
    }

    this.configId = configId;
    this.name = name;
    this.createdAt = createdAt;
  }

  /**
   * @return The configId, which is not null.
   */
  public String getConfigId() {
    return configId;
  }

  public String getName() {
    return name;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }
}
