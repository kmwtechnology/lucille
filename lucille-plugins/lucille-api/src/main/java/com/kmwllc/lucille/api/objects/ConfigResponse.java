package com.kmwllc.lucille.api.objects;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.kmwllc.lucille.core.StoredConfig;
import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Instant;
import java.util.Map;

/**
 * The API's representation of a stored config: the Lucille config itself, with its ID, name and creation time.
 */
@Schema(description = "A stored Lucille config, with its ID, name and creation time.")
public class ConfigResponse {

  @Schema(description = "Unique identifier for the config: a UUID, or the filename for a preset config.",
      example = "fca83cb6-c2c2-4cbf-93ef-41c08d5d4b58")
  private final String configId;

  @Schema(description = "Human-readable name, unique (ignoring case) among stored configs.", example = "nightly-crawl")
  private final String name;

  @Schema(description = "When the config was created, or loaded for a preset config, in ISO-8601 format.",
      example = "2026-12-16T18:04:11.123456Z")
  // the API's ObjectMapper writes dates as numbers by default
  @JsonFormat(shape = JsonFormat.Shape.STRING)
  private final Instant createdAt;

  @Schema(description = "The Lucille config.")
  private final Map<String, Object> config;

  private ConfigResponse(StoredConfig stored) {
    this.configId = stored.getConfigId();
    this.name = stored.getName();
    this.createdAt = stored.getCreatedAt();
    this.config = stored.getConfig().root().unwrapped();
  }

  public static ConfigResponse from(StoredConfig stored) {
    return new ConfigResponse(stored);
  }

  public String getConfigId() {
    return configId;
  }

  public String getName() {
    return name;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Map<String, Object> getConfig() {
    return config;
  }
}
