package com.kmwllc.lucille.core;

import com.typesafe.config.Config;
import java.time.Instant;

/**
 * A Config held by the {@link RunnerManager}, with the metadata that identifies it. Immutable.
 */
public class StoredConfig {

  private final String configId;
  private final String name;
  private final Instant createdAt;
  private final Config config;

  StoredConfig(String configId, String name, Instant createdAt, Config config) {
    this.configId = configId;
    this.name = name;
    this.createdAt = createdAt;
    this.config = config;
  }

  public String getConfigId() {
    return configId;
  }

  /**
   * @return The config's human-readable name, unique (ignoring case) among the configs currently stored.
   */
  public String getName() {
    return name;
  }

  /**
   * @return When the config was added to the RunnerManager.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public Config getConfig() {
    return config;
  }
}
