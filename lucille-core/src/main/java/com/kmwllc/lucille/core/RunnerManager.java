package com.kmwllc.lucille.core;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.typesafe.config.Config;

/**
 * Public API for starting lucille runs and viewing their status. Will be used by external
 * resources, namely the Admin API to kick off lucille runs.
 */
public class RunnerManager {

  // value will get reset to this post unit testing.
  private static final int DEFAULT_MAX_HISTORY = 10000;
  private static final int DEFAULT_MAX_CONFIGS = 10000;

  private static final int MAX_CONFIG_NAME_LENGTH = 100;
  private static final Pattern CONFIG_NAME_PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9 ._-]*");

  private static final Logger log = LoggerFactory.getLogger(RunnerManager.class);

  // Singleton instance
  private static final RunnerManager instance = new RunnerManager();

  // may be changed for unit testing. default should be DEFAULT_MAX_HISTORY,
  // which is used elsewhere.
  private int maxHistory = DEFAULT_MAX_HISTORY;
  private int maxConfigs = DEFAULT_MAX_CONFIGS;

  // RunID keyed maps, the first is for active runs, the second is for historical runs.
  // We do this to optionally allow for a limited number of historical runs to be stored.
  // Some invariants regarding these maps and their effects:
  // - RunDetails are only added to the historical details map AFTER the run "isDone".
  //   - Therefore, all RunDetails in the historicalDetailsMap should have isDone == true
  //   - To retrieve RunDetails, check the active map *and then* the historical map - the order matters!
  // - RunDetails in the activeDetailsMap will (very briefly) have isDone == true
  //   - The presence of a runID in the activeDetailsMap alone is *not* enough to completely assert that
  //     a run is actually in progress
  // - RunDetails may (briefly) be present in both maps.
  // - Reads/Writes to either of these maps must be protected by synchronizing with the singleton instance.
  private final Map<String, RunDetails> activeDetailsMap = new HashMap<>();

  private final Map<String, RunDetails> historicalDetailsMap =
      new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry eldest) {
          return size() > maxHistory;
        }
      };

  // An in memory map of configs, keyed by config ID, which can be used to create new Lucille runs
  private final Map<String, StoredConfig> configMap = new ConcurrentHashMap<>();

  // Mapping Config IDs currently in use to the associated Run ID. Only used when
  // we aim to prevent concurrent runs of the same config. Config IDs are only
  // present in this map when they are in use.
  private final Map<String, String> lockedConfigMap = new ConcurrentHashMap<>();

  private RunnerManager() {}

  public static RunnerManager getInstance() {
    return instance;
  }

  /**
   * Check whether a specific run is still in progress.
   *
   * @param runId the ID of the run to check
   * @return true if the run exists and is not completed; false otherwise
   */
  public synchronized boolean isRunning(String runId) {
    RunDetails details = activeDetailsMap.get(runId);
    return details != null && !details.isDone();
  }

  /**
   * Waits for the specified run to complete.
   *
   * @param runId the ID of the run to wait for
   * @throws Exception if the run throws an exception or is interrupted
   */
  public void waitForRunCompletion(String runId) throws Exception {
    RunDetails details = getRunDetails(runId);

    if (details != null) {
      details.getFuture().get();
    } else {
      throw new IllegalArgumentException("No such run with ID: " + runId);
    }
  }

  /**
   * Creates and stores the provided Config in this RunnerManager, under a generated ID.
   *
   * @param name A name for the config, unique (ignoring case) among the stored configs. Leading and trailing whitespace is
   *     removed. It must then be 1 to 100 letters, digits, spaces, '-', '_' or '.', starting with a letter or digit.
   * @param config the configuration to store
   * @return The ID, name and creation time of the stored config.
   * @throws ConfigConflictException If a config with this name already exists, or the manager is at capacity.
   * @throws RunnerManagerException If the name or the config is invalid.
   */
  public synchronized CreateConfigResult createConfig(String name, Config config) throws RunnerManagerException {
    StoredConfig stored = storeConfig(UUID.randomUUID().toString(), validateConfigName(name), config);
    return new CreateConfigResult(stored.getConfigId(), stored.getName(), stored.getCreatedAt());
  }

  /**
   * Adds the provided Config with the provided key as both its ID and its name. The key can contain any characters, but as a
   * name it must be unique (ignoring case). This method does not overwrite existing configs.
   * @param config The configuration to store.
   * @param desiredKey The key under which the configuration should be stored.
   * @throws ConfigConflictException If <code>desiredKey</code> is already in use as an ID or name, or the manager is at capacity.
   * @throws RunnerManagerException If the config is invalid.
   */
  public synchronized void createConfigWithKey(Config config, String desiredKey) throws RunnerManagerException {
    storeConfig(desiredKey, desiredKey, config);
  }

  private static String validateConfigName(String name) throws RunnerManagerException {
    String trimmed = name == null ? "" : name.trim();

    if (trimmed.isEmpty()) {
      throw new RunnerManagerException("A config name is required.");
    }
    if (trimmed.length() > MAX_CONFIG_NAME_LENGTH) {
      throw new RunnerManagerException("Config name cannot be longer than " + MAX_CONFIG_NAME_LENGTH + " characters.");
    }
    if (!CONFIG_NAME_PATTERN.matcher(trimmed).matches()) {
      throw new RunnerManagerException("Config name must start with a letter or digit, and contain only letters, digits, "
          + "spaces, hyphens, underscores and periods.");
    }
    return trimmed;
  }

  // Must be called while holding the instance lock, so that no other config can take the name before this one is stored.
  private StoredConfig storeConfig(String configId, String name, Config config) throws RunnerManagerException {
    if (configMap.containsKey(configId)) {
      throw new ConfigConflictException("Attempted to add config with key " + configId + ", which already exists");
    }

    for (StoredConfig existing : configMap.values()) {
      if (existing.getName().equalsIgnoreCase(name)) {
        throw new ConfigConflictException("Cannot use the config name '" + name + "': a config named '"
            + existing.getName() + "' already exists. Names are not case-sensitive.");
      }
    }

    if (configMap.size() >= maxConfigs) {
      throw new ConfigConflictException("RunnerManager has reached capacity of " + maxConfigs + " configs.");
    }

    // validate once, here, rather than at the start of every run of this config: validation constructs every
    // connector, stage and indexer, and an invalid config should be refused rather than stored
    Map<String, List<Exception>> validationErrors;
    try {
      validationErrors = ConfigValidator.validate(config);
    } catch (Exception e) {
      throw new RunnerManagerException("Config could not be validated: " + e.getMessage(), e);
    }
    if (!validationErrors.isEmpty()) {
      throw new RunnerManagerException(ConfigValidator.format(validationErrors, "Config"));
    }

    StoredConfig stored = new StoredConfig(configId, name, Instant.now(), config);
    configMap.put(configId, stored);
    return stored;
  }

  /**
   * Removes a Config by ID and returns whether it was present and removed successfully.
   * @param configId The ID of the Config to delete.
   * @return Whether a config with the provided ID was present in the map and removed successfully.
   */
  public synchronized boolean deleteConfig(String configId) {
    if (!configMap.containsKey(configId)) {
      return false;
    }

    configMap.remove(configId);
    return true;
  }

  /**
   * Method to start a lucille run with a custom configuration. Config will not be locked.
   *
   * @param runId the unique ID for the lucille run
   * @param configId the ID of the config you want to use for the run.
   * @return RunDetails
   * @throws RunnerManagerException
   */
  public synchronized RunDetails runWithConfig(String runId, String configId) throws RunnerManagerException {
    return runWithConfig(runId, configId, false);
  }

  /**
   * Method to start a lucille run with a custom configuration.
   *
   * @param runId the unique ID for the lucille run
   * @param configId the ID of the config you want to use for the run.
   * @param lockConfig Whether you want to prevent future runs from using this configId until this run is resolved.
   * @return RunDetails
   * @throws ConfigNotFoundException If no config has the given configId.
   * @throws ConfigConflictException If the configId is currently locked (regardless of <code>lockConfig</code>'s value).
   * @throws RunnerManagerException For other invalid arguments.
   */
  public synchronized RunDetails runWithConfig(String runId, String configId, boolean lockConfig)
      throws RunnerManagerException {

    if (runId == null) {
      throw new RunnerManagerException("runId cannot be null");
    }
    
    if (activeDetailsMap.containsKey(runId) || historicalDetailsMap.containsKey(runId)) {
      throw new RunnerManagerException("Run with runId " + runId + " already defined - cannot use this runId again");
    }

    final StoredConfig storedConfig = configMap.get(configId);
    if (storedConfig == null) {
      throw new ConfigNotFoundException("Config with id " + configId + " not found");
    }
    final Config config = storedConfig.getConfig();

    if (lockedConfigMap.containsKey(configId)) {
      throw new ConfigConflictException("configId " + configId + " is locked, in use by run " + lockedConfigMap.get(configId));
    }

    final RunDetails runDetails = new RunDetails(runId, configId, storedConfig.getName());
    activeDetailsMap.put(runId, runDetails);

    if (lockConfig) {
      lockedConfigMap.put(configId, runId);
    }

    runDetails.setFuture(CompletableFuture.runAsync(() -> {
      try {
        log.info("Starting lucille run with ID '{}' via the Runner Manager using config '{}' (configId {}).",
            runId, storedConfig.getName(), configId);

        // For now, we will always use local mode without Kafka
        runDetails.setRunType(Runner.getRunType(false, false));

        // the config was validated when it was created
        runDetails.setRunResult(Runner.runAndLogResult(config, runDetails.getRunType(), runId, false, false));
      } catch (Throwable e) {
        // Throwable, not Exception: an Error (e.g. NoClassDefFoundError from a plugin) should also be recorded
        log.error("Failed to run lucille with ID '{}' via the Runner Manager.", runId, e);
        runDetails.setThrowable(e);
      } finally {
        if (lockConfig) {
          lockedConfigMap.remove(configId, runId);
        }
        
        synchronized (instance) {
          // overriding removeEldestEntry() above means run details
          // beyond the limit are removed automatically
          historicalDetailsMap.put(runId, runDetails);
          activeDetailsMap.remove(runId);
        }
      }
    }));

    return runDetails;
  }

  /**
   * Retrieves the details of a specific run.
   *
   * @param runId the ID of the run
   * @return the RunDetails object, or null if no such run exists
   */
  public synchronized RunDetails getRunDetails(String runId) {
    // Checking in the order as specified above.
    RunDetails activeDetails = activeDetailsMap.get(runId);

    if (activeDetails == null) {
      return historicalDetailsMap.get(runId);
    } else {
      return activeDetails;
    }
  }

  /**
   * List of details of all runs
   * 
   * @return
   */
  public synchronized List<RunDetails> getRunDetails() {
    // We have potential duplicates - runs may be in both maps briefly -
    // but we keep the same RunDetails instance, which the set can still consolidate.
    Set<RunDetails> results = new HashSet<>(activeDetailsMap.values());
    results.addAll(historicalDetailsMap.values());
    return new ArrayList<>(results);
  }

  /**
   * Returns a snapshot of the keys of all configs.
   *
   * @return A copy of the config key set, unaffected by later creates or deletes.
   */
  public synchronized Set<String> getConfigKeys() {
    return new HashSet<>(configMap.keySet());
  }

  /**
   * Returns a snapshot of all configs, keyed by config ID.
   *
   * @return A copy of the config map, unaffected by later creates or deletes.
   */
  public synchronized Map<String, StoredConfig> getConfigs() {
    return new HashMap<>(configMap);
  }

  public synchronized StoredConfig getConfig(String configId) {
    return configMap.get(configId);
  }

  /**
   * Modify the maximum number of historical runs that will be stored for testing purposes.
   * Resets the run history.
   * Package access for unit testing. This method is not thread-safe.
   */
  static void limitHistoriesForTesting(int maxHistory) {
    instance.historicalDetailsMap.clear();
    instance.maxHistory = maxHistory;

    instance.configMap.clear();
    instance.maxConfigs = maxHistory;
  }

  /**
   * Resets the maximum number of historical runs that will be stored to the default.
   * Package access for unit testing. This method is not thread-safe.
   */
  static void resetMaxHistoriesForTesting() {
    instance.maxHistory = DEFAULT_MAX_HISTORY;
    instance.maxConfigs = DEFAULT_MAX_CONFIGS;
  }
}
