package com.kmwllc.lucille.core;


import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.kmwllc.lucille.util.LogUtils;
import com.opencsv.CSVReader;
import java.io.File;
import java.io.FileReader;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.time.StopWatch;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigUtil;


public class RunnerManagerTest {

  public static final Logger log = LoggerFactory.getLogger(RunnerManagerTest.class);

  @Test
  public void testRunnerManagerFull() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    Config config = ConfigFactory.load("RunnerManagerTest/sleep.conf");
    String runId = Runner.generateRunId();

    // Ensure no lucille run is running at the start of the test
    assertFalse(runnerManager.isRunning(runId));

    String configId = runnerManager.createConfig(uniqueName(), config).getConfigId();

    // Kick off a lucille run and ensure it is not skipped
    RunDetails details = runnerManager.runWithConfig(runId, configId);
    assertTrue(!details.hasThrowable());

    // Ensure the run is currently running
    assertTrue(runnerManager.isRunning(runId));

    // Expect an exception when attempting to start the same run again
    assertThrows(RunnerManagerException.class, () -> runnerManager.runWithConfig(runId, configId));

    // Wait until the run is over

    runnerManager.waitForRunCompletion(runId);

    // Ensure lucille is not running and make sure we can now kick off a new run
    assertFalse(runnerManager.isRunning(runId));
    assertTrue(!details.hasThrowable());

    // Wait for all lucille threads to finish before exiting
    runnerManager.waitForRunCompletion(runId);
  }

  @Test
  public void testWaitForRunCompletion() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    Config config = ConfigFactory.load("RunnerManagerTest/sleep.conf");
    String configId = runnerManager.createConfig(uniqueName(), config).getConfigId();
    String runId = Runner.generateRunId();

    // Ensure lucille is not running first
    assertFalse(runnerManager.isRunning(runId));

    runnerManager.runWithConfig(runId, configId);
    long startTime = System.nanoTime();

    log.info("before waiting for run to complete {} ========", runnerManager.isRunning(runId));
    assertTrue(runnerManager.isRunning(runId));

    runnerManager.waitForRunCompletion(runId);

    long endTime = System.nanoTime();
    long durationMillis = (endTime - startTime) / 1_000_000;

    log.info("after waiting for run to complete {} ========", runnerManager.isRunning(runId));
    assertFalse(runnerManager.isRunning(runId));

    log.info("Test execution time: {} ms", durationMillis);
  }

  @Test
  public void testConfigLocking() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    Config config = ConfigFactory.load("RunnerManagerTest/sleep.conf");
    String configId = runnerManager.createConfig(uniqueName(), config).getConfigId();

    String runId1 = Runner.generateRunId();
    String runId2 = Runner.generateRunId();

    // starts a run with this config. it is locked from concurrent runs.
    // this test has some vulnerability to a potential race condition / transient failure,
    // but the risk of this *should* be low...
    runnerManager.runWithConfig(runId1, configId, true);

    assertTrue(runnerManager.isRunning(runId1));

    // regardless of the lock param, the run should be prevented.
    assertThrows(ConfigConflictException.class, () -> runnerManager.runWithConfig(runId2, configId, false));
    assertThrows(ConfigConflictException.class, () -> runnerManager.runWithConfig(runId2, configId, true));

    runnerManager.waitForRunCompletion(runId1);
    assertFalse(runnerManager.isRunning(runId1));

    // once complete, we should be able to start the second run with the config.
    // also, note that we are able to use runId2, which we *attempted* to earlier.
    runnerManager.runWithConfig(runId2, configId, true);
    assertTrue(runnerManager.isRunning(runId2));
    runnerManager.waitForRunCompletion(runId2);
    // don't want to leave the run lingering after this test
    assertFalse(runnerManager.isRunning(runId2));
  }

  @Test
  public void testSimultaneousRuns() throws Exception {
    Config config = ConfigFactory.load("RunnerManagerTest/sleep.conf");
    RunnerManager runnerManager = RunnerManager.getInstance();
    String configId = runnerManager.createConfig(uniqueName(), config).getConfigId();
    List<String> runIds = new ArrayList<>();
    List<CompletableFuture<Void>> futures = new ArrayList<>();

    for (int i = 0; i < 5; i++) {
      String runId = "test-run-" + i;
      CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
        try {
          runnerManager.runWithConfig(runId, configId);
        } catch (RunnerManagerException e) {
          throw new RuntimeException(e);
        }
      });
      futures.add(future);
      runIds.add(runId);
    }
    
    // blocking until all the test futures to start async runWithConfig have completed
    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

    StopWatch stopWatch = new StopWatch();
    stopWatch.start();
    while (runIds.stream().anyMatch(x -> {
      RunDetails details = runnerManager.getRunDetails(x);
      return !details.isDone();
    })) {
      if (stopWatch.getTime(TimeUnit.SECONDS) > 10) {
        fail("5 concurrent Lucille Runs are taking longer than 10 seconds to complete.");
      }
      Thread.sleep(100);
    }
    
    for (String runId : runIds) {
      RunDetails details = runnerManager.getRunDetails(runId);
      assertEquals(runId, details.getRunId());
      assertEquals(runId, details.getRunResult().getRunId());
      assertTrue(details.getRunResult().getStatus());
      assertTrue(Duration.between(details.getStartTime(), details.getEndTime()).getSeconds() >= 1,
          "Each run expected to take 1 second or more.");
    }
  }

  @Test
  public void testCreateConfigWithKey() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    Config config = ConfigFactory.load("RunnerManagerTest/sleep.conf");
    String configUUID = UUID.randomUUID().toString();

    runnerManager.createConfigWithKey(config, configUUID);

    // collisions cause exceptions to be thrown
    assertThrows(ConfigConflictException.class, () -> runnerManager.createConfigWithKey(config, configUUID));
  }

  @Test
  public void testNonTrivialSimultaneousRuns() throws Exception {
    File outputFile1 = new File("output1.csv");
    File outputFile2 = new File("output2.csv");
    File outputFile3 = new File("output3.csv");

    try {
      outputFile1.delete();
      outputFile2.delete();
      outputFile3.delete();

      RunnerManager runnerManager = RunnerManager.getInstance();
      List<String> runIds = new ArrayList<>();
      List<CompletableFuture<Void>> futures = new ArrayList<>();

      for (int i = 1; i <= 3; i++) {
        Config currentConfig = ConfigFactory.load("RunnerManagerTest/imdb-" + i + ".conf");
        String configId = runnerManager.createConfig(uniqueName(), currentConfig).getConfigId();
        String runId = "imdb-run-" + i;

        CompletableFuture<Void> futureImdb = CompletableFuture.runAsync(() -> {
          try {
            runnerManager.runWithConfig(runId, configId);
          } catch (RunnerManagerException e) {
            throw new RuntimeException(e);
          }
        });

        futures.add(futureImdb);
        runIds.add(runId);
      }

      CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

      StopWatch stopWatch = new StopWatch();
      stopWatch.start();
      while (runIds.stream().anyMatch(x -> !runnerManager.getRunDetails(x).isDone())) {
        if (stopWatch.getTime(TimeUnit.SECONDS) > 20) {
          fail("The non-trivial, concurrent Lucille Runs are taking longer than 20 seconds to complete.");
        }
        Thread.sleep(100);
      }

      for (String runId : runIds) {
        RunDetails runDetails = runnerManager.getRunDetails(runId);
        assertTrue(runDetails.getRunResult().getStatus());
      }

      CSVReader reader1 = new CSVReader(new FileReader(outputFile1));
      CSVReader reader2 = new CSVReader(new FileReader(outputFile2));
      CSVReader reader3 = new CSVReader(new FileReader(outputFile3));

      // Run some checks on the output of each run to make sure everything was done correctly.
      validateRun1Reader(reader1);
      validateRun2Reader(reader2);
      validateRun3Reader(reader3);
    } finally {
      outputFile1.delete();
      outputFile2.delete();
      outputFile3.delete();
    }
  }

  @Test
  public void testRunDetailsLimit() throws Exception {
    try {
      RunnerManager.limitHistoriesForTesting(3);
      RunnerManager runnerManager = RunnerManager.getInstance();
      Config noopConfig = ConfigFactory.load("RunnerManagerTest/noop.conf");
      String noopId = runnerManager.createConfig(uniqueName(), noopConfig).getConfigId();

      // a config that is valid but whose run fails; an invalid config can no longer be created
      Config badConfig = ConfigFactory.load("RunnerManagerTest/failing.conf");
      String badId = runnerManager.createConfig(uniqueName(), badConfig).getConfigId();

      // these three are run serially, so we know the order in which
      // they ought to be removed from the history.
      runnerManager.runWithConfig("run-1", noopId);
      runnerManager.waitForRunCompletion("run-1");

      runnerManager.runWithConfig("run-2", noopId);
      runnerManager.waitForRunCompletion("run-2");

      // still gets stored
      runnerManager.runWithConfig("run-3", badId);
      runnerManager.waitForRunCompletion("run-3");

      assertEquals(3, runnerManager.getRunDetails().size());

      runnerManager.runWithConfig("run-4", noopId);
      runnerManager.waitForRunCompletion("run-4");

      assertEquals(3, runnerManager.getRunDetails().size());
      assertNull(runnerManager.getRunDetails("run-1"));

      // errored run still creates / clears history
      runnerManager.runWithConfig("run-5", badId);
      runnerManager.waitForRunCompletion("run-5");

      assertEquals(3, runnerManager.getRunDetails().size());
      assertNull(runnerManager.getRunDetails("run-2"));
    } finally {
      RunnerManager.resetMaxHistoriesForTesting();
    }
  }

  @Test
  public void testDeleteConfig() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    runnerManager.createConfigWithKey(ConfigFactory.load("RunnerManagerTest/noop.conf"), "test-config");

    assertTrue(runnerManager.deleteConfig("test-config"));
    assertFalse(runnerManager.deleteConfig("test-config"));

    runnerManager.createConfigWithKey(ConfigFactory.load("RunnerManagerTest/noop.conf"), "test-config-2");
    assertFalse(runnerManager.deleteConfig("test-config"));
    assertTrue(runnerManager.deleteConfig("test-config-2"));
  }

  @Test
  public void testRunFailingBeforeStartRecordsThrowable() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    File requiredFile = File.createTempFile("RunnerManagerTest", ".txt");

    Config config = ConfigFactory.load("RunnerManagerTest/noop.conf").withValue("connectors", ConfigFactory.parseString(
        "connectors: [{class: \"com.kmwllc.lucille.connector.RequiredFileConnector\", name: \"required-file\", "
            + "pipeline: \"pipeline1\", requiredFile: " + ConfigUtil.quoteString(requiredFile.getAbsolutePath()) + "}]")
        .getValue("connectors"));

    // validation passes while the file exists; deleting it makes the connector's constructor throw during the run
    String configId = runnerManager.createConfig(uniqueName(), config).getConfigId();
    assertTrue(requiredFile.delete());

    String runId = Runner.generateRunId();
    runnerManager.runWithConfig(runId, configId);
    runnerManager.waitForRunCompletion(runId);

    RunDetails details = runnerManager.getRunDetails(runId);
    assertNull(details.getRunResult());
    assertTrue(details.hasThrowable());
    assertNotNull(details.getEndTime());

    Throwable rootCause = ExceptionUtils.getRootCause(details.getThrowable());
    assertTrue(rootCause instanceof ConnectorException);
    assertTrue(rootCause.getMessage().contains(requiredFile.getAbsolutePath()));
  }

  @Test
  public void testConfigSnapshotsUnaffectedByDelete() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    String configId = runnerManager.createConfig(uniqueName(), ConfigFactory.load("RunnerManagerTest/noop.conf")).getConfigId();

    Set<String> keys = runnerManager.getConfigKeys();
    Map<String, StoredConfig> configs = runnerManager.getConfigs();
    assertTrue(runnerManager.deleteConfig(configId));

    // the snapshots still have the deleted config, and its value is non-null
    assertTrue(keys.contains(configId));
    assertNotNull(configs.get(configId));
    assertFalse(runnerManager.getConfigKeys().contains(configId));
    assertFalse(runnerManager.getConfigs().containsKey(configId));
  }

  @Test
  public void testConfigLimit() throws Exception {
    try {
      RunnerManager.limitHistoriesForTesting(3);
      RunnerManager runnerManager = RunnerManager.getInstance();

      String id1 = runnerManager.createConfig(uniqueName(), ConfigFactory.load("RunnerManagerTest/noop.conf")).getConfigId();
      String id2 = runnerManager.createConfig(uniqueName(), ConfigFactory.load("RunnerManagerTest/noop.conf")).getConfigId();
      String id3 = runnerManager.createConfig(uniqueName(), ConfigFactory.load("RunnerManagerTest/noop.conf")).getConfigId();

      assertEquals(3, runnerManager.getConfigKeys().size());

      // we should be prevented from making a config bringing us beyond the limit
      assertThrows(ConfigConflictException.class, () -> runnerManager.createConfig(uniqueName(), ConfigFactory.load("RunnerManagerTest/noop.conf")).getConfigId());

      assertEquals(3, runnerManager.getConfigKeys().size());

      assertTrue(runnerManager.getConfigKeys().contains(id1));
      assertTrue(runnerManager.getConfigKeys().contains(id2));
      assertTrue(runnerManager.getConfigKeys().contains(id3));

      // we shoudl be able to delete a config and then add another.
      runnerManager.deleteConfig(id1);
      String id4 = runnerManager.createConfig(uniqueName(), ConfigFactory.load("RunnerManagerTest/noop.conf")).getConfigId();

      assertFalse(runnerManager.getConfigKeys().contains(id1));
      assertTrue(runnerManager.getConfigKeys().contains(id2));
      assertTrue(runnerManager.getConfigKeys().contains(id3));
      assertTrue(runnerManager.getConfigKeys().contains(id4));
    } finally {
      RunnerManager.resetMaxHistoriesForTesting();
    }
  }

  @Test
  public void testCreateConfigStoresNameAndDate() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    String name = uniqueName();
    Instant before = Instant.now();
    CreateConfigResult result = runnerManager.createConfig("  " + name + "\t", noopConfig());

    // surrounding whitespace is removed
    assertEquals(name, result.getName());

    StoredConfig stored = runnerManager.getConfig(result.getConfigId());
    assertEquals(result.getConfigId(), stored.getConfigId());
    assertEquals(name, stored.getName());
    assertEquals(result.getCreatedAt(), stored.getCreatedAt());
    assertFalse(stored.getCreatedAt().isBefore(before));
    assertFalse(stored.getCreatedAt().isAfter(Instant.now()));
    assertEquals(noopConfig(), stored.getConfig());
  }

  @Test
  public void testConfigNameRules() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();

    for (String invalid : new String[] {null, "", "   ", "-leading", ".leading", "a/b", "a\nb", "caf\u00e9", "a".repeat(101)}) {
      RunnerManagerException e =
          assertThrows(RunnerManagerException.class, () -> runnerManager.createConfig(invalid, noopConfig()));
      // an invalid name is not a conflict: the API returns a different status for each
      assertFalse(e instanceof ConfigConflictException);
    }

    for (String valid : new String[] {"a", "7", "Nightly SharePoint_crawl-v1.2", "a".repeat(100)}) {
      String configId = runnerManager.createConfig(valid, noopConfig()).getConfigId();
      assertEquals(valid, runnerManager.getConfig(configId).getName());
      runnerManager.deleteConfig(configId);
    }
  }

  @Test
  public void testConfigNamesAreUniqueIgnoringCase() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    String name = "Prod " + UUID.randomUUID();
    String configId = runnerManager.createConfig(name, noopConfig()).getConfigId();

    ConfigConflictException e = assertThrows(ConfigConflictException.class,
        () -> runnerManager.createConfig(name.toUpperCase(Locale.ROOT), noopConfig()));
    assertTrue(e.getMessage().contains(name));

    // the name can be used again once its config is deleted
    assertTrue(runnerManager.deleteConfig(configId));
    runnerManager.createConfig(name, noopConfig());
  }

  @Test
  public void testConfigWithKeyUsesKeyAsName() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    // a filename can have characters that a name given to createConfig can't
    String key = "Preset (1) " + UUID.randomUUID() + ".conf";
    runnerManager.createConfigWithKey(noopConfig(), key);

    StoredConfig stored = runnerManager.getConfig(key);
    assertEquals(key, stored.getConfigId());
    assertEquals(key, stored.getName());
    assertNotNull(stored.getCreatedAt());

    // still has to be unique ignoring case, and the error names both
    String otherCase = key.toLowerCase(Locale.ROOT);
    ConfigConflictException e = assertThrows(ConfigConflictException.class,
        () -> runnerManager.createConfigWithKey(noopConfig(), otherCase));
    assertTrue(e.getMessage().contains(key));
    assertTrue(e.getMessage().contains(otherCase));
  }

  @Test
  public void testRunKeepsConfigNameAfterDelete() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    String name = uniqueName();
    String configId = runnerManager.createConfig(name, noopConfig()).getConfigId();
    String runId = Runner.generateRunId();
    runnerManager.runWithConfig(runId, configId);
    runnerManager.waitForRunCompletion(runId);

    runnerManager.deleteConfig(configId);
    assertEquals(name, runnerManager.getRunDetails(runId).getConfigName());
    assertEquals(configId, runnerManager.getRunDetails(runId).getConfigId());
  }

  @Test
  public void testConcurrentCreatesWithSameName() throws Exception {
    RunnerManager runnerManager = RunnerManager.getInstance();
    String name = uniqueName();
    AtomicInteger created = new AtomicInteger();
    AtomicInteger conflicts = new AtomicInteger();
    List<CompletableFuture<Void>> futures = new ArrayList<>();

    for (int i = 0; i < 8; i++) {
      futures.add(CompletableFuture.runAsync(() -> {
        try {
          runnerManager.createConfig(name, noopConfig());
          created.incrementAndGet();
        } catch (ConfigConflictException e) {
          conflicts.incrementAndGet();
        } catch (RunnerManagerException e) {
          throw new RuntimeException(e);
        }
      }));
    }
    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

    assertEquals(1, created.get());
    assertEquals(7, conflicts.get());
  }

  private static Config noopConfig() {
    return ConfigFactory.load("RunnerManagerTest/noop.conf");
  }

  // the RunnerManager is a singleton, so configs created by other tests may still be present
  private static String uniqueName() {
    return "config-" + UUID.randomUUID();
  }

  // This is the responsibility of the Runner, but it is
  // important we ensure the RunnerManager (used by the API) does result in
  // metrics being cleaned up, preventing unbounded heap usage.
  @Test
  public void testMetricsCleanup() throws Exception {
    SharedMetricRegistries.clear();
    assertEquals(0, SharedMetricRegistries.names().size());

    // adding a dummy metric to flex that all metrics starting
    // with the run id get removed.
    SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG).counter("run-1.dummy.metric");
    SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG).counter("run-2.dummy.metric");

    RunnerManager runnerManager = RunnerManager.getInstance();
    Config noopConfig = ConfigFactory.load("RunnerManagerTest/noop.conf");
    String noopConfigId = runnerManager.createConfig(uniqueName(), noopConfig).getConfigId();

    runnerManager.runWithConfig("run-1", noopConfigId);
    runnerManager.runWithConfig("run-2", noopConfigId);

    runnerManager.waitForRunCompletion("run-1");
    runnerManager.waitForRunCompletion("run-2");

    MetricRegistry metricRegistry = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);

    // Two indexer related metric names remain - these are created while validating the config.
    assertFalse(metricRegistry.getNames().stream().anyMatch(name -> name.startsWith("run-1")));
    assertFalse(metricRegistry.getNames().stream().anyMatch(name -> name.startsWith("run-2")));
    assertEquals(2, metricRegistry.getNames().size());
  }

  private void validateRun1Reader(CSVReader run1Reader) {
    for (String[] line : run1Reader) {
      assertEquals(4, line.length);

      // don't enforce that "genres" contains because there isn't enough commonality to match
      // with the pipeline config
      assertTrue(line[0].contains("REPLACEMENT"));
      assertTrue(line[2].contains("REPLACEMENT"));
      assertTrue(line[3].contains("REPLACEMENT"));
    }

    assertEquals(16, run1Reader.getLinesRead());
  }

  private void validateRun2Reader(CSVReader run2Reader) {
    for (String[] line : run2Reader) {
      assertEquals(3, line.length);

      assertFalse(line[0].contains("villain"));
      assertFalse(line[0].contains("and"));

      assertFalse(line[1].contains("villain"));
      assertFalse(line[1].contains("and"));

      assertEquals("Released", line[2]);
    }

    assertEquals(16, run2Reader.getLinesRead());
  }

  private void validateRun3Reader(CSVReader run3Reader) {
    for (String[] line : run3Reader) {
      assertEquals(5, line.length);

      // Entries 0 and 1 are the original field. Shouldn't have "REPLACEMENT".
      assertFalse(line[0].contains("REPLACEMENT"));
      assertFalse(line[1].contains("REPLACEMENT"));

      // Entries 2 and 3 are the field w/ the patterns replaced. Shouldn't have the replaced words.
      assertFalse(line[2].contains("villain"));
      assertFalse(line[2].contains("and"));

      assertFalse(line[3].contains("villain"));
      assertFalse(line[3].contains("and"));
    }

    assertEquals(16, run3Reader.getLinesRead());
  }

  @Test
  public void testCreateConfigRejectsAnInvalidConfig() throws Exception {
    // RUN-06: validation happens once, when the config is created, and an invalid config is refused rather than stored
    RunnerManager runnerManager = RunnerManager.getInstance();
    Config badConfig = ConfigFactory.load("RunnerManagerTest/invalid.conf");
    RunnerManagerException e = assertThrows(RunnerManagerException.class, () -> runnerManager.createConfig(uniqueName(), badConfig));
    assertTrue(e.getMessage().contains("invalid"), e.getMessage());

    Config undefinedPipeline = ConfigFactory.load("RunnerTest/pipelineNotFound.conf");
    e = assertThrows(RunnerManagerException.class, () -> runnerManager.createConfig(uniqueName(), undefinedPipeline));
    assertTrue(e.getMessage().contains("pipeline5"), e.getMessage());
  }


  @Test
  public void testUnknownConfigThrowsConfigNotFound() {
    RunnerManager runnerManager = RunnerManager.getInstance();
    assertThrows(ConfigNotFoundException.class,
        () -> runnerManager.runWithConfig(Runner.generateRunId(), "no-such-config"));
  }

  @Test
  public void testInvalidConfigIsNeitherNotFoundNorConflict() {
    // callers map the subclasses to 404 and 409, so an invalid config must stay a plain RunnerManagerException (400)
    RunnerManager runnerManager = RunnerManager.getInstance();
    Config badConfig = ConfigFactory.load("RunnerManagerTest/invalid.conf");
    RunnerManagerException e = assertThrows(RunnerManagerException.class, () -> runnerManager.createConfig(uniqueName(), badConfig));
    assertFalse(e instanceof ConfigNotFoundException || e instanceof ConfigConflictException);
  }
}
