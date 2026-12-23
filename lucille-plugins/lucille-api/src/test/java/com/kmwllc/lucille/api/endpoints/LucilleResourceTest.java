package com.kmwllc.lucille.api.endpoints;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.kmwllc.lucille.api.objects.ConfigResponse;
import com.kmwllc.lucille.api.objects.RunRequest;
import com.kmwllc.lucille.core.ConfigConflictException;
import io.dropwizard.jackson.Jackson;
import io.dropwizard.jersey.errors.ErrorMessage;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.kmwllc.lucille.core.CreateConfigResult;
import java.io.File;
import java.net.URL;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.Before;
import org.junit.Test;
import com.kmwllc.lucille.api.objects.RunDetailsResponse;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.ConnectorResult;
import com.kmwllc.lucille.core.RunDetails;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.core.RunResult;
import com.kmwllc.lucille.core.RunnerManager;
import com.kmwllc.lucille.core.StoredConfig;

public class LucilleResourceTest {

  private static final String SLEEP_JSON = """
  {
    "connectors": [
      {
        "class": "com.kmwllc.lucille.connector.SleepConnector",
        "name": "sleep-connector",
        "pipeline": "pipeline1",
        "durationMs": 100
      }
    ],
    "pipelines": [
      {
        "name": "pipeline1",
        "stages": []
      }
    ],
    "indexer": {
      "type": "NoOpIndexer",
      "class": "com.kmwllc.lucille.indexer.NopIndexer",
    }
  }
  """;

  // the smallest config that passes validation: configs are validated when they are created, so a placeholder such as
  // pipeline = "testPipeline" is now refused with a 400
  private static final String MINIMAL_HOCON = """
  connectors: [{class: "com.kmwllc.lucille.connector.SleepConnector", name: "sleep", pipeline: "pipeline1", durationMs: 1}]
  pipelines: [{name: "pipeline1", stages: []}]
  indexer: {type: "NoOpIndexer", class: "com.kmwllc.lucille.indexer.NopIndexer"}
  """;

  private static final String MINIMAL_JSON = """
  {
    "connectors": [{"class": "com.kmwllc.lucille.connector.SleepConnector", "name": "sleep", "pipeline": "pipeline1", "durationMs": 1}],
    "pipelines": [{"name": "pipeline1", "stages": []}],
    "indexer": {"type": "NoOpIndexer", "class": "com.kmwllc.lucille.indexer.NopIndexer"}
  }
  """;

  private RunnerManager runnerManager;
  private LucilleResource lucilleResource;

  @Before
  public void setUp() {
    runnerManager = RunnerManager.getInstance();
    lucilleResource = new LucilleResource(runnerManager);
  }

  @Test
  public void testCreateRun_Success() {
    Response response = lucilleResource.createConfig(uniqueName(), MINIMAL_HOCON);
    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    CreateConfigResult result = (CreateConfigResult) response.getEntity();

    assertNotNull(result.getConfigId());
  }

  @Test
  public void testCreateConfig_InvalidConfigRejected() {
    // RUN-06: the config is validated once, when it is created, and an invalid one is refused rather than stored
    Response response = lucilleResource.createConfig(uniqueName(), "pipeline = \"testPipeline\"");
    assertErrorBody(response, Status.BAD_REQUEST);
    assertTrue(errorMessage(response), errorMessage(response).contains("connectors"));
  }

  @Test
  public void testCreateConfig_EnvVarSubstitutionRejected() {
    // use an env var that's actually set
    String envVar = System.getenv().keySet().stream()
        .filter(name -> name.matches("[A-Za-z_][A-Za-z0-9_]*"))
        .findFirst()
        .orElse(null);
    assumeNotNull(envVar);

    String configBody = "pipeline = ${" + envVar + "}";
    Response response = lucilleResource.createConfig(uniqueName(), configBody);
    assertEquals(Status.BAD_REQUEST.getStatusCode(), response.getStatus());

    // a rejected config isn't stored, so listing configs succeeds
    Response allConfigsResponse = lucilleResource.getAllConfigs();
    assertEquals(Status.OK.getStatusCode(), allConfigsResponse.getStatus());
  }

  @Test
  public void testCreateConfig_IncludesRejected() throws Exception {
    // includes of missing files are ignored, so point at a real one
    URL included = getClass().getClassLoader().getResource("test_presets/config2.conf");
    String[] configBodies = {
        "include file(\"" + new File(included.toURI()).getPath() + "\")",
        "include url(\"" + included + "\")",
        "include classpath(\"test_presets/config2.conf\")",
        "include \"test_presets/config2.conf\""
    };

    // the rest of the body must pass validation, so that a 400 below can only be due to the include
    String validBody = "\n" + MINIMAL_HOCON;
    assertEquals(Status.OK.getStatusCode(), lucilleResource.createConfig(uniqueName(), validBody).getStatus());

    for (String configBody : configBodies) {
      Response response = lucilleResource.createConfig(uniqueName(), configBody + validBody);
      assertEquals(configBody, Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      assertErrorBody(response, Status.BAD_REQUEST);
    }
  }

  @Test
  public void testStartRun_Success() {
    // Create a config first
    String configBody = MINIMAL_HOCON;
    Response configResponse = lucilleResource.createConfig(uniqueName(), configBody);
    String configId = ((CreateConfigResult) configResponse.getEntity()).getConfigId();
    // Start run
    RunRequest runRequest = new RunRequest();
    runRequest.setConfigId(configId);
    Response runResponse = lucilleResource.startRun(runRequest);
    assertEquals(Response.Status.OK.getStatusCode(), runResponse.getStatus());
    RunDetailsResponse runDetails = (RunDetailsResponse) runResponse.getEntity();
    assertNotNull(runDetails);
    assertEquals(configId, runDetails.getConfigId());
  }

  @Test
  public void testStartRunWithLockConfig() {
    LucilleResource preventConcurrentResource = new LucilleResource(runnerManager, true, Map.of());
    Response configResponse = preventConcurrentResource.createConfig(uniqueName(), SLEEP_JSON);
    String configId = ((CreateConfigResult) configResponse.getEntity()).getConfigId();

    RunRequest runRequest = new RunRequest();
    runRequest.setConfigId(configId);

    // Similar to RunnerManager / API tests, there should be enough room
    // to prevent race conditions causing a failure here.
    Response runResponse1 = preventConcurrentResource.startRun(runRequest);
    assertEquals(Response.Status.OK.getStatusCode(), runResponse1.getStatus());
    Response runResponse2 = preventConcurrentResource.startRun(runRequest);
    assertErrorBody(runResponse2, Status.CONFLICT);
    assertTrue(errorMessage(runResponse2).contains("is locked, in use by run"));
  }

  @Test
  public void testStartRun_InvalidConfigId() {
    // Invalid configId
    RunRequest runRequest = new RunRequest();
    runRequest.setConfigId("invalid-config-id");
    Response response = lucilleResource.startRun(runRequest);
    assertErrorBody(response, Status.NOT_FOUND);
  }

  @Test
  public void testStartRun_MissingBodyOrConfigId() {
    assertErrorBody(lucilleResource.startRun(null), Status.BAD_REQUEST);
    assertErrorBody(lucilleResource.startRun(new RunRequest()), Status.BAD_REQUEST);
    RunRequest blank = new RunRequest();
    blank.setConfigId("  ");
    assertErrorBody(lucilleResource.startRun(blank), Status.BAD_REQUEST);
  }

  @Test
  public void testStartRun_UnexpectedFailureIs500() throws Exception {
    RunnerManager mockManager = mock(RunnerManager.class);
    when(mockManager.runWithConfig(anyString(), anyString(), anyBoolean())).thenThrow(new RuntimeException("boom"));
    RunRequest runRequest = new RunRequest();
    runRequest.setConfigId("any");
    Response response = new LucilleResource(mockManager).startRun(runRequest);
    assertErrorBody(response, Status.INTERNAL_SERVER_ERROR);
    // the internal message is logged, not returned
    assertFalse(errorMessage(response).contains("boom"));
  }

  @Test
  public void testGetConfig_UnexpectedFailureIs500() {
    RunnerManager mockManager = mock(RunnerManager.class);
    when(mockManager.getConfig(anyString())).thenThrow(new RuntimeException("boom"));
    Response response = new LucilleResource(mockManager).getConfig("any");
    assertErrorBody(response, Status.INTERNAL_SERVER_ERROR);
    // the internal message is logged, not returned
    assertFalse(errorMessage(response).contains("boom"));
  }

  @Test
  public void testCreateConfig_AtCapacityIs409() throws Exception {
    RunnerManager mockManager = mock(RunnerManager.class);
    when(mockManager.createConfig(any(), any())).thenThrow(new ConfigConflictException("RunnerManager has reached capacity"));
    assertErrorBody(new LucilleResource(mockManager).createConfig(uniqueName(), MINIMAL_HOCON), Status.CONFLICT);
  }

  @Test
  public void testCreateConfig_UnparseableIs400() {
    assertErrorBody(lucilleResource.createConfig(uniqueName(), "{ not valid"), Status.BAD_REQUEST);
  }

  @Test
  public void testCreateConfig_MissingOrInvalidNameIs400() {
    for (String name : new String[] {null, "", "  ", "a/b"}) {
      Response response = lucilleResource.createConfig(name, MINIMAL_HOCON);
      assertErrorBody(response, Status.BAD_REQUEST);
      // the UI shows this message as is
      assertTrue(errorMessage(response), errorMessage(response).matches("(A config name|Config name) .*"));
    }
  }

  @Test
  public void testCreateConfig_DuplicateNameIs409() {
    String name = uniqueName();
    assertEquals(Status.OK.getStatusCode(), lucilleResource.createConfig(name, MINIMAL_HOCON).getStatus());
    Response response = lucilleResource.createConfig(name.toUpperCase(Locale.ROOT), MINIMAL_HOCON);
    assertErrorBody(response, Status.CONFLICT);
    assertTrue(errorMessage(response), errorMessage(response).contains(name));
  }

  @Test
  public void testConfigJson() {
    String name = uniqueName();
    CreateConfigResult created = (CreateConfigResult) lucilleResource.createConfig(name, MINIMAL_HOCON).getEntity();

    JsonNode createdJson = Jackson.newObjectMapper().valueToTree(created);
    assertEquals(Set.of("configId", "name", "createdAt"), fieldNames(createdJson));
    assertEquals(name, createdJson.get("name").asText());

    JsonNode json = Jackson.newObjectMapper().valueToTree(lucilleResource.getConfig(created.getConfigId()).getEntity());
    assertEquals(Set.of("configId", "name", "createdAt", "config"), fieldNames(json));
    assertEquals(created.getConfigId(), json.get("configId").asText());
    assertEquals(name, json.get("name").asText());
    assertEquals("pipeline1", json.get("config").get("pipelines").get(0).get("name").asText());

    // an ISO-8601 string, not a number, in both responses
    assertTrue(json.get("createdAt").isTextual());
    assertEquals(created.getCreatedAt(), Instant.parse(json.get("createdAt").asText()));
    assertEquals(json.get("createdAt"), createdJson.get("createdAt"));
  }

  @Test
  public void testGetAllConfigs_NewestFirstThenByName() {
    Config config = ConfigFactory.parseString(MINIMAL_HOCON);
    Instant older = Instant.parse("2026-01-01T00:00:00Z");
    Instant newer = Instant.parse("2026-01-02T00:00:00Z");
    Map<String, StoredConfig> configs = Map.of(
        "1", storedConfig("1", "b-old", older, config),
        "2", storedConfig("2", "new", newer, config),
        "3", storedConfig("3", "a-old", older, config));
    RunnerManager mockManager = mock(RunnerManager.class);
    when(mockManager.getConfigs()).thenReturn(configs);

    List<ConfigResponse> listed = (List<ConfigResponse>) new LucilleResource(mockManager).getAllConfigs().getEntity();
    assertEquals(List.of("new", "a-old", "b-old"), listed.stream().map(ConfigResponse::getName).toList());
  }

  @Test
  public void testPresetNamesDifferingOnlyByCaseFailStartup() {
    String name = uniqueName() + ".conf";
    String otherCase = name.toUpperCase(Locale.ROOT);
    Config config = ConfigFactory.parseString(MINIMAL_HOCON);

    IllegalStateException e = assertThrows(IllegalStateException.class,
        () -> new LucilleResource(runnerManager, false, Map.of(name, config, otherCase, config)));
    assertTrue(e.getMessage(), e.getMessage().contains(name) && e.getMessage().contains(otherCase));
  }

  // only RunnerManager creates StoredConfigs, so mock one
  private static StoredConfig storedConfig(String configId, String name, Instant createdAt, Config config) {
    StoredConfig stored = mock(StoredConfig.class);
    when(stored.getConfigId()).thenReturn(configId);
    when(stored.getName()).thenReturn(name);
    when(stored.getCreatedAt()).thenReturn(createdAt);
    when(stored.getConfig()).thenReturn(config);
    return stored;
  }

  // the RunnerManager is a singleton, so configs created by other tests may still be present
  private static String uniqueName() {
    return "config-" + UUID.randomUUID();
  }

  // every error response is Dropwizard's ErrorMessage: {"code", "message"}, with code equal to the HTTP status
  private static void assertErrorBody(Response response, Status expected) {
    assertEquals(expected.getStatusCode(), response.getStatus());
    assertEquals("application/json", response.getMediaType().toString());
    assertTrue(response.getEntity() instanceof ErrorMessage);
    ErrorMessage body = (ErrorMessage) response.getEntity();
    assertEquals(expected.getStatusCode(), body.getCode().intValue());
    assertNotNull(body.getMessage());
    JsonNode json = Jackson.newObjectMapper().valueToTree(body);
    assertEquals(Set.of("code", "message"), Set.copyOf(json.properties().stream().map(Map.Entry::getKey).toList()));
  }

  private static String errorMessage(Response response) {
    return ((ErrorMessage) response.getEntity()).getMessage();
  }

  @Test
  public void testGetRunById_Success() {
    // Create and start a run
    String configBody = MINIMAL_HOCON;
    Response configResponse = lucilleResource.createConfig(uniqueName(), configBody);
    String configId = ((CreateConfigResult) configResponse.getEntity()).getConfigId();
    RunRequest runRequest = new RunRequest();
    runRequest.setConfigId(configId);
    Response runResponse = lucilleResource.startRun(runRequest);
    RunDetailsResponse runDetails = (RunDetailsResponse) runResponse.getEntity();
    String runId = runDetails.getRunId();
    // Fetch run details
    Response fetchedRunResponse = lucilleResource.getRunById(runId);
    assertEquals(Response.Status.OK.getStatusCode(), fetchedRunResponse.getStatus());
    RunDetailsResponse fetchedRunDetails = (RunDetailsResponse) fetchedRunResponse.getEntity();
    assertEquals(runId, fetchedRunDetails.getRunId());
    assertEquals(configId, fetchedRunDetails.getConfigId());
    assertEquals(((CreateConfigResult) configResponse.getEntity()).getName(), fetchedRunDetails.getConfigName());
  }

  @Test
  public void testGetRunById_SuccessJsonConfig() {
    // Create and start a run
    String configBody = MINIMAL_JSON;
    Response configResponse = lucilleResource.createConfig(uniqueName(), configBody);
    String configId = ((CreateConfigResult) configResponse.getEntity()).getConfigId();
    RunRequest runRequest = new RunRequest();
    runRequest.setConfigId(configId);
    Response runResponse = lucilleResource.startRun(runRequest);
    RunDetailsResponse runDetails = (RunDetailsResponse) runResponse.getEntity();
    String runId = runDetails.getRunId();
    // Fetch run details
    Response fetchedRunResponse = lucilleResource.getRunById(runId);
    assertEquals(Response.Status.OK.getStatusCode(), fetchedRunResponse.getStatus());
    RunDetailsResponse fetchedRunDetails = (RunDetailsResponse) fetchedRunResponse.getEntity();
    assertEquals(runId, fetchedRunDetails.getRunId());
    assertEquals(configId, fetchedRunDetails.getConfigId());
  }

  @Test
  public void testRunDetailsJsonIncludesHasFailingDocs() throws Exception {
    // a run whose connector had failing documents, so that hasFailingDocs() is true
    Connector connector = mock(Connector.class);
    when(connector.getName()).thenReturn("connector1");
    PublisherImpl publisher = mock(PublisherImpl.class);
    when(publisher.numSucceeded()).thenReturn(7L);
    when(publisher.numFailed()).thenReturn(2L);
    when(publisher.numDropped()).thenReturn(1L);
    ConnectorResult connectorResult = new ConnectorResult(connector, publisher, true, null);
    RunResult runResult = new RunResult(true, List.of(connector), List.of(connectorResult), "run1");
    assertTrue(runResult.hasFailingDocs());

    // only RunnerManager creates RunDetails, so mock one that has this result
    RunDetails details = mock(RunDetails.class);
    when(details.getRunId()).thenReturn("run1");
    when(details.getConfigId()).thenReturn("config1");
    when(details.getRunResult()).thenReturn(runResult);

    // serialize what the API returns for the run
    JsonNode json = Jackson.newObjectMapper().valueToTree(RunDetailsResponse.from(details));
    Set<String> fields = new HashSet<>();
    json.get("runResult").fieldNames().forEachRemaining(fields::add);
    assertEquals(Set.of("runId", "status", "hasFailingDocs", "connectorResults", "message", "history"), fields);
    assertEquals("run1", json.get("runResult").get("runId").asText());
    assertTrue(json.get("runResult").get("status").asBoolean());
    assertTrue(json.get("runResult").get("hasFailingDocs").asBoolean());
    JsonNode connectorJson = json.get("runResult").get("connectorResults").get(0);
    assertEquals(Set.of("name", "status", "numSucceeded", "numFailed", "numDropped"), fieldNames(connectorJson));
    assertEquals("connector1", connectorJson.get("name").asText());
    assertTrue(connectorJson.get("status").asBoolean());
    assertEquals(7, connectorJson.get("numSucceeded").asLong());
    assertEquals(2, connectorJson.get("numFailed").asLong());
    assertEquals(1, connectorJson.get("numDropped").asLong());
    assertTrue(json.get("runResult").get("message").asText().contains("Partial success."));
  }

  @Test
  public void testRunDetailsJsonTimesAreIso8601() {
    RunDetails details = mock(RunDetails.class);
    when(details.getStartTime()).thenReturn(Instant.parse("2026-11-18T14:48:00.123456Z"));
    when(details.getEndTime()).thenReturn(Instant.parse("2026-11-18T15:48:00Z"));

    JsonNode json = Jackson.newObjectMapper().valueToTree(RunDetailsResponse.from(details));

    assertTrue(json.get("startTime").isTextual());
    assertEquals("2026-11-18T14:48:00.123456Z", json.get("startTime").asText());
    assertTrue(json.get("endTime").isTextual());
    assertEquals("2026-11-18T15:48:00Z", json.get("endTime").asText());
  }

  @Test
  public void testRunDetailsJsonKeepsNanosecondPrecision() {
    RunDetails details = mock(RunDetails.class);
    when(details.getStartTime()).thenReturn(Instant.parse("2026-11-18T14:48:00.123456789Z"));

    JsonNode json = Jackson.newObjectMapper().valueToTree(RunDetailsResponse.from(details));

    assertEquals("2026-11-18T14:48:00.123456789Z", json.get("startTime").asText());
  }

  @Test
  public void testRunDetailsJsonUnfinishedRunHasNullEndTime() {
    RunDetails details = mock(RunDetails.class);
    when(details.getStartTime()).thenReturn(Instant.parse("2026-11-18T14:48:00Z"));

    JsonNode json = Jackson.newObjectMapper().valueToTree(RunDetailsResponse.from(details));

    assertTrue(json.get("endTime").isNull());
  }

  private static Set<String> fieldNames(JsonNode node) {
    Set<String> fields = new HashSet<>();
    node.fieldNames().forEachRemaining(fields::add);
    return fields;
  }

  @Test
  public void testRunDetailsJsonHasFailingDocsFalse() throws Exception {
    Connector connector = mock(Connector.class);
    when(connector.getName()).thenReturn("connector1");
    ConnectorResult connectorResult = mock(ConnectorResult.class);
    when(connectorResult.getStatus()).thenReturn(true);
    when(connectorResult.hasFailingDocs()).thenReturn(false);
    when(connectorResult.hasDocs()).thenReturn(true);
    RunResult runResult = new RunResult(true, List.of(connector), List.of(connectorResult), "run1");

    // only RunnerManager creates RunDetails, so mock one that has this result
    RunDetails details = mock(RunDetails.class);
    when(details.getRunId()).thenReturn("run1");
    when(details.getConfigId()).thenReturn("config1");
    when(details.getRunResult()).thenReturn(runResult);

    // serialize what the API returns for the run
    JsonNode json = Jackson.newObjectMapper().valueToTree(RunDetailsResponse.from(details));
    assertTrue(json.get("runResult").has("hasFailingDocs"));
    assertFalse(json.get("runResult").get("hasFailingDocs").asBoolean());
  }

  @Test
  public void testGetRunById_NotFound() {
    Response response = lucilleResource.getRunById("non-existent-run-id");
    assertErrorBody(response, Status.NOT_FOUND);
  }

  @Test
  public void testPresetConfigs() {
    Config config2 = ConfigFactory.load("test_presets/config2.conf");
    Config config3 = ConfigFactory.load("test_presets/config3.json");

    Map<String, Config> presetMap = Map.of(
        "config2", config2,
        "config3", config3
    );

    LucilleResource presetResource = new LucilleResource(runnerManager, false, presetMap);

    Response resp2 = presetResource.getConfig("config2");
    ConfigResponse respConf2 = (ConfigResponse) resp2.getEntity();
    assertEquals(2, respConf2.getConfig().get("id"));
    // a preset's key is both its ID and its name
    assertEquals("config2", respConf2.getConfigId());
    assertEquals("config2", respConf2.getName());

    Response resp3 = presetResource.getConfig("config3");
    ConfigResponse respConf3 = (ConfigResponse) resp3.getEntity();
    assertEquals(3, respConf3.getConfig().get("id"));
    // a preset's key is both its ID and its name
    assertEquals("config3", respConf3.getConfigId());
    assertEquals("config3", respConf3.getName());
  }

  @Test
  public void testDeleteConfigs() {
    String configBody = MINIMAL_HOCON;
    Response configResponse = lucilleResource.createConfig(uniqueName(), configBody);
    String configId = ((CreateConfigResult) configResponse.getEntity()).getConfigId();

    Response deleteResponse = lucilleResource.deleteConfig(configId);
    assertEquals(Response.Status.OK.getStatusCode(), deleteResponse.getStatus());

    Response badDeleteResponse = lucilleResource.getConfig(UUID.randomUUID().toString());
    assertEquals(Status.NOT_FOUND.getStatusCode(), badDeleteResponse.getStatus());
  }
}
