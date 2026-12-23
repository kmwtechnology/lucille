package com.kmwllc.lucille.api;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.kmwllc.lucille.api.config.LucilleAPIConfiguration;
import com.kmwllc.lucille.core.CreateConfigResult;
import io.dropwizard.testing.ResourceHelpers;
import io.dropwizard.testing.junit.DropwizardAppRule;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.glassfish.jersey.client.ClientProperties;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;

public class APIIntegrationTest {

  // configs are validated when they are created, so the posted body must be a valid Lucille config
  private static final String MINIMAL_CONFIG = """
  {
    "connectors": [{"class": "com.kmwllc.lucille.connector.SleepConnector", "name": "sleep", "pipeline": "pipeline1", "durationMs": 1}],
    "pipelines": [{"name": "pipeline1", "stages": []}],
    "indexer": {"type": "NoOpIndexer", "class": "com.kmwllc.lucille.indexer.NopIndexer"}
  }
  """;

  @ClassRule
  public static final DropwizardAppRule<LucilleAPIConfiguration> RULE = new DropwizardAppRule<>(
      APIApplication.class, ResourceHelpers.resourceFilePath("test-conf.yml"));

  private final Client client = RULE.client().property(ClientProperties.READ_TIMEOUT, 30_000);
  private final String url = String.format("http://localhost:%d/", RULE.getLocalPort());
  private final String authHeader =
      "Basic " + Base64.getEncoder().encodeToString("admin:password".getBytes());

  @Test
  public void testAuthSuccessful() {
    Response status = client.target(url + "v1/config").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, status.getStatus());
  }

  @Test
  public void testAuthWrongPassword() {
    String badAuth = "Basic " + Base64.getEncoder().encodeToString("wrong:wrong".getBytes());
    Response status =
        client.target(url + "v1/config").request().header(HttpHeaders.AUTHORIZATION, badAuth).get();

    assertEquals(401, status.getStatus());
  }

  @Test
  public void testAuthNoPassword() {
    Response status = client.target(url + "v1/config").request().get();

    assertEquals(401, status.getStatus());
    assertEquals(MediaType.APPLICATION_JSON_TYPE, status.getMediaType());
    Map<String, Object> body = status.readEntity(Map.class);
    assertEquals(401, body.get("code"));
    assertEquals("Credentials are required to access this resource.", body.get("message"));
  }

  @Test
  public void testReadiness() {
    Response status = client.target(url + "v1/readyz").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();

    assertEquals(200, status.getStatus());;
  }

  @Test
  public void testLiveness() {
    Response status = client.target(url + "v1/livez").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();

    assertEquals(200, status.getStatus());
  }

  @Test
  public void testDropwizardMetrics() {
    Response status = client.target(url + "v1/systemstats/metrics").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, status.getStatus());
  }

  @Test
  @Ignore("ConfigInfo is not registered in APIApplication. Re-enable if the config-info endpoints are restored.")
  public void testConfigInfoConnectorList() {
    Response status = client.target(url + "v1/config-info/connector-list").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, status.getStatus());
  }

  @Test
  @Ignore("ConfigInfo is not registered in APIApplication. Re-enable if the config-info endpoints are restored.")
  public void testConfigInfoStageList() {
    Response status = client.target(url + "v1/config-info/stage-list").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, status.getStatus());
  }

  @Test
  @Ignore("ConfigInfo is not registered in APIApplication. Re-enable if the config-info endpoints are restored.")
  public void testConfigInfoIndexerList() {
    Response status = client.target(url + "v1/config-info/indexer-list").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, status.getStatus());
  }

  // Creates config and uses it to hit run endpoint, allowing us to test POST requests with specific IDs
  @Test
  public void testConfigGenerationAndRunId() {
    Response configStatus = client.target(url + "v1/config").queryParam("name", "integration test run").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).post(Entity.entity(MINIMAL_CONFIG, MediaType.APPLICATION_JSON));
    CreateConfigResult configResponse = configStatus.readEntity(CreateConfigResult.class);
    String configId = configResponse.getConfigId();

    Response configIdStatus = client.target(url + "v1/config/" + configId).request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, configIdStatus.getStatus());
    Map<String, Object> config = configIdStatus.readEntity(Map.class);
    assertEquals(configId, config.get("configId"));
    assertEquals("integration test run", config.get("name"));
    assertEquals(configResponse.getCreatedAt().toString(), config.get("createdAt"));

    Response runPostStatus = client.target(url + "v1/run").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).post(Entity.entity(configResponse, MediaType.APPLICATION_JSON));
    assertEquals(200, runPostStatus.getStatus());
    Map<String, Object> runResponse = runPostStatus.readEntity(Map.class);

    // {"runId":"3944a016-...","configId":"340a7c70-...","configName":"...","startTime":"2026-05-18T21:26:26.541141Z","endTime":null,
    // "runResult":null,"runType":"LOCAL","done":false,"error":null}
    String runId = (String) runResponse.get("runId");
    assertEquals(configId, runResponse.get("configId"));
    assertEquals("integration test run", runResponse.get("configName"));
    assertTrue(runResponse.containsKey("error"));
    assertFalse(runResponse.containsKey("future"));

    Response runStatus = client.target(url + "v1/run").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, runStatus.getStatus());

    Response runIdStatus = client.target(url + "v1/run/" + runId).request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();
    assertEquals(200, runIdStatus.getStatus());
  }

  @Test
  public void testPresetConfigPresence() {
    Response configGetStatus = client.target(url + "v1/config").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).get();

    List<Map<String, Object>> configs = configGetStatus.readEntity(List.class);
    List<Object> names = configs.stream().map(config -> config.get("name")).toList();
    // presets folder has three configs: incremental(.conf), simple-csv-solr-example(.hocon), and simple-config(.json)
    // Similar to PresetConfigHandlerTest - bad.conf is not included and does not cause
    // issues initializing the API.
    assertTrue(names.contains("incremental.conf"));
    assertTrue(names.contains("simple-csv-solr-example.hocon"));
    assertTrue(names.contains("simple-config.json"));
  }

  @Test
  public void testDeleteConfig() {
    Response configStatus = client.target(url + "v1/config").queryParam("name", "integration test delete").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).post(Entity.entity(MINIMAL_CONFIG, MediaType.APPLICATION_JSON));
    CreateConfigResult configResponse = configStatus.readEntity(CreateConfigResult.class);
    String configId = configResponse.getConfigId();

    Response deleteStatus = client.target(url + "v1/config/" + configId).request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).delete();
    assertEquals(200, deleteStatus.getStatus());

    // can't delete again!
    Response secondDeleteStatus = client.target(url + "v1/config/" + configId).request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).delete();
    assertEquals(Status.NOT_FOUND.getStatusCode(), secondDeleteStatus.getStatus());

    Response badDeleteStatus = client.target(url + "v1/config/some-bad-config-id-idk").request()
        .header(HttpHeaders.AUTHORIZATION, authHeader).delete();
    assertEquals(Status.NOT_FOUND.getStatusCode(), badDeleteStatus.getStatus());
  }
}
