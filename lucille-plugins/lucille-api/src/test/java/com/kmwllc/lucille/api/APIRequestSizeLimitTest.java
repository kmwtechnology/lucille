package com.kmwllc.lucille.api;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.kmwllc.lucille.api.config.LucilleAPIConfiguration;
import io.dropwizard.testing.ConfigOverride;
import io.dropwizard.testing.ResourceHelpers;
import io.dropwizard.testing.junit.DropwizardAppRule;
import io.dropwizard.util.DataSize;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.io.ByteArrayInputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import org.glassfish.jersey.client.ClientProperties;
import org.glassfish.jersey.client.RequestEntityProcessing;
import org.junit.ClassRule;
import org.junit.Test;

public class APIRequestSizeLimitTest {

  // differs from the default, to check that the setting is applied
  private static final int LIMIT = 2 * 1024;

  private static final String TOO_LARGE = "{\"code\":413,\"message\":\"Request body is too large.\"}";

  @ClassRule
  public static final DropwizardAppRule<LucilleAPIConfiguration> RULE = new DropwizardAppRule<>(
      APIApplication.class, ResourceHelpers.resourceFilePath("test-conf-auth-coverage.yml"),
      ConfigOverride.config("maxRequestBodySize", "2KiB"));

  private static final String BASIC =
      "Basic " + Base64.getEncoder().encodeToString("admin:password".getBytes());

  /** A JSON body of exactly the given size, which is also parseable as HOCON. */
  private static byte[] body(int size) {
    byte[] bytes = new byte[size];
    Arrays.fill(bytes, (byte) ' ');
    bytes[0] = '{';
    bytes[size - 1] = '}';
    return bytes;
  }

  private Response post(String path, String type, byte[] body, boolean chunked) {
    var request = RULE.client()
        .property(ClientProperties.READ_TIMEOUT, 30_000)
        .property(ClientProperties.REQUEST_ENTITY_PROCESSING,
            chunked ? RequestEntityProcessing.CHUNKED : RequestEntityProcessing.BUFFERED)
        .target(String.format("http://localhost:%d%s", RULE.getLocalPort(), path))
        .request()
        .header(HttpHeaders.AUTHORIZATION, BASIC);
    Object entity = chunked ? new ByteArrayInputStream(body) : body;
    return request.post(Entity.entity(entity, type));
  }

  private static void assertTooLarge(Response response) {
    assertEquals(413, response.getStatus());
    assertEquals(MediaType.APPLICATION_JSON_TYPE, response.getMediaType());
    assertEquals(TOO_LARGE, response.readEntity(String.class));
  }

  @Test
  public void testDefaultLimitIsOneMebibyte() {
    assertEquals(DataSize.mebibytes(1), new LucilleAPIConfiguration().getMaxRequestBodySize());
  }

  @Test
  public void testBodyAtLimitReachesTheEndpoint() {
    // 400 comes from config validation, so the body was read in full
    assertEquals(400, post("/v1/config", "application/hocon", body(LIMIT), false).getStatus());
    assertEquals(400, post("/v1/config", "application/hocon", body(LIMIT), true).getStatus());
  }

  @Test
  public void testBodyOverLimitWithContentLengthIsRejected() {
    assertTooLarge(post("/v1/config", "application/hocon", body(LIMIT + 1), false));
  }

  @Test
  public void testChunkedBodyOverLimitIsRejected() {
    assertTooLarge(post("/v1/config", "application/hocon", body(LIMIT + 1), true));
    assertTooLarge(post("/v1/config", MediaType.APPLICATION_JSON, body(LIMIT + 1), true));
    assertTooLarge(post("/v1/login", MediaType.APPLICATION_JSON, body(LIMIT + 1), true));
    assertTooLarge(post("/v1/run", MediaType.APPLICATION_JSON, body(LIMIT + 1), true));
  }

  @Test
  public void testContentLengthTooBigForAnIntIsRejected() throws IOException {
    try (Socket socket = new Socket("localhost", RULE.getLocalPort())) {
      socket.setSoTimeout(30_000);
      String headers = "POST /v1/config HTTP/1.1\r\n"
          + "Host: localhost\r\n"
          + "Authorization: " + BASIC + "\r\n"
          + "Content-Type: application/hocon\r\n"
          + "Content-Length: 3000000000\r\n"
          + "Connection: close\r\n\r\n";
      socket.getOutputStream().write(headers.getBytes(StandardCharsets.US_ASCII));
      socket.getOutputStream().flush();
      var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
      String status = reader.readLine();
      assertTrue(status, status.startsWith("HTTP/1.1 413"));
    }
  }
}
