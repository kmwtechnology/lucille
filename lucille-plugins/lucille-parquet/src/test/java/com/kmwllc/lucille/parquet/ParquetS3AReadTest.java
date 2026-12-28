package com.kmwllc.lucille.parquet;

import static org.junit.Assert.assertEquals;

import com.kmwllc.lucille.core.Document;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Reads a Parquet file over <code>s3a://</code> from a local HTTP stub that answers the handful of S3 requests S3A
 * makes for a listing and a ranged read.
 *
 * <p> S3A needs the AWS SDK on the classpath, and lucille-parquet hand-picks those jars rather than taking
 * hadoop-aws's all-services bundle (see its pom). Nothing else exercises that set, so an SDK or Hadoop upgrade that
 * dropped one would otherwise build and only fail at runtime. This test fails with a NoClassDefFoundError instead.
 */
public class ParquetS3AReadTest {

  private static final String BUCKET = "test-bucket";
  private static final String KEY = "data/example.parquet";
  private static final String ETAG = "7e1dc2a1c48c4f2db4a9f0e6a5c3b100";
  private static final String LAST_MODIFIED = "Thu, 01 Jan 2026 00:00:00 GMT";

  private HttpServer server;
  private byte[] fileBytes;

  @Before
  public void startStub() throws Exception {
    try (InputStream in = getClass().getClassLoader().getResourceAsStream("ParquetConnectorTest/parquet/example.parquet")) {
      fileBytes = in.readAllBytes();
    }

    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", this::handle);
    server.start();
  }

  @After
  public void stopStub() {
    server.stop(0);
  }

  @Test
  public void testReadParquetOverS3A() throws Exception {
    Configuration conf = stubConfiguration();
    List<Document> docs = new ArrayList<>();

    try (FileSystem fs = FileSystem.get(new URI("s3a://" + BUCKET), conf)) {
      RemoteIterator<LocatedFileStatus> statusIterator = fs.listFiles(new Path("s3a://" + BUCKET + "/data"), true);

      while (statusIterator.hasNext()) {
        LocatedFileStatus status = statusIterator.next();
        assertEquals(fileBytes.length, status.getLen());

        ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromStatus(status, conf));
        Iterator<Document> docIterator = new ParquetFileIterator(reader, "id", 0L, -1L);

        while (docIterator.hasNext()) {
          docs.add(docIterator.next());
        }
      }
    }

    assertEquals(6, docs.size());

    for (int i = 1; i <= docs.size(); i++) {
      assertEquals("" + i, docs.get(i - 1).getId());
    }
  }

  private Configuration stubConfiguration() {
    Configuration conf = new Configuration();

    conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
    conf.set("fs.s3a.endpoint", "http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort());
    // Without a region S3A asks EC2 instance metadata for one, which hangs outside AWS.
    conf.set("fs.s3a.endpoint.region", "us-east-1");
    conf.setBoolean("fs.s3a.connection.ssl.enabled", false);
    conf.setBoolean("fs.s3a.path.style.access", true);

    // Keep the stub's credential lookup off the machine's real AWS config.
    conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
    conf.set("fs.s3a.access.key", "stub-access-key");
    conf.set("fs.s3a.secret.key", "stub-secret-key");

    // Fail fast: the defaults retry an unexpected response for minutes.
    conf.setInt("fs.s3a.attempts.maximum", 1);
    conf.setInt("fs.s3a.retry.limit", 1);

    return conf;
  }

  private void handle(HttpExchange exchange) throws IOException {
    URI uri = exchange.getRequestURI();
    String query = uri.getQuery();

    // A listing: both the recursive listFiles and S3A's "is this a directory" probe land here.
    if (query != null && query.contains("list-type=2")) {
      respond(exchange, 200, listingXml().getBytes(StandardCharsets.UTF_8));
      return;
    }

    if (!uri.getPath().equals("/" + BUCKET + "/" + KEY)) {
      // S3A HEADs the directory path itself before listing it; 404 is the answer that makes it a directory.
      respond(exchange, 404, "<Error><Code>NoSuchKey</Code></Error>".getBytes(StandardCharsets.UTF_8));
      return;
    }

    exchange.getResponseHeaders().set("ETag", "\"" + ETAG + "\"");
    exchange.getResponseHeaders().set("Last-Modified", LAST_MODIFIED);
    exchange.getResponseHeaders().set("Accept-Ranges", "bytes");

    if (exchange.getRequestMethod().equals("HEAD")) {
      // HttpServer leaves Content-Length to the caller on a HEAD, and S3A needs it to size the object.
      exchange.getResponseHeaders().set("Content-Length", Integer.toString(fileBytes.length));
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
      return;
    }

    // Parquet reads the footer before anything else, so the ranged GET is the one that matters.
    String range = exchange.getRequestHeaders().getFirst("Range");

    if (range == null) {
      respond(exchange, 200, fileBytes);
      return;
    }

    String[] bounds = range.substring("bytes=".length()).split("-");
    int start = Integer.parseInt(bounds[0]);
    int end = bounds.length > 1 && !bounds[1].isEmpty() ? Integer.parseInt(bounds[1]) : fileBytes.length - 1;
    end = Math.min(end, fileBytes.length - 1);

    byte[] body = new byte[end - start + 1];
    System.arraycopy(fileBytes, start, body, 0, body.length);

    exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + fileBytes.length);
    respond(exchange, 206, body);
  }

  private void respond(HttpExchange exchange, int status, byte[] body) throws IOException {
    exchange.sendResponseHeaders(status, body.length);

    try (OutputStream out = exchange.getResponseBody()) {
      out.write(body);
    }
  }

  private String listingXml() {
    return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
        + "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
        + "<Name>" + BUCKET + "</Name>"
        + "<Prefix>data/</Prefix>"
        + "<KeyCount>1</KeyCount>"
        + "<MaxKeys>1000</MaxKeys>"
        + "<IsTruncated>false</IsTruncated>"
        + "<Contents>"
        + "<Key>" + KEY + "</Key>"
        + "<LastModified>2026-01-01T00:00:00.000Z</LastModified>"
        + "<ETag>&quot;" + ETAG + "&quot;</ETag>"
        + "<Size>" + fileBytes.length + "</Size>"
        + "<StorageClass>STANDARD</StorageClass>"
        + "</Contents>"
        + "</ListBucketResult>";
  }
}
