package com.kmwllc.lucille.connector.storageclient;

import static com.kmwllc.lucille.connector.FileConnector.ARCHIVE_FILE_SEPARATOR;
import static com.kmwllc.lucille.connector.FileConnector.CONTENT;
import static com.kmwllc.lucille.connector.FileConnector.FILE_PATH;
import static com.kmwllc.lucille.connector.FileConnector.GET_FILE_CONTENT;
import static com.kmwllc.lucille.connector.FileConnector.S3_ACCESS_KEY_ID;
import static com.kmwllc.lucille.connector.FileConnector.S3_ANONYMOUS;
import static com.kmwllc.lucille.connector.FileConnector.S3_REGION;
import static com.kmwllc.lucille.connector.FileConnector.S3_SECRET_ACCESS_KEY;
import static com.kmwllc.lucille.connector.FileConnector.SIZE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.core.filehandler.FileHandler;
import com.kmwllc.lucille.core.filehandler.JsonFileHandler;
import com.kmwllc.lucille.message.TestMessenger;
import com.kmwllc.lucille.util.LogUtils;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.apache.commons.codec.digest.DigestUtils;
import org.junit.Test;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Iterable;

public class S3StorageClientTest {

  S3Object obj1;
  S3Object obj2;
  S3Object obj3;
  S3Object obj4;

  @Test
  public void testShutdown() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);

    s3StorageClient.start();
    S3Client mockClient = mock(S3Client.class);
    s3StorageClient.setS3ClientForTesting(mockClient);
    s3StorageClient.stop();

    // verify that the s3 client is closed
    verify(mockClient, times(1)).close();
  }

  @Test
  public void testCustomizeClientBuilder() throws Exception {
    URI endpoint = URI.create("http://localhost:9000");
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "eu-west-1"));

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions) {
      @Override
      protected S3ClientBuilder customizeClientBuilder(S3ClientBuilder builder) {
        return builder.endpointOverride(endpoint);
      }
    };

    s3StorageClient.start();
    try {
      // the config's region is kept alongside the customization
      assertEquals(Region.EU_WEST_1, s3StorageClient.s3.serviceClientConfiguration().region());
      assertEquals(endpoint, s3StorageClient.s3.serviceClientConfiguration().endpointOverride().orElseThrow());
    } finally {
      s3StorageClient.stop();
    }
  }

  @Test
  public void testListingMetrics() throws Exception {
    SharedMetricRegistries.clear();
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));
    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    when(response.stream()).thenReturn(Stream.of(s3Page("a.txt"), s3Page("b.txt"), s3Page("c.txt")));
    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    TraversalParams params = new TraversalParams(ConfigFactory.parseMap(Map.of("fileOptions", Map.of(GET_FILE_CONTENT, false),
        "traversal", Map.of("listingMode", "hierarchical"))), URI.create("s3://bucket/"), "prefix-");
    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    assertEquals(3, messenger.getDocsSentForProcessing().size());
    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    assertEquals(3, metrics.timer("storageClient.s3.listTime").getCount());
    Histogram pages = metrics.histogram("storageClient.s3.pagesPerDirectory");
    assertEquals(1, pages.getCount());
    assertEquals(3, pages.getSnapshot().getMax());
  }

  @Test
  public void testListingMetricsCountOnlyConsumedPages() {
    SharedMetricRegistries.clear();
    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));
    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    AtomicInteger fetched = new AtomicInteger();
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    when(response.stream()).thenReturn(Stream.of(s3Page("a.txt"), s3Page("b.txt"), s3Page("c.txt")).peek(p -> fetched.incrementAndGet()));
    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    TraversalParams params = new TraversalParams(ConfigFactory.empty(), URI.create("s3://bucket/"), "prefix-");
    try (Stream<BaseStorageClient.ListingEntry> listing = s3StorageClient.listFlat("", params)) {
      assertTrue(listing.findFirst().isPresent());
    }

    // the listing stays lazy, so stopping early (maxDocuments) doesn't request the remaining pages
    assertEquals(1, fetched.get());
    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    assertEquals(1, metrics.timer("storageClient.s3.listTime").getCount());
    // one sample for a whole flat listing would skew the per-directory histogram
    assertEquals(0, metrics.histogram("storageClient.s3.pagesPerDirectory").getCount());
  }

  private static ListObjectsV2Response s3Page(String key) {
    return ListObjectsV2Response.builder()
        .contents(S3Object.builder().key(key).size(1L).lastModified(Instant.ofEpochMilli(1)).build())
        .build();
  }

  @Test
  public void testCreateFileReference() throws Exception {
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1"))) {
      @Override
      protected FileReference createFileReference(S3Object s3Obj, TraversalParams params) {
        return new S3FileReference(s3Obj, params) {
          @Override
          public Document asDoc(TraversalParams params) throws IOException {
            Document doc = super.asDoc(params);
            doc.setField("s3_key", getS3Object().key());
            return doc;
          }
        };
      }
    };

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response page = mock(ListObjectsV2Response.class);
    when(page.contents()).thenReturn(getMockedS3Objects());
    when(page.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(page));
    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    TraversalParams params = new TraversalParams(ConfigFactory.parseMap(Map.of("fileOptions", Map.of(GET_FILE_CONTENT, false))),
        URI.create("s3://bucket/"), "prefix-");
    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(4, documents.size());
    for (Document doc : documents) {
      assertEquals("s3://bucket/" + doc.getString("s3_key"), doc.getString(FILE_PATH));
    }
  }

  @Test
  public void testConfigValidation() {

    // valid: no properties specified
    new S3StorageClient(ConfigFactory.parseMap(Map.of()));

    // valid: region only
    new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));

    // valid: region + accessKeyId + secretAccessKey
    new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey")));

    // valid: accessKeyID + secretAccesKey
    new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_ACCESS_KEY_ID, "accessKey", S3_SECRET_ACCESS_KEY, "secretKey")));

    // valid: anonymous only
    new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_ANONYMOUS, true)));

    // valid: anonymous + region
    new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_ANONYMOUS, true, S3_REGION, "us-east-1")));

    // invalid: region + accessKeyId without secretAccessKey
    assertThrows(IllegalArgumentException.class,
        () -> new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey"))));

    // invalid: region + secretAccessKey without accessKeyId
    assertThrows(IllegalArgumentException.class,
        () -> new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_SECRET_ACCESS_KEY, "secretKey"))));

    // invalid: anonymous + accessKeyId + secretAccessKey
    assertThrows(IllegalArgumentException.class,
        () -> new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_ANONYMOUS, true, S3_ACCESS_KEY_ID, "accessKey",
            S3_SECRET_ACCESS_KEY, "secretKey"))));
  }

  @Test
  public void testPublishValidFiles() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(ConfigFactory.empty(), URI.create("s3://bucket/"), "prefix-");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedS3Objects());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    when(mockClient.getObjectAsBytes((GetObjectRequest) any()))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{1, 2, 3, 4}))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{5, 6, 7, 8}))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{9, 10, 11, 12}))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{13, 14, 15, 16}));

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();

    // all documents processed
    assertEquals(4, documents.size());
    Document doc1 = documents.get(0);
    assertTrue(doc1.getId().startsWith("prefix-"));
    assertEquals("s3://bucket/obj1", doc1.getString(FILE_PATH));
    assertEquals("1", doc1.getString(SIZE));
    assertArrayEquals(new byte[]{1, 2, 3, 4}, doc1.getBytes(CONTENT));

    Document doc2 = documents.get(1);
    assertTrue(doc2.getId().startsWith("prefix-"));
    assertEquals("s3://bucket/obj2", doc2.getString(FILE_PATH));
    assertEquals("2", doc2.getString(SIZE));
    assertArrayEquals(new byte[]{5, 6, 7, 8}, doc2.getBytes(CONTENT));

    Document doc3 = documents.get(2);
    assertTrue(doc3.getId().startsWith("prefix-"));
    assertEquals("s3://bucket/obj3", doc3.getString(FILE_PATH));
    assertEquals("3", doc3.getString(SIZE));
    assertArrayEquals(new byte[]{9, 10, 11, 12}, doc3.getBytes(CONTENT));

    Document doc4 = documents.get(3);
    assertTrue(doc4.getId().startsWith("prefix-"));
    assertEquals("s3://bucket/obj4", doc4.getString(FILE_PATH));
    assertEquals("4", doc4.getString(SIZE));
    assertArrayEquals(new byte[]{13, 14, 15, 16}, doc4.getBytes(CONTENT));
  }


  @Test
  public void testExcludes() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("excludes", List.of("obj3", "obj4"))
    ));
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "prefix-");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedS3ObjectsWithDirectory());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    when(mockClient.getObjectAsBytes((GetObjectRequest) any()))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{1, 2, 3, 4}))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{5, 6, 7, 8}))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{9, 10, 11, 12}))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{13, 14, 15, 16}));

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();
    // only obj1 processed, skipping over directory obj2, and obj3 and obj4 because of exclude regex
    assertEquals(1, documents.size());
    Document doc1 = documents.get(0);
    assertTrue(doc1.getId().startsWith("prefix-"));
    assertEquals("s3://bucket/obj1", doc1.getString(FILE_PATH));
    assertEquals("1", doc1.getString(SIZE));
    assertArrayEquals(new byte[]{1, 2, 3, 4}, doc1.getBytes(CONTENT));
  }

  // filter patterns match the whole object key, including its folder prefix, even though getName() is the leaf name
  @Test
  public void testExcludesMatchObjectKey() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("excludes", List.of("files/obj[34]")),
        "fileOptions", Map.of(GET_FILE_CONTENT, false)
    ));
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "prefix-");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedNestedS3Objects());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));
    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<String> paths = messenger.getDocsSentForProcessing().stream().map(doc -> doc.getString(FILE_PATH)).toList();
    assertEquals(List.of("s3://bucket/files/obj1", "s3://bucket/files/obj2"), paths);
  }

  @Test
  public void testSkipFileContent() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of(GET_FILE_CONTENT, false)
    ));
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "prefix-");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);

    obj1 = S3Object.builder().key("obj1").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    when(responseWithinStream.contents()).thenReturn(List.of(obj1));
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    when(mockClient.getObjectAsBytes((GetObjectRequest) any()))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{1, 2, 3, 4}));

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();

    // check that only one document published without file_content
    assertEquals(1, documents.size());
    assertNull(documents.get(0).getBytes(CONTENT));
  }

  @Test
  public void testPublishUsingFileHandler() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileHandlers", Map.of("json", Map.of())
    ));
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    // storage client with json file handler
    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);


    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedS3JsonObjects());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    try (MockedStatic<FileHandler> mockFileHandler = mockStatic(FileHandler.class)) {
      FileHandler jsonFileHandler = mock(JsonFileHandler.class);
      mockFileHandler.when(() -> FileHandler.createFromConfig(any())).thenReturn(Map.of("json", jsonFileHandler));

      TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "prefix-");

      s3StorageClient.initializeForTesting();
      s3StorageClient.traverse(publisher, params);
      // verify that the processFileAndPublish is only called for the json files
      ArgumentCaptor<String> fileNameCaptor = ArgumentCaptor.forClass(String.class);
      verify(jsonFileHandler, times(2)).processFileAndPublish(any(), any(), fileNameCaptor.capture());
      List<String> fileNames = fileNameCaptor.getAllValues();
      assertEquals("s3://bucket/obj1.json", fileNames.get(0));
      assertEquals("s3://bucket/obj2.json", fileNames.get(1));
    }

    s3StorageClient.stop();
  }

  @Test
  public void testPublishOnCompressedAndArchived() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of(
            "handleArchivedFiles", true,
            "handleCompressedFiles", true
        ),
        "fileHandlers", Map.of(
            "json", Map.of(),
            "csv", Map.of()
        )
    ));
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    // storage client with json file handler
    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedS3ObjectsWithCompressionAndArchive());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator(any(ListObjectsV2Request.class))).thenReturn(response);

    String folderPath = new File("src/test/resources/StorageClientTest/testCompressedAndArchived").getAbsolutePath();
    List<ResponseInputStream<GetObjectResponse>> mockedStreams = buildMockStreamList(folderPath);

    when(mockClient.getObject(any(GetObjectRequest.class)))
        .thenReturn(mockedStreams.get(0))
        .thenReturn(mockedStreams.get(1))
        .thenReturn(mockedStreams.get(2))
        .thenReturn(mockedStreams.get(3))
        .thenReturn(mockedStreams.get(4))
        .thenReturn(mockedStreams.get(5));

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(19, docs.size());

    // check documents published from jsonlCsvAndFolderWithFooTxt.tar
    Document doc1 = docs.get(0);
    assertEquals(DigestUtils.md5Hex(doc1.getString("file_path")) + "-1", doc1.getId());
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc1.getString("file_path"));
    Document doc2 = docs.get(1);
    assertEquals(DigestUtils.md5Hex(doc2.getString("file_path")) + "-2", doc2.getId());
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc2.getString("file_path"));
    Document doc3 = docs.get(2);
    assertEquals(DigestUtils.md5Hex(doc3.getString("file_path")) + "-3", doc3.getId());
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc3.getString("file_path"));
    Document doc4 = docs.get(3);
    assertEquals("2", doc4.getId());
    assertEquals("Gorgeous Woman Mug", doc4.getString("name"));
    Document doc5 = docs.get(4);
    assertEquals("3", doc5.getId());
    assertEquals("Awesome City Mug", doc5.getString("name"));
    Document doc6 = docs.get(5);
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "FolderWithFooTxt/foo.txt", doc6.getString(FILE_PATH));

    // check document published from hello.zip
    Document doc7 = docs.get(6);
    assertEquals("s3://bucket/hello.zip" + ARCHIVE_FILE_SEPARATOR + "hello", doc7.getString(FILE_PATH));
    // check documents published from textFiles.tar
    Document doc8 = docs.get(7);
    assertEquals("s3://bucket/textFiles.tar" + ARCHIVE_FILE_SEPARATOR + "helloWorld.txt", doc8.getString(FILE_PATH));
    Document doc9 = docs.get(8);
    assertEquals("s3://bucket/textFiles.tar" + ARCHIVE_FILE_SEPARATOR + "goodbye.txt", doc9.getString(FILE_PATH));
    // check documents published from jsonlCsvAndFolderWithFooTxt.tar.gz
    Document doc10 = docs.get(9);
    assertEquals(DigestUtils.md5Hex(doc10.getString("file_path")) + "-1", doc10.getId());
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc10.getString("file_path"));
    Document doc11 = docs.get(10);
    assertEquals(DigestUtils.md5Hex(doc11.getString("file_path")) + "-2", doc11.getId());
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc11.getString("file_path"));
    Document doc12 = docs.get(11);
    assertEquals(DigestUtils.md5Hex(doc12.getString("file_path")) + "-3", doc12.getId());
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc12.getString("file_path"));
    Document doc13 = docs.get(12);
    assertEquals("2", doc13.getId());
    assertEquals("Gorgeous Woman Mug", doc13.getString("name"));
    Document doc14 = docs.get(13);
    assertEquals("3", doc14.getId());
    assertEquals("Awesome City Mug", doc14.getString("name"));
    Document doc15 = docs.get(14);
    assertEquals("s3://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "FolderWithFooTxt/foo.txt", doc15.getString(FILE_PATH));
    // check document published from zippedFolder.zip
    Document doc16 = docs.get(15);
    assertEquals("s3://bucket/zippedFolder.zip" + ARCHIVE_FILE_SEPARATOR + "zippedFolder/foo.txt", doc16.getString(FILE_PATH));
    // check documents published from zipped.csv.zip
    Document doc17 = docs.get(16);
    assertEquals(DigestUtils.md5Hex(doc17.getString("file_path")) + "-1", doc17.getId());
    assertEquals("s3://bucket/zipped.csv.zip" + ARCHIVE_FILE_SEPARATOR + "zipped.csv", doc17.getString("file_path"));
    Document doc18 = docs.get(17);
    assertEquals(DigestUtils.md5Hex(doc18.getString("file_path")) + "-2", doc18.getId());
    assertEquals("s3://bucket/zipped.csv.zip" + ARCHIVE_FILE_SEPARATOR + "zipped.csv", doc18.getString("file_path"));
    Document doc19 = docs.get(18);
    assertEquals(DigestUtils.md5Hex(doc19.getString("file_path")) + "-3", doc19.getId());
    assertEquals("s3://bucket/zipped.csv.zip" + ARCHIVE_FILE_SEPARATOR + "zipped.csv", doc19.getString("file_path"));

    s3StorageClient.stop();
  }

  @Test
  public void testMovingFiles() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of(
            "moveToAfterProcessing", "s3://bucket/processed/",
            "moveToErrorFolder", "s3://bucket/error/"
        )
    ));
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    // simulate a proper s3StorageClient with valid files
    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/files/"), "");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);

    // making sure that the arguments made are correct
    when(mockClient.copyObject(any(CopyObjectRequest.class))).thenAnswer(invocationOnMock -> {
      CopyObjectRequest request = invocationOnMock.getArgument(0, CopyObjectRequest.class);

      // the source / dest bucket should always be just "bucket"
      assertEquals("bucket", request.sourceBucket());
      assertEquals("bucket", request.destinationBucket());

      String sourceKey = request.sourceKey();
      assertTrue(sourceKey.equals("files/obj1")
          || sourceKey.equals("files/obj2")
          || sourceKey.equals("files/obj3")
          || sourceKey.equals("files/obj4"));

      assertEquals("processed/" + sourceKey, request.destinationKey());

      return null;
    });

    // need to make sure a corresponding "delete" call is made, the "second half" of the move.
    when(mockClient.deleteObject(any(DeleteObjectRequest.class))).thenAnswer(invocationOnMock -> {
      DeleteObjectRequest request = invocationOnMock.getArgument(0, DeleteObjectRequest.class);

      assertEquals("bucket", request.bucket());

      String sourceKey = request.key();
      assertTrue(sourceKey.equals("files/obj1")
          || sourceKey.equals("files/obj2")
          || sourceKey.equals("files/obj3")
          || sourceKey.equals("files/obj4"));

      return null;
    });

    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedNestedS3Objects());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());

    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);
    s3StorageClient.stop();

    verify(mockClient, times(4)).copyObject(any(CopyObjectRequest.class));
    verify(mockClient, times(4)).deleteObject(any(DeleteObjectRequest.class));
    assertEquals(4, messenger.getDocsSentForProcessing().size());
  }

  // This test also lets us make sure we get the correct arguments when the "move to" is just the root of the bucket
  @Test
  public void testMovingFilesAcrossBuckets() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of("moveToAfterProcessing", "s3://processed/")
    ));

    // simulate a proper s3StorageClient with valid files
    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/files/"), "");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);

    when(mockClient.copyObject(any(CopyObjectRequest.class))).thenAnswer(invocationOnMock -> {
      CopyObjectRequest request = invocationOnMock.getArgument(0, CopyObjectRequest.class);

      // the source / dest bucket should always be just "bucket"
      assertEquals("bucket", request.sourceBucket());
      assertEquals("processed", request.destinationBucket());

      String sourceKey = request.sourceKey();
      assertTrue(sourceKey.equals("files/obj1")
          || sourceKey.equals("files/obj2")
          || sourceKey.equals("files/obj3")
          || sourceKey.equals("files/obj4"));

      // The root of the bucket --> no changes should be made... most worried about an extraneous "/" added to the
      // beginning of the key, perhaps.
      String destKey = request.destinationKey();
      assertTrue(destKey.equals("files/obj1")
          || destKey.equals("files/obj2")
          || destKey.equals("files/obj3")
          || destKey.equals("files/obj4"));

      return null;
    });

    when(mockClient.deleteObject(any(DeleteObjectRequest.class))).thenAnswer(invocationOnMock -> {
      DeleteObjectRequest request = invocationOnMock.getArgument(0, DeleteObjectRequest.class);

      assertEquals("bucket", request.bucket());

      String sourceKey = request.key();
      assertTrue(sourceKey.equals("files/obj1")
          || sourceKey.equals("files/obj2")
          || sourceKey.equals("files/obj3")
          || sourceKey.equals("files/obj4"));

      return null;
    });

    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedNestedS3Objects());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());

    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    s3StorageClient.stop();

    verify(mockClient, times(4)).copyObject(any(CopyObjectRequest.class));
    verify(mockClient, times(4)).deleteObject(any(DeleteObjectRequest.class));
    assertEquals(4, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testGetFileContentStream() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    S3StorageClient storageClient = new S3StorageClient(cloudOptions);
    URI testURI = new URI("s3://bucket/hello.txt");

    S3Client mockClient = mock(S3Client.class);

    // mocking the GetObjectRequest builder to ensure the URI is parsed correctly.
    try (MockedStatic<GetObjectRequest> mockedStaticRequest = mockStatic(GetObjectRequest.class)) {
      GetObjectRequest.Builder mockRequestBuilder = mock(GetObjectRequest.Builder.class);
      mockedStaticRequest.when(() -> GetObjectRequest.builder()).thenReturn(mockRequestBuilder);

      GetObjectRequest mockRequest = mock(GetObjectRequest.class);

      when(mockRequestBuilder.bucket("bucket")).thenReturn(mockRequestBuilder);
      when(mockRequestBuilder.key("hello.txt")).thenReturn(mockRequestBuilder);
      when(mockRequestBuilder.build()).thenReturn(mockRequest);

      InputStream stream = new ByteArrayInputStream("Hello there.".getBytes());
      ResponseInputStream mockStream = mock(ResponseInputStream.class);
      when(mockStream.readAllBytes()).thenAnswer(invocation -> stream.readAllBytes());

      when(mockClient.getObject(mockRequest)).thenReturn(mockStream);

      storageClient.initializeForTesting();
      storageClient.setS3ClientForTesting(mockClient);

      InputStream result = storageClient.getFileContentStream(testURI);

      assertEquals("Hello there.", new String(result.readAllBytes()));
    }
  }

  @Test
  public void testModificationCutoff() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        // only files modified in the last 2 hours
        "filterOptions", Map.of("lastModifiedCutoff", "2h")
    ));
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "prefix-");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response responseWithinStream = mock(ListObjectsV2Response.class);
    when(responseWithinStream.contents()).thenReturn(getMockedS3ObjectsWithCutoff());
    when(responseWithinStream.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(responseWithinStream));

    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);
    // 3 documents, each set with "Instant.now()" as modified time, are the ones returned
    assertEquals(3, publisher.numPublished());
  }

  @Test
  public void testPathsToSkip() throws Exception {
    /*
      s3://bucket/
      ├── file1.txt              (published)
      └── subdir/
          └── ...                (skipped)
    */
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("pathsToSkip", List.of("s3://bucket/subdir/"))
    ));

    pathsToSkipTesting(connectorConfig);
  }

  @Test
  public void testPathsToSkipNoTrailingSlash() throws Exception {
    /*
      s3://bucket/
      ├── file1.txt              (published)
      └── subdir/
          └── ...                (skipped)
    */
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("pathsToSkip", List.of("s3://bucket/subdir"))
    ));

    pathsToSkipTesting(connectorConfig);
  }

  @Test
  public void testIsAnonymousDefaultsToUsEast1() throws Exception {
    S3ClientBuilder builder = mock(S3ClientBuilder.class, Answers.RETURNS_SELF);

    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client.when(S3Client::builder).thenReturn(builder);
      new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_ANONYMOUS, true))).start();
    }

    // anonymous requests still need a region, and the default chain cannot supply one
    verify(builder, times(1)).region(Region.US_EAST_1);
    verify(builder, times(1)).credentialsProvider(isA(AnonymousCredentialsProvider.class));
  }

  private void pathsToSkipTesting(Config connectorConfig) throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1", S3_ACCESS_KEY_ID, "accessKey",
        S3_SECRET_ACCESS_KEY, "secretKey"));
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("s3://bucket/"), "");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);

    S3Object rootFile = S3Object.builder().key("file1.txt").lastModified(Instant.now()).size(10L).build();
    ListObjectsV2Response rootResponse = mock(ListObjectsV2Response.class);
    when(rootResponse.contents()).thenReturn(List.of(rootFile));
    when(rootResponse.commonPrefixes()).thenReturn(List.of(CommonPrefix.builder().prefix("subdir/").build()));

    ListObjectsV2Iterable rootIterable = mock(ListObjectsV2Iterable.class);
    when(rootIterable.stream()).thenReturn(Stream.of(rootResponse));

    when(mockClient.listObjectsV2Paginator(any(ListObjectsV2Request.class))).thenReturn(rootIterable);

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    // Only file1.txt published — subdir/ was skipped entirely
    assertEquals(1, messenger.getDocsSentForProcessing().size());
    assertEquals("s3://bucket/file1.txt", messenger.getDocsSentForProcessing().get(0).getString(FILE_PATH));

    // Capture the actual request(s) made and verify none used the skipped prefix
    ArgumentCaptor<ListObjectsV2Request> captor = ArgumentCaptor.forClass(ListObjectsV2Request.class);
    verify(mockClient, times(1)).listObjectsV2Paginator(captor.capture());
    assertEquals(1, captor.getAllValues().size());
    assertTrue(captor.getAllValues().stream().noneMatch(req -> "subdir/".equals(req.prefix())));
    // pruning needs the delimited listing
    assertEquals("/", captor.getValue().delimiter());
  }

  @Test
  public void testMaxKeysDefaultsTo1000() throws Exception {
    List<ListObjectsV2Request> requests = captureListRequests(ConfigFactory.empty());
    assertTrue(requests.stream().allMatch(req -> req.maxKeys() == 1000));
  }

  @Test
  public void testMaxKeysExplicitValue() throws Exception {
    List<ListObjectsV2Request> requests = captureListRequests(ConfigFactory.parseMap(Map.of("maxResultsPerPage", 250)));
    assertTrue(requests.stream().allMatch(req -> req.maxKeys() == 250));
  }

  @Test
  public void testFlatListingWithoutPathsToSkip() throws Exception {
    List<ListObjectsV2Request> requests = captureListRequests(ConfigFactory.empty());
    // one listing only: the common prefix in the response is not recursed into
    assertEquals(1, requests.size());
    assertNull(requests.get(0).delimiter());
    assertEquals("", requests.get(0).prefix());
  }

  @Test
  public void testFlatAndDelimitedListingPublishSameFiles() throws Exception {
    List<String> keys = List.of("root.txt", "a/", "a/one.txt", "a/b/", "a/b/two.txt", "a//double.txt", "/leading.txt",
        "dir/x.txt", "dir2/y.txt", "dirfile.txt");
    // a pathsToSkip entry that matches nothing forces the delimited traversal without pruning anything
    Config delimited = ConfigFactory.parseMap(Map.of("filterOptions", Map.of("pathsToSkip", List.of("s3://bucket/nothere/"))));

    for (String start : List.of("s3://bucket", "s3://bucket/", "s3://bucket/a", "s3://bucket/a/", "s3://bucket/a/b/",
        "s3://bucket/dir", "s3://bucket/dir/")) {
      Set<String> flatPaths = publishedPathsFromFakeBucket(keys, start, ConfigFactory.empty());
      Set<String> delimitedPaths = publishedPathsFromFakeBucket(keys, start, delimited);
      assertEquals(start, delimitedPaths, flatPaths);
    }

    assertEquals(Set.of("s3://bucket/root.txt", "s3://bucket/a/one.txt", "s3://bucket/a/b/two.txt", "s3://bucket/a//double.txt",
        "s3://bucket//leading.txt", "s3://bucket/dir/x.txt", "s3://bucket/dir2/y.txt", "s3://bucket/dirfile.txt"),
        publishedPathsFromFakeBucket(keys, "s3://bucket/", ConfigFactory.empty()));
    // the starting path is used as a raw key prefix, so a directory without a trailing slash also matches siblings
    // that share its name as a string prefix, in both listing modes
    assertEquals(Set.of("s3://bucket/dir/x.txt", "s3://bucket/dir2/y.txt", "s3://bucket/dirfile.txt"),
        publishedPathsFromFakeBucket(keys, "s3://bucket/dir", ConfigFactory.empty()));
    assertEquals(Set.of("s3://bucket/dir/x.txt"), publishedPathsFromFakeBucket(keys, "s3://bucket/dir/", ConfigFactory.empty()));
  }

  private List<ListObjectsV2Request> captureListRequests(Config extraCloudOptions) throws Exception {
    Config cloudOptions = extraCloudOptions.withFallback(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    S3StorageClient s3StorageClient = new S3StorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(ConfigFactory.empty(), URI.create("s3://bucket/"), "");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Response response = mock(ListObjectsV2Response.class);
    when(response.contents()).thenReturn(List.of());
    when(response.commonPrefixes()).thenReturn(List.of(CommonPrefix.builder().prefix("subdir/").build()));
    ListObjectsV2Iterable iterable = mock(ListObjectsV2Iterable.class);
    // a recursive listing of "subdir/" gets an empty page
    when(iterable.stream()).thenReturn(Stream.of(response), Stream.empty());
    when(mockClient.listObjectsV2Paginator(any(ListObjectsV2Request.class))).thenReturn(iterable);

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    ArgumentCaptor<ListObjectsV2Request> captor = ArgumentCaptor.forClass(ListObjectsV2Request.class);
    verify(mockClient, atLeastOnce()).listObjectsV2Paginator(captor.capture());
    return captor.getAllValues();
  }

  private static final List<String> NESTED_KEYS = List.of("1.txt", "a/2.txt", "a/x/3.txt", "b/4.txt", "b/y/5.txt", "c/6.txt");

  // Sibling listings wait for each other, so this only passes if they run at the same time.
  @Test
  public void testTraversalThreadsListDirectoriesInParallel() throws Exception {
    CyclicBarrier siblings = new CyclicBarrier(3);
    Set<String> delimiters = ConcurrentHashMap.newKeySet();
    S3Client mockClient = fakeBucket(NESTED_KEYS, request -> {
      delimiters.add(String.valueOf(request.delimiter()));
      if (Set.of("a/", "b/", "c/").contains(request.prefix())) {
        try {
          siblings.await(20, TimeUnit.SECONDS);
        } catch (Exception e) {
          throw new IllegalStateException("The sibling directories weren't listed at the same time.", e);
        }
      }
    });

    Set<String> published = publishedPathsFromClient(mockClient, "s3://bucket/", ConfigFactory.empty(), Map.of("threadsPerPath", 3));

    assertEquals(publishedPathsFromFakeBucket(NESTED_KEYS, "s3://bucket/", ConfigFactory.empty()), published);
    assertEquals(Set.of("/"), delimiters);
  }

  @Test
  public void testExplicitHierarchicalListing() throws Exception {
    Set<String> delimiters = ConcurrentHashMap.newKeySet();
    S3Client mockClient = fakeBucket(NESTED_KEYS, request -> delimiters.add(String.valueOf(request.delimiter())));

    assertEquals(6, publishedPathsFromClient(mockClient, "s3://bucket/", ConfigFactory.empty(), Map.of("listingMode", "hierarchical")).size());
    assertEquals(Set.of("/"), delimiters);
  }

  @Test
  public void testMaxDocuments() throws Exception {
    assertEquals(2, publishedPathsFromClient(fakeBucket(NESTED_KEYS, request -> { }), "s3://bucket/", ConfigFactory.empty(), Map.of("maxDocuments", 2)).size());
  }

  // a start directory in pathsToSkip used to be listed anyway
  @Test
  public void testPathsToSkipOnTheStartDirectory() throws Exception {
    Set<String> prefixes = ConcurrentHashMap.newKeySet();
    S3Client mockClient = fakeBucket(NESTED_KEYS, request -> prefixes.add(request.prefix()));
    Config skip = ConfigFactory.parseMap(Map.of("filterOptions", Map.of("pathsToSkip", List.of("s3://bucket/a/"))));

    assertEquals(Set.of(), publishedPathsFromClient(mockClient, "s3://bucket/a/", skip, Map.of()));
    assertEquals(Set.of(), prefixes);
  }

  private static S3Client fakeBucket(List<String> keys, Consumer<ListObjectsV2Request> onList) {
    S3Client mockClient = mock(S3Client.class);
    when(mockClient.listObjectsV2Paginator(any(ListObjectsV2Request.class)))
        .thenAnswer(inv -> new ListObjectsV2Iterable(mockClient, inv.getArgument(0)));
    when(mockClient.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(inv -> {
      onList.accept(inv.getArgument(0));
      return fakeListObjectsV2(keys, inv.getArgument(0));
    });
    return mockClient;
  }

  private Set<String> publishedPathsFromClient(S3Client mockClient, String start, Config connectorConfig, Map<String, Object> traversalSettings) throws Exception {
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    Config fullConnectorConfig = connectorConfig.withFallback(
        ConfigFactory.parseMap(Map.of("fileOptions", Map.of(GET_FILE_CONTENT, false), "traversal", traversalSettings)));

    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));
    s3StorageClient.setS3ClientForTesting(mockClient);
    s3StorageClient.initializeForTesting();
    TraversalParams params = new TraversalParams(fullConnectorConfig, URI.create(start), "");
    s3StorageClient.validateTraversal(params);
    s3StorageClient.traverse(publisher, params);

    Set<String> paths = new HashSet<>();
    messenger.getDocsSentForProcessing().forEach(doc -> paths.add(doc.getString(FILE_PATH)));
    assertEquals("duplicate publication from " + start, paths.size(), messenger.getDocsSentForProcessing().size());
    return paths;
  }

  // Traverses a fake bucket that applies S3's prefix and delimiter rules to the given keys.
  private Set<String> publishedPathsFromFakeBucket(List<String> keys, String start, Config connectorConfig) throws Exception {
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    Config fullConnectorConfig = connectorConfig.withFallback(
        ConfigFactory.parseMap(Map.of("fileOptions", Map.of(GET_FILE_CONTENT, false))));

    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.parseMap(Map.of(S3_REGION, "us-east-1")));
    TraversalParams params = new TraversalParams(fullConnectorConfig, URI.create(start), "");

    S3Client mockClient = mock(S3Client.class);
    s3StorageClient.setS3ClientForTesting(mockClient);
    when(mockClient.listObjectsV2Paginator(any(ListObjectsV2Request.class)))
        .thenAnswer(inv -> new ListObjectsV2Iterable(mockClient, inv.getArgument(0)));
    when(mockClient.listObjectsV2(any(ListObjectsV2Request.class)))
        .thenAnswer(inv -> fakeListObjectsV2(keys, inv.getArgument(0)));

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    Set<String> paths = new HashSet<>();
    messenger.getDocsSentForProcessing().forEach(doc -> paths.add(doc.getString(FILE_PATH)));
    assertEquals("duplicate publication from " + start, paths.size(), messenger.getDocsSentForProcessing().size());
    return paths;
  }

  private static ListObjectsV2Response fakeListObjectsV2(List<String> keys, ListObjectsV2Request request) {
    String prefix = request.prefix() == null ? "" : request.prefix();
    String delimiter = request.delimiter();
    List<S3Object> contents = new ArrayList<>();
    Set<String> commonPrefixes = new TreeSet<>();

    for (String key : keys) {
      if (!key.startsWith(prefix)) {
        continue;
      }
      int idx = delimiter == null ? -1 : key.indexOf(delimiter, prefix.length());
      if (idx >= 0) {
        commonPrefixes.add(key.substring(0, idx + delimiter.length()));
      } else {
        contents.add(S3Object.builder().key(key).lastModified(Instant.now()).size(1L).build());
      }
    }

    return ListObjectsV2Response.builder()
        .contents(contents)
        .commonPrefixes(commonPrefixes.stream().map(p -> CommonPrefix.builder().prefix(p).build()).toList())
        .isTruncated(false)
        .build();
  }

  private List<S3Object> getMockedS3Objects() throws Exception {
    obj1 = S3Object.builder().key("obj1").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    obj2 = S3Object.builder().key("obj2").lastModified(Instant.ofEpochMilli(2L)).size(2L).build();
    obj3 = S3Object.builder().key("obj3").lastModified(Instant.ofEpochMilli(3L)).size(3L).build();
    obj4 = S3Object.builder().key("obj4").lastModified(Instant.ofEpochMilli(4L)).size(4L).build();
    return List.of(obj1, obj2, obj3, obj4);
  }

  private List<S3Object> getMockedNestedS3Objects() throws Exception {
    obj1 = S3Object.builder().key("files/obj1").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    obj2 = S3Object.builder().key("files/obj2").lastModified(Instant.ofEpochMilli(2L)).size(2L).build();
    obj3 = S3Object.builder().key("files/obj3").lastModified(Instant.ofEpochMilli(3L)).size(3L).build();
    obj4 = S3Object.builder().key("files/obj4").lastModified(Instant.ofEpochMilli(4L)).size(4L).build();
    return List.of(obj1, obj2, obj3, obj4);
  }

  private List<S3Object> getMockedS3ObjectsWithDirectory() throws Exception {
    obj1 = S3Object.builder().key("obj1").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    // set obj2 as a directory
    obj2 = S3Object.builder().key("obj2/").lastModified(Instant.ofEpochMilli(2L)).size(2L).build();
    obj3 = S3Object.builder().key("obj3").lastModified(Instant.ofEpochMilli(3L)).size(3L).build();
    obj4 = S3Object.builder().key("obj4").lastModified(Instant.ofEpochMilli(4L)).size(4L).build();
    return List.of(obj1, obj2, obj3, obj4);
  }

  private List<S3Object> getMockedS3ObjectsWithCutoff() {
    obj1 = S3Object.builder().key("obj1").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    obj2 = S3Object.builder().key("obj2").lastModified(Instant.now()).size(2L).build();
    obj3 = S3Object.builder().key("obj3").lastModified(Instant.now()).size(3L).build();
    obj4 = S3Object.builder().key("obj4").lastModified(Instant.now()).size(4L).build();
    return List.of(obj1, obj2, obj3, obj4);
  }

  private List<S3Object> getMockedS3JsonObjects() throws Exception {
    obj1 = S3Object.builder().key("obj1.json").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    obj2 = S3Object.builder().key("obj2.json").lastModified(Instant.ofEpochMilli(2L)).size(2L).build();
    obj3 = S3Object.builder().key("obj3").lastModified(Instant.ofEpochMilli(3L)).size(3L).build();
    return List.of(obj1, obj2, obj3);
  }

  private List<S3Object> getMockedS3ObjectsWithCompressionAndArchive() throws Exception {
    obj1 = S3Object.builder().key("jsonlCsvAndFolderWithFooTxt.tar").lastModified(Instant.ofEpochMilli(1L)).size(1L).build();
    obj2 = S3Object.builder().key("hello.zip").lastModified(Instant.ofEpochMilli(2L)).size(2L).build();
    obj3 = S3Object.builder().key("textFiles.tar").lastModified(Instant.ofEpochMilli(3L)).size(3L).build();
    obj4 = S3Object.builder().key("jsonlCsvAndFolderWithFooTxt.tar.gz").lastModified(Instant.ofEpochMilli(4L)).size(4L).build();
    S3Object obj5 = S3Object.builder().key("zippedFolder.zip").lastModified(Instant.ofEpochMilli(5L)).size(5L).build();
    S3Object obj6 = S3Object.builder().key("zipped.csv.zip").lastModified(Instant.ofEpochMilli(6L)).size(6L).build();
    return List.of(obj1, obj2, obj3, obj4, obj5, obj6);
  }

  private static List<ResponseInputStream<GetObjectResponse>> buildMockStreamList(String folderPath) throws Exception {
    List<String> fileNames = List.of("jsonlCsvAndFolderWithFooTxt.tar", "hello.zip", "textFiles.tar", "jsonlCsvAndFolderWithFooTxt.tar.gz", "zippedFolder.zip", "zipped.csv.zip");
    List<ResponseInputStream<GetObjectResponse>> mockedStreams = new ArrayList<>();

    for (String fileName : fileNames) {
      File currentFile = new File(folderPath + "/" + fileName);
      BufferedInputStream fileStream = new BufferedInputStream(new FileInputStream(currentFile));
      ResponseInputStream<GetObjectResponse> mockedStream = mock(ResponseInputStream.class);
      when(mockedStream.read(any(byte[].class), anyInt(), anyInt())).thenAnswer(invocation -> fileStream.read(invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2)));
      mockedStreams.add(mockedStream);
    }

    return mockedStreams;
  }

  // A moveToAfterProcessing folder without a trailing '/' used to be joined to the key with no separator
  // (processeddata/a.csv).
  @Test
  public void testMoveFileFolderWithoutTrailingSlash() throws Exception {
    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.empty());
    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    s3StorageClient.initializeForTesting();

    for (String folder : List.of("s3://bucket/processed", "s3://bucket/processed/")) {
      s3StorageClient.moveFile(URI.create("s3://bucket/data/a.csv"), URI.create(folder));
    }
    s3StorageClient.moveFile(URI.create("s3://bucket/data/a.csv"), URI.create("s3://other"));

    org.mockito.ArgumentCaptor<CopyObjectRequest> captor = org.mockito.ArgumentCaptor.forClass(CopyObjectRequest.class);
    verify(mockClient, org.mockito.Mockito.times(3)).copyObject(captor.capture());
    assertEquals(List.of("processed/data/a.csv", "processed/data/a.csv", "data/a.csv"),
        captor.getAllValues().stream().map(CopyObjectRequest::destinationKey).toList());
    assertEquals("other", captor.getAllValues().get(2).destinationBucket());
  }

  // A bucket name may contain '_' (allowed in older buckets), which a hostname can't, so URIs are built from the authority.
  @Test
  public void testBucketNameWithUnderscore() throws Exception {
    TestMessenger messenger = new TestMessenger();
    PublisherImpl publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    S3StorageClient s3StorageClient = new S3StorageClient(ConfigFactory.empty());
    TraversalParams params = new TraversalParams(ConfigFactory.empty(), URI.create("s3://my_bucket/"), "");

    S3Client mockClient = mock(S3Client.class, RETURNS_DEEP_STUBS);
    s3StorageClient.setS3ClientForTesting(mockClient);
    ListObjectsV2Iterable response = mock(ListObjectsV2Iterable.class);
    ListObjectsV2Response page = mock(ListObjectsV2Response.class);
    when(page.contents()).thenReturn(List.of(
        S3Object.builder().key("folder/a b.txt").size(1L).lastModified(Instant.now()).build()));
    when(page.commonPrefixes()).thenReturn(List.of());
    when(response.stream()).thenReturn(Stream.of(page));
    when(mockClient.listObjectsV2Paginator((ListObjectsV2Request) any())).thenReturn(response);
    when(mockClient.getObjectAsBytes((GetObjectRequest) any()))
        .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{1}));

    s3StorageClient.initializeForTesting();
    s3StorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(1, documents.size());
    URI published = new URI(documents.get(0).getString(FILE_PATH));
    assertEquals("my_bucket", published.getAuthority());
    assertEquals("/folder/a b.txt", published.getPath());
  }
}
