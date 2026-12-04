package com.kmwllc.lucille.connector;

import static com.kmwllc.lucille.connector.FileConnector.FILE_PATH;
import static org.junit.Assert.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.kmwllc.lucille.connector.jdbc.DBTestHelper;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.io.FileUtils;
import java.nio.file.attribute.FileTime;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.kmwllc.lucille.connector.storageclient.LocalStorageClient;
import com.kmwllc.lucille.connector.storageclient.StorageClient;
import com.kmwllc.lucille.connector.storageclient.StorageClientTest;
import com.kmwllc.lucille.connector.storageclient.TraversalParams;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.ConnectorException;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueFactory;

public class FileConnectorTest {

  // per-class directory names, so test classes running in parallel forks never share one
  private static final String TEMP_DIR = "fileConnectorTest-temp";
  private static final String ERROR_DIR = "fileConnectorTest-error";
  private static final String SUCCESS_DIR = "fileConnectorTest-success";

  private static final Logger log = LoggerFactory.getLogger(FileConnectorTest.class);

  // On-disk H2 state database for the state tests. Kept out of the default ./state directory, which
  // FileConnectorStateManagerTest uses to test that default and may be running in another surefire fork.
  private static final File STATE_DIR = new File("fileConnectorTest-state");
  private static final String STATE_CONNECTION_STRING =
      "jdbc:h2:" + new File(STATE_DIR, "file-connector").getAbsolutePath();

  @Rule
  public final DBTestHelper dbHelper = new DBTestHelper("sm-db-test-start.sql");

  @Rule
  public final TemporaryFolder tempFolder = new TemporaryFolder();

  FileConnector connector;

  @After
  public void closeConnection() {
    if (connector != null) {
      connector.close();
    }
  }

  @Test
  public void testExecuteSuccessful() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/gcloudtraversal.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    try (MockedStatic<StorageClient> mockedStaticStorageClient = mockStatic(StorageClient.class)) {
      mockedStaticStorageClient.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient mockCloudClient = mock(StorageClient.class);
      mockedStaticStorageClient.when(() -> StorageClient.createClients(any()))
          .thenReturn(Map.of(
              "file", new LocalStorageClient(),
              "gs", mockCloudClient));

      Connector conn = new FileConnector(config);
      conn.execute(publisher);
      conn.close();
      verify(mockCloudClient, times(1)).start();
      verify(mockCloudClient, times(1)).traverse(any(Publisher.class), any(TraversalParams.class), eq(null));
      verify(mockCloudClient, times(1)).stop();
    }
  }

  @Test
  public void testExecuteSuccessfulExtraCloudConfig() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multipleCloud.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    try (MockedStatic<StorageClient> mockCloudStorageClient = mockStatic(StorageClient.class)) {
      mockCloudStorageClient.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient mockForGoogle = mock(StorageClient.class);
      StorageClient mockForAzure = mock(StorageClient.class);
      mockCloudStorageClient.when(() -> StorageClient.createClients(any()))
          .thenReturn(Map.of(
              "file", new LocalStorageClient(),
              "gs", mockForGoogle,
              "https", mockForAzure));

      Connector conn = new FileConnector(config);
      conn.execute(publisher);
      conn.close();
      verify(mockForGoogle, times(1)).start();
      verify(mockForGoogle, times(1)).traverse(any(Publisher.class), any(TraversalParams.class), eq(null));
      verify(mockForGoogle, times(1)).stop();

      // Azure will get started / shutdown, but not traversed
      verify(mockForAzure, times(1)).start();
      verify(mockForAzure, times(0)).traverse(any(Publisher.class), any(TraversalParams.class), eq(null));
      verify(mockForAzure, times(1)).stop();
    }
  }

  @Test
  public void testMissingServiceKeyRejectedBySpec() {
    Config config = ConfigFactory.parseMap(Map.of(
        "paths", List.of("gs://bucket/"),
        "gcp", Map.of()));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
  }

  @Test
  public void testInitFailed() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/gcloudtraversal.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    try (MockedStatic<StorageClient> mockedStaticStorageClient = mockStatic(StorageClient.class)) {
      mockedStaticStorageClient.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient mockCloudClient = mock(StorageClient.class);
      mockedStaticStorageClient.when(() -> StorageClient.createClients(any()))
          .thenReturn(Map.of(
              "file", new LocalStorageClient(),
              "gs", mockCloudClient));

      connector = new FileConnector(config);

      // nothing takes place if a client fails to initialize
      doThrow(new IOException("Failed to initialize client")).when(mockCloudClient).start();
      assertThrows(ConnectorException.class, () -> connector.execute(publisher));
    }
  }

  @Test
  public void testPublishFilesFailed() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/gcloudtraversal.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    try (MockedStatic<StorageClient> mockCloudStorageClient = mockStatic(StorageClient.class)) {
      mockCloudStorageClient.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient mockCloudClient = mock(StorageClient.class);
      mockCloudStorageClient.when(() -> StorageClient.createClients(any()))
          .thenReturn(Map.of(
              "file", new LocalStorageClient(),
              "gs", mockCloudClient));

      Connector conn = new FileConnector(config);
      // the try catch block in FileConnector will catch any Exception class and throw a ConnectorException
      doThrow(new IOException("Failed to publish files")).when(mockCloudClient).traverse(any(Publisher.class), any(TraversalParams.class), eq(null));
      assertThrows(ConnectorException.class, () -> conn.execute(publisher));
      conn.close();
      // verify that shutdown is called, even after a traversal fails
      verify(mockCloudClient, times(1)).stop();
    }
  }

  @Test
  public void testErrorDirectory() throws Exception {
    File tempDir = new File(TEMP_DIR);

    // copy faulty csv into temp directory
    File copy = new File("src/test/resources/FileConnectorTest/faulty.csv");
    org.apache.commons.io.FileUtils.copyFileToDirectory(copy, tempDir);

    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/faulty.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);

    // verify error directory is made
    File errorDir = new File(ERROR_DIR);
    File f = new File(ERROR_DIR + "/faulty.csv");

    try {
      // verify error directory is made
      assertTrue(errorDir.exists());
      // verify file is moved inside error directory
      assertTrue(f.exists());
    } finally {
      // delete all created folders and files and reset the FileHandlerManager
      f.delete();
      errorDir.delete();
      tempDir.delete();
    }
  }

  @Test
  public void testSuccessfulDirectory() throws Exception {
    File tempDir = new File(TEMP_DIR);

    // copy successful csv into temp directory
    File copy = new File("src/test/resources/FileConnectorTest/defaults.csv");
    org.apache.commons.io.FileUtils.copyFileToDirectory(copy, tempDir);

    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/success.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);

    // verify error directory is made
    File successDir = new File(SUCCESS_DIR);
    File f = new File(SUCCESS_DIR + "/defaults.csv");

    try {
      // verify error directory is made
      assertTrue(successDir.exists());
      // verify file is moved inside error directory
      assertTrue(f.exists());
    } finally {
      // delete all created folders and files and reset the FileHandlerManager
      f.delete();
      successDir.delete();
      tempDir.delete();
    }
  }

  @Test
  public void testExampleTraversal() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/example.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);
    List<Document> documentList = messenger.getDocsSentForProcessing();

    // assert that all documents have been processed
    Assert.assertEquals(16, documentList.size());
    
    // find docs by ID in an order-independent way
    Document doc1 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-a")).findAny().orElseThrow();
    assertEquals("Rustic Cows Mug", doc1.getString("name"));

    Document doc2 = documentList.stream().filter(d ->
        d.has(FILE_PATH) && d.getString(FILE_PATH).endsWith("helloWorld.txt.gz!helloWorld.txt")).findAny().orElseThrow();
    // we don't know second portion of the ID because it will be the MD5 hex of the absolute path of the zip entry which will be
    // different in different environments
    assertTrue(doc2.getId().startsWith("normal-"));

    Document doc3 = documentList.stream().filter(d ->
        d.has(FILE_PATH) && d.getString(FILE_PATH).endsWith("subDirWith2TxtFiles.zip!subDirWith2TxtFiles/first.txt")).findAny().orElseThrow();
    assertTrue(doc3.getId().startsWith("normal-"));

    assertEquals("First!", new String(doc3.getBytes("file_content")));

    Document doc4 = documentList.stream().filter(d ->
        d.has(FILE_PATH) && d.getString(FILE_PATH).endsWith("subDirWith2TxtFiles.zip!subDirWith2TxtFiles/second.txt")).findAny().orElseThrow();
    assertTrue(doc4.getId().startsWith("normal-"));
    assertEquals("Second!", new String(doc4.getBytes("file_content")));

    Document doc5 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-b")).findAny().orElseThrow();
    assertEquals("Gorgeous Woman Mug", doc5.getString("name"));

    Document doc6 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-c1")).findAny().orElseThrow();
    assertEquals("Awesome Night Mug", doc6.getString("name"));

    Document doc7 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-c2")).findAny().orElseThrow();
    assertEquals("Ergonomic Mountains Mug", doc7.getString("name"));

    Document doc8 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-c3")).findAny().orElseThrow();
    assertEquals("Refined Fog Mug", doc8.getString("name"));

    Document doc9 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-c4")).findAny().orElseThrow();
    assertEquals("Sleek Castle Mug", doc9.getString("name"));

    Document doc10 = documentList.stream().filter(d -> d.getId().equals("jsonHandled-c5")).findAny().orElseThrow();
    assertEquals("Small City Mug", doc10.getString("name"));

    Document doc11 = documentList.stream().filter(d ->
        d.has(FILE_PATH) && d.getString(FILE_PATH).endsWith("subdir/e.yaml")).findAny().orElseThrow();
    assertTrue(doc11.getId().startsWith("normal-"));

    Document doc12 = documentList.stream().filter(d -> d.has("file_path") &&
        d.getString("file_path").endsWith("subdirWith1csv1xml.tar.gz!subdirWith1csv1xml/default.csv") &&
        d.getId().equals("csvHandled-" + DigestUtils.md5Hex(d.getString("file_path")) + "-1")).findAny().orElseThrow();
    assertTrue(doc12.getString("file_path").endsWith("subdirWith1csv1xml.tar.gz!subdirWith1csv1xml/default.csv"));

    Document doc13 = documentList.stream().filter(d -> d.has("file_path") &&
        d.getString("file_path").endsWith("subdirWith1csv1xml.tar.gz!subdirWith1csv1xml/default.csv") &&
        d.getId().equals("csvHandled-" + DigestUtils.md5Hex(d.getString("file_path")) + "-2")).findAny().orElseThrow();
    assertTrue(doc13.getString("file_path").endsWith("subdirWith1csv1xml.tar.gz!subdirWith1csv1xml/default.csv"));

    Document doc14 = documentList.stream().filter(d -> d.has("file_path") &&
        d.getString("file_path").endsWith("subdirWith1csv1xml.tar.gz!subdirWith1csv1xml/default.csv") &&
        d.getId().equals("csvHandled-" + DigestUtils.md5Hex(d.getString("file_path")) + "-3")).findAny().orElseThrow();
    assertTrue(doc14.getString("file_path").endsWith("subdirWith1csv1xml.tar.gz!subdirWith1csv1xml/default.csv"));

    Document doc15 = documentList.stream().filter(d -> d.getId().equals("xmlHandled-1001")).findAny().orElseThrow();
    assertEquals("<staff>\n" +
        "        <id>1001</id>\n" +
        "        <name>daniel</name>\n" +
        "        <role>software engineer</role>\n" +
        "        <salary currency=\"USD\">3000</salary>\n" +
        "        <bio>I am from San Diego</bio>\n" +
        "    </staff>", doc15.getString("xml"));

    Document doc16 = documentList.stream().filter(d -> d.getId().equals("xmlHandled-1002")).findAny().orElseThrow();
    assertEquals("<staff>\n" +
        "        <id>1002</id>\n" +
        "        <name>brian</name>\n" +
        "        <role>admin</role>\n" +
        "        <salary currency=\"EUR\">8000</salary>\n" +
        "        <bio>I enjoy reading</bio>\n" +
        "    </staff>", doc16.getString("xml"));
  }

  @Test
  public void testMultiplePathsSameClient() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);
    List<Document> documentList = messenger.getDocsSentForProcessing();
    assertEquals(9, documentList.size());
  }

  @Test
  public void testMultiplePathsDifferentClients() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocalAndCloud.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    try (MockedStatic<StorageClient> mockStaticStorageClient = mockStatic(StorageClient.class)) {
      mockStaticStorageClient.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient s3StorageClient = mock(StorageClient.class);
      StorageClient googleStorageClient = mock(StorageClient.class);

      mockStaticStorageClient.when(() -> StorageClient.createClients(any()))
          .thenReturn(Map.of(
              "file", new LocalStorageClient(),
              "s3", s3StorageClient,
              "gs", googleStorageClient));

      doAnswer(invocationOnMock -> {
        publisher.publish(Document.create("a"));
        publisher.publish(Document.create("b"));
        publisher.publish(Document.create("c"));
        return null;
      }).when(s3StorageClient).traverse(any(), any(), any());

      doAnswer(invocationOnMock -> {
        publisher.publish(Document.create("d"));
        publisher.publish(Document.create("e"));
        publisher.publish(Document.create("f"));
        return null;
      }).when(googleStorageClient).traverse(any(), any(), any());

      connector = new FileConnector(config);
    }

    connector.execute(publisher);

    List<Document> documentList = messenger.getDocsSentForProcessing();
    assertEquals(9, documentList.size());
  }

  @Test
  public void testUnsupportedClientPath() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsSomeInvalid.conf");
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
    connector = new FileConnector(config);

    assertThrows(ConnectorException.class, () -> connector.execute(publisher));
  }

  @Test
  public void testPreventMultiplePathsAndMoveTo() throws Exception {
    Config config1 = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsMoveToProcessing.conf");
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(config1));

    Config config2 = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsMoveToError.conf");
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(config2));
  }

  @Test
  public void testIncrementalWithoutStateFailsFast() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/example.conf")
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage().contains("incremental"));
    assertTrue(e.getMessage().contains("requires state to be configured and enabled"));
  }

  @Test
  public void testUnknownPublishModeFailsFast() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/example.conf")
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("partial"));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage().contains("\"partial\""));
    assertTrue(e.getMessage().contains("incremental, full"));
  }

  @Test
  public void testLastPublishedCutoffWithoutStateFailsFast() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/example.conf")
        .withValue("filterOptions.lastPublishedCutoff", ConfigValueFactory.fromAnyRef("1h"));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage().contains("lastPublishedCutoff"));
    assertTrue(e.getMessage().contains("requires state to be configured and enabled"));
  }

  @Test
  public void testLastPublishedCutoffInFullModeFailsFast() {
    // full mode never consults lastPublishedCutoff, so configuring both is rejected rather than silently ignored,
    // whether full mode is explicit or the default
    Config explicitFull = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf")
        .withValue("filterOptions.lastPublishedCutoff", ConfigValueFactory.fromAnyRef("1h"))
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("full"));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(explicitFull));
    assertTrue(e.getMessage().contains("incremental"));

    Config defaultFull = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf")
        .withValue("filterOptions.lastPublishedCutoff", ConfigValueFactory.fromAnyRef("1h"));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(defaultFull));
  }

  @Test
  public void testLastPublishedCutoffWithIncrementalAndState() throws Exception {
    // the only combination in which the cutoff is applied, so construction succeeds
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf")
        .withValue("filterOptions.lastPublishedCutoff", ConfigValueFactory.fromAnyRef("1h"))
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"));
    new FileConnector(config);
  }

  @Test
  public void testCustomStorageClientClasses() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("name", "connector", "paths", List.of("s3://bucket/prefix/")))
        .withFallback(StorageClientTest.customClassesConfig())
        .withValue("storageClients.s3.endpointOverride", ConfigValueFactory.fromAnyRef("https://s3.example.internal"));
    connector = new FileConnector(config);

    // a class that doesn't implement StorageClient is rejected when the connector is built
    Config wrongType = config.withValue("storageClients.s3.class", ConfigValueFactory.fromAnyRef(String.class.getName()));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(wrongType));

    // the built-in block can't be given for a scheme in storageClients
    Config both = config.withValue("s3.region", ConfigValueFactory.fromAnyRef("us-east-1"));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(both));
    assertTrue(e.getMessage().contains("storageClients.s3 and s3"));

    // the built-in blocks no longer accept "class"
    Config builtInClass = ConfigFactory.parseMap(Map.of("name", "connector", "paths", List.of("s3://bucket/prefix/")))
        .withValue("s3.region", ConfigValueFactory.fromAnyRef("us-east-1"))
        .withValue("s3.class", ConfigValueFactory.fromAnyRef(StorageClientTest.CustomS3StorageClient.class.getName()));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(builtInClass));
  }

  @Test
  public void testAzureAllowedHosts() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("name", "connector",
            "paths", List.of("https://storage.example.internal/container/")))
        .withValue("azure.connectionString", ConfigValueFactory.fromAnyRef("connectionString"));

    // an https path on a host outside azure.allowedHosts fails at startup
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage().contains("https://storage.example.internal/container/"));
    assertTrue(e.getMessage().contains("azure.allowedHosts"));

    // and is accepted once its host is allowed
    connector = new FileConnector(config.withValue("azure.allowedHosts",
        ConfigValueFactory.fromIterable(List.of("storage.example.internal"))));
  }

  @Test
  public void testCustomSchemeStorageClient() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("name", "connector", "paths", List.of("mem://host/path/")))
        .withFallback(StorageClientTest.memoryClientConfig("mem"));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(1, docs.size());
    assertEquals("mem://host/path/", docs.get(0).getId());
    assertEquals("hello", docs.get(0).getString("content"));

    // the file scheme can't be configured in storageClients
    Config fileScheme = config.withFallback(StorageClientTest.memoryClientConfig("file"));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(fileScheme));

    // a built-in cloud scheme can, replacing the built-in client
    Config s3Config = ConfigFactory.parseMap(Map.of("name", "connector", "paths", List.of("s3://bucket/path/")))
        .withFallback(StorageClientTest.memoryClientConfig("s3"));
    messenger = new TestMessenger();
    publisher = new PublisherImpl(s3Config, messenger, "run1", "pipeline1");
    connector.close();
    connector = new FileConnector(s3Config);
    connector.execute(publisher);
    assertEquals("s3://bucket/path/", messenger.getDocsSentForProcessing().get(0).getId());
  }

  // There is a unit test for "traversalWithState" in FileConnectorStateManagerTest.java, which already had a database for testing.

  // Testing with an embedded H2 database that the connector creates on first use. Only the location is set
  // here; the default ./state location is covered by FileConnectorStateManagerTest.testEmbeddedCreationEmptyConfig.
  @Test
  public void testTraversalWithStateEmbedded() throws Exception {
    File dbFile = new File(STATE_DIR, "file-connector.mv.db");

    assertFalse(dbFile.exists());

    try {
      Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
          .withValue("state.connectionString", ConfigValueFactory.fromAnyRef(STATE_CONNECTION_STRING));
      TestMessenger messenger = new TestMessenger();
      Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
      Connector conn = new FileConnector(config);

      // the stateManager doesn't get initialized until execution begins.
      conn.execute(publisher);
      conn.close();

      // now the database file should exist.
      assertTrue(STATE_DIR.isDirectory());
      assertTrue(dbFile.isFile());

      assertEquals(18, messenger.getDocsSentForProcessing().size());

      messenger = new TestMessenger();
      publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

      conn.execute(publisher);
      conn.close();

      // default full mode republishes all docs on subsequent runs
      assertEquals(18, messenger.getDocsSentForProcessing().size());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  @Test
  public void testConcurrentTraversalsWithStateFailFast() throws Exception {
    File dbFile = new File(STATE_DIR, "file-connector.mv.db");

    assertFalse(dbFile.exists());

    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef(STATE_CONNECTION_STRING));

    try {
      TestMessenger messenger = new TestMessenger();
      Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
      Connector conn = new FileConnector(config);

      // the stateManager doesn't get initialized until execution begins, and isn't shut down until close().
      conn.execute(publisher);

      // a second connector on the same table fails while the first is still open
      TestMessenger messenger2 = new TestMessenger();
      Publisher publisher2 = new PublisherImpl(config, messenger2, "run", "pipeline1");
      Connector conn2 = new FileConnector(config);

      ConnectorException e = assertThrows(ConnectorException.class, () -> conn2.execute(publisher2));
      assertTrue(e.getCause().getMessage().contains("is in use by another run in this JVM"));
      conn2.close();
      assertEquals(0, messenger2.getDocsSentForProcessing().size());

      conn.close();
      assertEquals(18, messenger.getDocsSentForProcessing().size());

      // once the first connector is closed, the table can be used again
      TestMessenger messenger3 = new TestMessenger();
      Publisher publisher3 = new PublisherImpl(config, messenger3, "run", "pipeline1");
      Connector conn3 = new FileConnector(config);

      conn3.execute(publisher3);
      conn3.close();
      assertEquals(18, messenger3.getDocsSentForProcessing().size());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  @Test
  public void testLocalTraversal_DirWithSpacesAndSpecials_FromConf() throws Exception {
    Config cfg = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/specialsLocal.conf").resolve();

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(cfg, messenger, "run", "pipeline1");
    connector = new FileConnector(cfg);

    connector.execute(publisher);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(3, docs.size());

    boolean sawText1 = docs.stream().anyMatch(d -> d.getString(FILE_PATH).endsWith("/directory%20with%20spaces/text%201.txt"));
    boolean sawWeird = docs.stream().anyMatch(d -> d.getString(FILE_PATH).endsWith("/directory%20with%20spaces/name(with)@special%20chars.txt"));
    boolean sawNormal = docs.stream().anyMatch(d -> d.getString(FILE_PATH).endsWith("/directory%20with%20spaces/normal.txt"));

    assertTrue(sawText1);
    assertTrue(sawWeird);
    assertTrue(sawNormal);
  }

  @Test(expected = IllegalArgumentException.class)
  // Constructing a FileConnector with sendTombstones=true and publishMode=full must throw.
  public void testSendTombstonesRequiresIncrementalMode() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf")
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("full"))
        .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"));
    new FileConnector(config);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testSendTombstonesRequiresPublishMode() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf")
        .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"));
    new FileConnector(config);
  }

  @Test
  public void testSendTombstonesFalseDoesNotRequireIncrementalMode() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf")
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("full"))
        .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("false"));
    new FileConnector(config);
  }

  // Verifies that a second incremental run with no file changes produces zero docs and zero tombstones.
  @Test
  public void testTraversalWithStateAndMultiplePathsIncremental() throws Exception {
    // For each archive that passes the encountered step but fails includeFile, markAllEntriesEncountered is called so their DB
    // entries are flagged as seen. Without this, every archive entry would appear expired and generate a tombstone despite the
    // files still existing.
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf")
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
        .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    Connector conn = new FileConnector(config);
    conn.execute(publisher);
    conn.close();

    assertEquals(21, messenger.getDocsSentForProcessing().size());

    messenger = new TestMessenger();
    publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    // Second run: nothing changed, so nothing is republished and no tombstones are generated.
    conn.execute(publisher);
    conn.close();
    List<Document> secondRunDocs = messenger.getDocsSentForProcessing();
    long tombstoneCount = secondRunDocs.stream()
        .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
        .count();
    assertEquals(0, secondRunDocs.size());
    assertEquals(0, tombstoneCount);
  }

  // Verifies that a traversal with a state db and using multiple paths behaves as expected with full mode.
  @Test
  public void testTraversalWithStateAndMultiplePaths() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf");

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    Connector conn = new FileConnector(config);
    conn.execute(publisher);
    conn.close();
    assertEquals(21, messenger.getDocsSentForProcessing().size());

    // second run in default full mode republishes everything.
    messenger = new TestMessenger();
    publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    conn.execute(publisher);
    conn.close();
    assertEquals(21, messenger.getDocsSentForProcessing().size());
  }

  // Verifies that full mode does not emit tombstones even when a previously tracked path disappears between runs.
  @Test
  public void testTraversalWithPathRemovedFullModeDoesNotPublishTombstones() throws Exception {
    // Run 1 uses stateMultiplePaths.conf (example/ + defaults.csv = 21 docs). Run 2 uses state.conf
    // (example/ only). defaults.csv is now encountered=false in the DB, but since neither config
    // sets sendTombstones, no tombstone is generated. Run 2 publishes 18 docs (example/ in full mode).
    Config configWithTwoPaths = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf");
    Config configSinglePath = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/state.conf");

    TestMessenger messenger1 = new TestMessenger();
    Publisher publisher1 = new PublisherImpl(configWithTwoPaths, messenger1, "run", "pipeline1");
    Connector conn = new FileConnector(configWithTwoPaths);
    conn.execute(publisher1);
    conn.close();
    assertEquals(21, messenger1.getDocsSentForProcessing().size());

    TestMessenger messenger2 = new TestMessenger();
    Publisher publisher2 = new PublisherImpl(configSinglePath, messenger2, "run", "pipeline1");
    conn = new FileConnector(configSinglePath);
    conn.execute(publisher2);
    conn.close();

    List<Document> secondRunDocs = messenger2.getDocsSentForProcessing();
    long tombstoneCount = secondRunDocs.stream()
        .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
        .count();
    assertEquals(18, secondRunDocs.size());
    assertEquals(0, tombstoneCount);
  }

  // Verifies that when sendTombstones is false, deleting a file between runs does not produce tombstones.
  @Test
  public void testTraversalWithIncrementalTombstonesOff() throws Exception {
    // Creates a temp directory with three files, deletes one, and confirms
    // zero docs on the second run (no tombstone for the deleted file, no republish for unchanged files).
    File tempDir = new File("temp-tombstones-off");
    assertFalse(tempDir.exists());
    tempDir.mkdir();

    File file1 = new File(tempDir, "file1.txt");
    File file2 = new File(tempDir, "file2.txt");
    File file3 = new File(tempDir, "file3.txt");

    Files.writeString(file1.toPath(), "Content 1");
    Files.writeString(file2.toPath(), "Content 2");
    Files.writeString(file3.toPath(), "Content 3");

    try {
      Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf")
          .withValue("paths", ConfigValueFactory.fromIterable(List.of(tempDir.toURI().toString())))
          .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
          .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("false"));

      TestMessenger messenger1 = new TestMessenger();
      Publisher publisher1 = new PublisherImpl(config, messenger1, "run1", "pipeline1");
      Connector conn = new FileConnector(config);

      // First run: all 3 files published
      conn.execute(publisher1);
      conn.close();
      assertEquals(3, messenger1.getDocsSentForProcessing().size());

      // Delete file2 between runs
      Files.delete(file2.toPath());

      // Second run: file2 was deleted, but sendTombstones is false so no tombstone should be published
      // file1 and file3 are unchanged, so they are not republished either
      TestMessenger messenger2 = new TestMessenger();
      Publisher publisher2 = new PublisherImpl(config, messenger2, "run2", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher2);
      conn.close();

      List<Document> secondRunDocs = messenger2.getDocsSentForProcessing();
      assertEquals(0, secondRunDocs.size());
    } finally {
      FileUtils.deleteDirectory(tempDir);
    }
  }

  // state { enabled: false } turns state off, so options that need state fail at startup instead of being ignored
  @Test
  public void testDisabledStateRejectsOptionsThatNeedState() {
    Config base = ConfigFactory.parseMap(Map.of("name", "file-connector", "pipeline", "pipeline1",
        "paths", List.of("src/test/resources/FileConnectorTest/example"),
        "state", Map.of("enabled", false),
        "filterOptions", Map.of("publishMode", "incremental")));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(base));
    assertTrue(e.getMessage().contains("enabled"));

    Config cutoff = base.withValue("filterOptions.lastPublishedCutoff", ConfigValueFactory.fromAnyRef("1h"));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(cutoff));
  }

  // Every fileHandlers block, and the other traversal options, are validated at startup, even for an extension that no
  // file in the traversal has.
  @Test
  public void testTraversalOptionsValidatedAtStartup() {
    Config base = ConfigFactory.parseMap(Map.of("name", "file-connector", "pipeline", "pipeline1",
        "paths", List.of("src/test/resources/FileConnectorTest/example")));

    // the xml handler requires xmlRootPath
    Config badHandler = base.withValue("fileHandlers.xml", ConfigValueFactory.fromMap(Map.of("xmlIdPath", "/id")));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(badHandler));

    Config unknownClass = base.withValue("fileHandlers.foo", ConfigValueFactory.fromMap(Map.of("class", "com.example.NoSuchHandler")));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(unknownClass));

    Config badMaxSize = base.withValue("fileOptions.maxSizeBytes", ConfigValueFactory.fromAnyRef(0));
    assertThrows(IllegalArgumentException.class, () -> new FileConnector(badMaxSize));
  }

  // Extensions are matched without regard to case: DATA.CSV goes through the csv handler and backup.ZIP is unpacked.
  @Test
  public void testUpperCaseExtensions() throws Exception {
    File root = tempFolder.newFolder("upper");
    Files.writeString(new File(root, "DATA.CSV").toPath(), "id,name\n1,a\n2,b\n");
    try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(new File(root, "backup.ZIP").toPath()))) {
      zip.putNextEntry(new ZipEntry("inner.txt"));
      zip.write("inner".getBytes());
    }

    Config config = ConfigFactory.parseMap(Map.of("name", "file-connector", "pipeline", "pipeline1",
        "paths", List.of(root.getPath()),
        "fileOptions", Map.of("handleArchivedFiles", true),
        "fileHandlers", Map.of("CSV", Map.of())));

    TestMessenger messenger = new TestMessenger();
    Connector conn = new FileConnector(config);
    conn.execute(new PublisherImpl(config, messenger, "run", "pipeline1"));
    conn.close();

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(3, docs.size());
    assertEquals(2, docs.stream().filter(doc -> doc.has("csvLineNumber")).count());
    // CSV row docs carry no file_path, so the check must be null-safe and not depend on traversal order
    assertTrue(docs.stream().map(doc -> doc.getString(FILE_PATH)).anyMatch(path -> path != null && path.endsWith("backup.ZIP!inner.txt")));
  }

  @Test
  public void testSameNamedCsvFilesInDifferentFoldersGetUniqueIds() throws Exception {
    File root = tempFolder.newFolder("sameName");
    File a = new File(root, "a");
    File b = new File(root, "b");
    assertTrue(a.mkdir() && b.mkdir());
    Files.writeString(new File(a, "data.csv").toPath(), "name\nx\ny\n");
    Files.writeString(new File(b, "data.csv").toPath(), "name\nx\ny\n");

    Config config = ConfigFactory.parseMap(Map.of("name", "file-connector", "pipeline", "pipeline1",
        "paths", List.of(root.getPath()),
        "fileHandlers", Map.of("csv", Map.of())));

    TestMessenger messenger = new TestMessenger();
    Connector conn = new FileConnector(config);
    conn.execute(new PublisherImpl(config, messenger, "run", "pipeline1"));
    conn.close();

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(4, docs.size());
    assertEquals(4, docs.stream().map(Document::getId).distinct().count());
  }

  // A move folder the traversal would visit is rejected at startup, since moved files would be published again.
  @Test
  public void testMoveTargetInsideTraversedPathRejected() throws Exception {
    File root = tempFolder.newFolder("incoming");
    Config local = ConfigFactory.parseMap(Map.of("name", "file-connector", "pipeline", "pipeline1",
        "paths", List.of(root.getPath())));

    for (String option : List.of("moveToAfterProcessing", "moveToErrorFolder")) {
      Config inside = local.withValue("fileOptions." + option, ConfigValueFactory.fromAnyRef(new File(root, "done").getPath()));
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(inside));
      assertTrue(e.getMessage().contains(option));

      Config outside = local.withValue("fileOptions." + option,
          ConfigValueFactory.fromAnyRef(new File(tempFolder.getRoot(), "done").getPath()));
      new FileConnector(outside).close();
    }

    Config s3 = ConfigFactory.parseMap(Map.of("name", "file-connector", "pipeline", "pipeline1",
        "paths", List.of("s3://b/incoming"), "s3", Map.of("region", "us-east-1")));
    // a raw prefix: s3://b/incoming also lists incoming-done/
    for (String inside : List.of("s3://b/incoming/done/", "s3://b/incoming-done/")) {
      Config config = s3.withValue("fileOptions.moveToAfterProcessing", ConfigValueFactory.fromAnyRef(inside));
      assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    }
    new FileConnector(s3.withValue("fileOptions.moveToAfterProcessing", ConfigValueFactory.fromAnyRef("s3://b/done/"))).close();
    new FileConnector(s3.withValue("fileOptions.moveToAfterProcessing", ConfigValueFactory.fromAnyRef("s3://other/incoming/"))).close();

    // The folder itself is outside the path, but the moved key isn't: s3://b/incoming lands a file at
    // incoming/incoming/a.csv, and s3://b lands it on its own key.
    Config slashed = s3.withValue("paths", ConfigValueFactory.fromIterable(List.of("s3://b/incoming/")));
    for (String landsInside : List.of("s3://b/incoming", "s3://b", "s3://b/")) {
      for (String option : List.of("moveToAfterProcessing", "moveToErrorFolder")) {
        Config config = slashed.withValue("fileOptions." + option, ConfigValueFactory.fromAnyRef(landsInside));
        assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
      }
    }
    new FileConnector(slashed.withValue("fileOptions.moveToAfterProcessing", ConfigValueFactory.fromAnyRef("s3://b/done"))).close();
  }

  // Cloud paths are raw key prefixes: s3://b/logs also traverses s3://b/logs-old, so concurrent traversal of the two is
  // rejected. With trailing slashes they are separate folders.
  @Test
  public void testOverlappingCloudPrefixesRejectedForConcurrentTraversal() throws Exception {
    Config base = ConfigFactory.parseMap(Map.of(
        "name", "file-connector", "pipeline", "pipeline1", "traversal", Map.of("maxConcurrentPaths", 2),
        "s3", Map.of("region", "us-east-1")));

    Config overlapping = base.withValue("paths", ConfigValueFactory.fromIterable(List.of("s3://b/logs", "s3://b/logs-old")));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(overlapping));
    assertTrue(e.getMessage().contains("overlapping"));

    Config separate = base.withValue("paths", ConfigValueFactory.fromIterable(List.of("s3://b/logs/", "s3://b/logs-old/")));
    new FileConnector(separate).close();
  }

  // A root that is missing on one run (e.g. an unmounted share) fails that run without publishing tombstones or deleting
  // state, so the next run sees the files as unchanged rather than re-publishing them.
  @Test
  public void testMissingRootDoesNotTombstoneOrDeleteState() throws Exception {
    File root = tempFolder.newFolder("mount");
    File unmounted = new File(tempFolder.getRoot(), "unmounted");
    Files.writeString(new File(root, "file1.txt").toPath(), "Content 1");
    Files.writeString(new File(root, "file2.txt").toPath(), "Content 2");

    try {
      Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
          .withValue("paths", ConfigValueFactory.fromIterable(List.of(root.toURI().toString())))
          .withValue("state.connectionString", ConfigValueFactory.fromAnyRef(STATE_CONNECTION_STRING))
          .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
          .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"));

      TestMessenger messenger1 = new TestMessenger();
      Connector conn = new FileConnector(config);
      conn.execute(new PublisherImpl(config, messenger1, "run1", "pipeline1"));
      conn.close();
      assertEquals(2, messenger1.getDocsSentForProcessing().size());

      // the share is unmounted for the second run
      assertTrue(root.renameTo(unmounted));
      TestMessenger messenger2 = new TestMessenger();
      Connector failingConn = new FileConnector(config);
      assertThrows(ConnectorException.class, () -> failingConn.execute(new PublisherImpl(config, messenger2, "run2", "pipeline1")));
      failingConn.close();
      assertEquals(0, messenger2.getDocsSentForProcessing().size());

      // remounted: nothing changed, so nothing is published and nothing is tombstoned
      assertTrue(unmounted.renameTo(root));
      TestMessenger messenger3 = new TestMessenger();
      conn = new FileConnector(config);
      conn.execute(new PublisherImpl(config, messenger3, "run3", "pipeline1"));
      conn.close();
      assertEquals(0, messenger3.getDocsSentForProcessing().size());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // A root that exists but lists nothing (e.g. emptied by a failed sync) fails the run like a missing one, and a real
  // deletion afterwards is still tombstoned.
  @Test
  public void testEmptyRootDoesNotTombstoneOrDeleteState() throws Exception {
    File root = tempFolder.newFolder("emptied");
    File aside = tempFolder.newFolder("aside");
    Files.writeString(new File(root, "file1.txt").toPath(), "Content 1");
    Files.writeString(new File(root, "file2.txt").toPath(), "Content 2");

    try {
      Config config = tombstoneConfig(root);
      assertEquals(2, runOnce(config, new TestMessenger()).size());

      // renaming keeps the modification times, so the files look unchanged when they come back
      for (String name : List.of("file1.txt", "file2.txt")) {
        assertTrue(new File(root, name).renameTo(new File(aside, name)));
      }
      TestMessenger emptyRun = new TestMessenger();
      ConnectorException e = assertThrows(ConnectorException.class, () -> runOnce(config, emptyRun));
      assertTrue(e.getMessage(), e.getMessage().contains("found no files"));
      assertEquals(0, emptyRun.getDocsSentForProcessing().size());

      for (String name : List.of("file1.txt", "file2.txt")) {
        assertTrue(new File(aside, name).renameTo(new File(root, name)));
      }
      assertEquals(0, runOnce(config, new TestMessenger()).size());

      Files.delete(new File(root, "file2.txt").toPath());
      List<Document> tombstones = runOnce(config, new TestMessenger());
      assertEquals(1, tombstones.size());
      assertTrue(tombstones.get(0).getBoolean(FileConnector.EXPIRED));
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // walkFileTree doesn't follow a symlinked root, so the traversal would see only the link itself
  @Test
  public void testSymlinkedRootDoesNotTombstoneOrDeleteState() throws Exception {
    File root = tempFolder.newFolder("target");
    Files.writeString(new File(root, "file1.txt").toPath(), "Content 1");
    Files.writeString(new File(root, "file2.txt").toPath(), "Content 2");
    java.nio.file.Path link = new File(tempFolder.getRoot(), "link").toPath();
    try {
      Files.createSymbolicLink(link, root.toPath());
    } catch (UnsupportedOperationException | IOException e) {
      Assume.assumeNoException("symlinks aren't available here", e);
    }

    try {
      Config config = tombstoneConfig(root);
      assertEquals(2, runOnce(config, new TestMessenger()).size());

      Config linkConfig = tombstoneConfig(link.toFile());
      TestMessenger linkRun = new TestMessenger();
      ConnectorException e = assertThrows(ConnectorException.class, () -> runOnce(linkConfig, linkRun));
      assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains("symbolic link"));
      assertEquals(0, linkRun.getDocsSentForProcessing().size());

      assertEquals(0, runOnce(config, new TestMessenger()).size());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // only a link to a directory is rejected; a link to a file is read through the link
  @Test
  public void testSymlinkToFileRootIsPublished() throws Exception {
    File target = tempFolder.newFile("target.txt");
    Files.writeString(target.toPath(), "Content");
    java.nio.file.Path link = new File(tempFolder.getRoot(), "link.txt").toPath();
    try {
      Files.createSymbolicLink(link, target.toPath());
    } catch (UnsupportedOperationException | IOException e) {
      Assume.assumeNoException("symlinks aren't available here", e);
    }

    try {
      List<Document> docs = runOnce(tombstoneConfig(link.toFile()), new TestMessenger());
      assertEquals(1, docs.size());
      assertEquals("Content", new String(docs.get(0).getBytes(FileConnector.CONTENT)));
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // with moveToAfterProcessing, an empty path is the normal state between runs, not a sign of a wrong path
  @Test
  public void testEmptyDropFolderWithStateSucceeds() throws Exception {
    File inbox = tempFolder.newFolder("inbox");
    File done = tempFolder.newFolder("done");
    Files.writeString(new File(inbox, "a.txt").toPath(), "a");

    try {
      Config config = tombstoneConfig(inbox)
          .withValue("fileOptions.moveToAfterProcessing", ConfigValueFactory.fromAnyRef(done.toURI().toString()));

      assertEquals(1, runOnce(config, new TestMessenger()).size());
      assertTrue(new File(done, "a.txt").exists());

      // the inbox is now empty, and the run still succeeds
      runOnce(config, new TestMessenger());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  @Test
  public void testEmptyPathsWithStateFails() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
        .withValue("paths", ConfigValueFactory.fromIterable(List.of()))
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:emptyPathsState"));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("paths can't be empty when state is enabled"));
  }

  // a cloud prefix that matches nothing (a typo, the wrong bucket) lists without error, so only the count catches it
  @Test
  public void testCloudPathThatListsNothingDoesNotTombstone() throws Exception {
    List<String> keys = List.of("dir0/file0.txt", "dir1/file1.txt", "dir1/file2.txt");
    List<String> paths = List.of("tree://bucket/");

    for (Map<String, Object> settings : List.of(Map.<String, Object>of(), Map.<String, Object>of("threadsPerPath", 4))) {
      String database = "listsNothing" + settings.size();
      assertEquals(3, publishedDocuments(treeStateConfig(keys, paths, settings, database)).size());

      ConnectorException e = assertThrows(ConnectorException.class,
          () -> publishedDocuments(treeStateConfig(List.of(), paths, settings, database)));
      assertTrue(e.getMessage(), e.getMessage().contains("found no files"));

      // state was kept: nothing is republished or tombstoned
      assertEquals(List.of(), publishedDocuments(treeStateConfig(keys, paths, settings, database)));
    }
  }

  // An archive entry whose name is not a valid URI (here, it contains a space) is tombstoned like any other file once the
  // archive is deleted. It used to make listing the expired files throw, and every tombstone of that run was then lost.
  @Test
  public void testArchiveEntryWithSpaceIsTombstoned() throws Exception {
    File root = tempFolder.newFolder("archives");
    File zipFile = new File(root, "a.zip");
    try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(zipFile.toPath()))) {
      zip.putNextEntry(new ZipEntry("my file.txt"));
      zip.write("spaced".getBytes());
      zip.putNextEntry(new ZipEntry("100%[x]#.txt"));
      zip.write("special".getBytes());
    }
    File plainFile = new File(root, "plain.txt");
    Files.writeString(plainFile.toPath(), "plain");
    // a traversal that finds nothing fails rather than tombstoning
    Files.writeString(new File(root, "kept.txt").toPath(), "kept");

    try {
      Config config = tombstoneConfig(root)
          .withValue("fileOptions.handleArchivedFiles", ConfigValueFactory.fromAnyRef(true));

      assertEquals(4, runOnce(config, new TestMessenger()).size());

      Files.delete(zipFile.toPath());
      Files.delete(plainFile.toPath());

      Set<String> tombstonePaths = runOnce(config, new TestMessenger()).stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .map(doc -> doc.getString(FILE_PATH))
          .collect(Collectors.toSet());

      String zipPath = zipFile.toPath().toUri().toString();
      assertTrue(tombstonePaths.contains(zipPath + "!my file.txt"));
      assertTrue(tombstonePaths.contains(zipPath + "!100%[x]#.txt"));
      assertTrue(tombstonePaths.contains(plainFile.toPath().toUri().toString()));

      // the expired rows were deleted after their tombstones were published
      assertEquals(0, runOnce(config, new TestMessenger()).size());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // If a tombstone can't be published, the expired rows are kept, and their tombstones are published on the next run
  // rather than the rows being deleted with no tombstone sent.
  @Test
  public void testFailedTombstonesArePublishedNextRun() throws Exception {
    File root = tempFolder.newFolder("tombstone-retry");
    File file1 = new File(root, "file1.txt");
    Files.writeString(file1.toPath(), "Content 1");
    Files.writeString(new File(root, "file2.txt").toPath(), "Content 2");

    try {
      Config config = tombstoneConfig(root);
      assertEquals(2, runOnce(config, new TestMessenger()).size());

      Files.delete(file1.toPath());

      Publisher failingPublisher = mock(Publisher.class);
      doThrow(new RuntimeException("index unavailable")).when(failingPublisher).publish(any());
      Connector failingConn = new FileConnector(config);
      assertThrows(ConnectorException.class, () -> failingConn.execute(failingPublisher));
      failingConn.close();

      List<Document> retried = runOnce(config, new TestMessenger());
      assertEquals(1, retried.size());
      assertTrue(retried.get(0).getBoolean(FileConnector.EXPIRED));
      assertEquals(file1.toPath().toUri().toString(), retried.get(0).getString(FILE_PATH));
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // A run that fails doesn't delete the rows an earlier run kept: their tombstones are still published by the next run
  // that finishes.
  @Test
  public void testFailedRunKeepsRowsAwaitingTombstones() throws Exception {
    File root = tempFolder.newFolder("tombstone-then-outage");
    File unmounted = new File(tempFolder.getRoot(), "tombstone-then-outage-unmounted");
    File file1 = new File(root, "file1.txt");
    Files.writeString(file1.toPath(), "Content 1");
    Files.writeString(new File(root, "file2.txt").toPath(), "Content 2");

    try {
      Config config = tombstoneConfig(root);
      assertEquals(2, runOnce(config, new TestMessenger()).size());

      // the tombstone can't be published, so its row is kept
      Files.delete(file1.toPath());
      Publisher failingPublisher = mock(Publisher.class);
      doThrow(new RuntimeException("index unavailable")).when(failingPublisher).publish(any());
      Connector failingPublish = new FileConnector(config);
      assertThrows(ConnectorException.class, () -> failingPublish.execute(failingPublisher));
      failingPublish.close();

      // the next run fails during traversal
      assertTrue(root.renameTo(unmounted));
      Connector failingTraversal = new FileConnector(config);
      assertThrows(ConnectorException.class, () -> failingTraversal.execute(mock(Publisher.class)));
      failingTraversal.close();

      assertTrue(unmounted.renameTo(root));
      List<Document> retried = runOnce(config, new TestMessenger());
      assertEquals(1, retried.size());
      assertTrue(retried.get(0).getBoolean(FileConnector.EXPIRED));
      assertEquals(file1.toPath().toUri().toString(), retried.get(0).getString(FILE_PATH));

      // published, so the row is deleted now
      assertEquals(0, runOnce(config, new TestMessenger()).size());
    } finally {
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  // an on-disk state database, in incremental mode with tombstones
  private static Config tombstoneConfig(File root) {
    return ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
        .withValue("paths", ConfigValueFactory.fromIterable(List.of(root.toURI().toString())))
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef(STATE_CONNECTION_STRING))
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
        .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"));
  }

  // runs a new FileConnector built from the config once, returning the documents it published
  private static List<Document> runOnce(Config config, TestMessenger messenger) throws Exception {
    Connector conn = new FileConnector(config);
    try {
      conn.execute(new PublisherImpl(config, messenger, "run", "pipeline1"));
    } finally {
      conn.close();
    }
    return messenger.getDocsSentForProcessing();
  }

  // Verifies that files generate tombstones and modified files are re-published in the same incremental run (when configured). Uses
  // an empty state to trigger a database being created on disk to replicate a production environment
  @Test
  public void testTombstonesWithFileSystemChanges() throws Exception {

    File tempDir = new File("temp-tombstone");
    assertFalse(tempDir.exists());
    tempDir.mkdir();

    File file1 = new File(tempDir, "file1.txt");
    File file2 = new File(tempDir, "file2.txt");
    File file3 = new File(tempDir, "file3.txt");

    Files.writeString(file1.toPath(), "Content 1");
    Files.writeString(file2.toPath(), "Content 2");
    Files.writeString(file3.toPath(), "Content 3");

    try {
      // Config with state and incremental mode with tombstones enabled
      Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
          .withValue("paths", ConfigValueFactory.fromIterable(List.of(tempDir.toURI().toString())))
          .withValue("state.connectionString", ConfigValueFactory.fromAnyRef(STATE_CONNECTION_STRING))
          .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
          .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"));

      TestMessenger messenger1 = new TestMessenger();
      Publisher publisher1 = new PublisherImpl(config, messenger1, "run1", "pipeline1");
      Connector conn = new FileConnector(config);
      conn.execute(publisher1);
      conn.close();

      // First run, publish all 3 files
      List<Document> firstRunDocs = messenger1.getDocsSentForProcessing();
      assertEquals(3, firstRunDocs.size());

      // Verify no tombstones on first run
      long firstRunTombstones = firstRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .count();
      assertEquals(0, firstRunTombstones);

      // Delete file2, modify file1, leave file3 alone.
      // Set file1's modification time explicitly to a point after the first run's traversalInstant just in case
      // Minus 1ms so it's safely before the second run's traversalInstant (they can match on Windows' coarser clock)
      Files.delete(file2.toPath());
      Files.writeString(file1.toPath(), "Modified Content 1");
      Files.setLastModifiedTime(file1.toPath(), FileTime.from(Instant.now().minusMillis(1)));

      // Second run, should publish modified file1 + tombstone for deleted file2
      TestMessenger messenger2 = new TestMessenger();
      Publisher publisher2 = new PublisherImpl(config, messenger2, "run2", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher2);
      conn.close();

      // 1 modified file + 1 tombstone
      List<Document> secondRunDocs = messenger2.getDocsSentForProcessing();
      assertEquals(2, secondRunDocs.size());

      // Verify 1 tombstone
      long tombstoneCount = secondRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .count();
      assertEquals(1, tombstoneCount);

      // Verify tombstone is for file2
      Document tombstone = secondRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .findFirst()
          .orElseThrow();
      assertTrue(tombstone.getString(FileConnector.FILE_PATH).contains("file2.txt"));
      assertTrue(tombstone.isSkipped());

      // Verify non-tombstone is for modified file1
      Document modifiedDoc = secondRunDocs.stream()
          .filter(doc -> !Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .findFirst()
          .orElseThrow();
      assertTrue(modifiedDoc.getString(FileConnector.FILE_PATH).contains("file1.txt"));

      // Third run, should not publish anything
      TestMessenger messenger3 = new TestMessenger();
      Publisher publisher3 = new PublisherImpl(config, messenger3, "run1", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher3);
      conn.close();
      assertEquals(0, messenger3.getDocsSentForProcessing().size());

      Files.writeString(file2.toPath(), "Content 2 Restored");

      // Fourth run, should publish file2 which has now been restored after being deleted earlier
      TestMessenger messenger4 = new TestMessenger();
      Publisher publisher4 = new PublisherImpl(config, messenger4, "run1", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher4);
      conn.close();
      List<Document> fourthRunDocs = messenger4.getDocsSentForProcessing();
      assertEquals(1, fourthRunDocs.size());

      // Verify non-tombstone is for restored file2
      Document restoredDoc = fourthRunDocs.stream()
          .filter(doc -> !Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .findFirst()
          .orElseThrow();
      assertTrue(restoredDoc.getString(FileConnector.FILE_PATH).contains("file2.txt"));

      Files.delete(file2.toPath());

      // Fifth run, should publish tombstone for file2 which has been deleted a second time
      TestMessenger messenger5 = new TestMessenger();
      Publisher publisher5 = new PublisherImpl(config, messenger5, "run1", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher5);
      conn.close();
      List<Document> fifthRunDocs = messenger5.getDocsSentForProcessing();
      assertEquals(1, fifthRunDocs.size());

      // Verify tombstone is for file2
      Document tombstone2 = fifthRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .findFirst()
          .orElseThrow();
      assertTrue(tombstone2.getString(FileConnector.FILE_PATH).contains("file2.txt"));
      assertTrue(tombstone2.isSkipped());

    } finally {
      FileUtils.deleteDirectory(tempDir);

      // Needed since our db is on disk
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  @Test
  public void testRunsBeforeExpiration() throws Exception {

    File tempDir = new File("temp-tombstone");
    assertFalse(tempDir.exists());
    tempDir.mkdir();

    File file1 = new File(tempDir, "file1.txt");
    File file2 = new File(tempDir, "file2.txt");
    File file3 = new File(tempDir, "file3.txt");

    Files.writeString(file1.toPath(), "Content 1");
    Files.writeString(file2.toPath(), "Content 2");
    Files.writeString(file3.toPath(), "Content 3");

    try {
      // Config with state and incremental mode with tombstones enabled
      Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/emptyState.conf")
          .withValue("paths", ConfigValueFactory.fromIterable(List.of(tempDir.toURI().toString())))
          .withValue("state.connectionString", ConfigValueFactory.fromAnyRef(STATE_CONNECTION_STRING))
          .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
          .withValue("filterOptions.sendTombstones", ConfigValueFactory.fromAnyRef("true"))
          .withValue("state.runsBeforeExpiration", ConfigValueFactory.fromAnyRef(2));

      TestMessenger messenger1 = new TestMessenger();
      Publisher publisher1 = new PublisherImpl(config, messenger1, "run1", "pipeline1");
      Connector conn = new FileConnector(config);
      conn.execute(publisher1);
      conn.close();

      // First run, publish all 3 files
      List<Document> firstRunDocs = messenger1.getDocsSentForProcessing();
      assertEquals(3, firstRunDocs.size());

      // Verify no tombstones on first run
      long firstRunTombstones = firstRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .count();
      assertEquals(0, firstRunTombstones);

      // Delete file1
      Files.delete(file1.toPath());

      // Second run
      TestMessenger messenger2 = new TestMessenger();
      Publisher publisher2 = new PublisherImpl(config, messenger2, "run2", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher2);
      conn.close();

      List<Document> secondRunDocs = messenger2.getDocsSentForProcessing();

      // Haven't hit our runsBeforeExpiration yet (this is the first run that we don't encounter a file)
      long secondRunTombstones = secondRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .count();
      assertEquals(0, secondRunTombstones);

      // Delete file2
      Files.delete(file2.toPath());

      // Third run
      TestMessenger messenger3 = new TestMessenger();
      Publisher publisher3 = new PublisherImpl(config, messenger3, "run3", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher3);
      conn.close();

      List<Document> thirdRunDocs = messenger3.getDocsSentForProcessing();

      // Verify tombstone for file1 (since we hit 2 runs without seeing it)
      Document tombstone1 = thirdRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .findFirst()
          .orElseThrow();
      assertTrue(tombstone1.getString(FileConnector.FILE_PATH).contains("file1.txt"));
      assertTrue(tombstone1.isSkipped());

      // Fourth run
      TestMessenger messenger4 = new TestMessenger();
      Publisher publisher4 = new PublisherImpl(config, messenger4, "run4", "pipeline1");
      conn = new FileConnector(config);
      conn.execute(publisher4);
      conn.close();

      List<Document> fourthRunDocs = messenger4.getDocsSentForProcessing();

      // Verify tombstone for file2
      Document tombstone2 = fourthRunDocs.stream()
          .filter(doc -> Boolean.TRUE.equals(doc.getBoolean(FileConnector.EXPIRED)))
          .findFirst()
          .orElseThrow();
      assertTrue(tombstone2.getString(FileConnector.FILE_PATH).contains("file2.txt"));
      assertTrue(tombstone2.isSkipped());

    } finally {
      FileUtils.deleteDirectory(tempDir);

      // Needed since our db is on disk
      FileUtils.deleteDirectory(STATE_DIR);
    }
  }

  @Test
  public void testTraversalWithSkipPaths() throws Exception {
    // uri.toString() has no trailing slash
    URI subdirURI = URI.create("src/test/resources/FileConnectorTest/example/subdir");
    // not part of traversal but should have no effect
    URI dir3URI = URI.create("src/test/resources/FileConnectorTest/example/directory3");

    // traverses example, but skips subdir
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/example.conf")
        .withValue("filterOptions.pathsToSkip", ConfigValueFactory.fromAnyRef(List.of(subdirURI.toString(), dir3URI.toString())));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);
    List<Document> documentList = messenger.getDocsSentForProcessing();

    // only 9 documents when we don't go into subdir (as in earlier test)
    assertEquals(9, documentList.size());
  }

  @Test
  public void testTraversalMultiplePathsAndSkipPath() throws Exception {
    // uri.toString() has no trailing slash
    String subdirPath = Paths.get("src/test/resources/FileConnectorTest/example/subdir").toString();
    // putting paths that aren't in the traversal shouldn't break anything.
    String directory3Path = Paths.get("src/test/resources/FileConnectorTest/example/directory3").toString();

    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsExampleAndDirectory1.conf")
        .withValue("filterOptions.pathsToSkip", ConfigValueFactory.fromAnyRef(List.of(subdirPath, directory3Path)));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");
    connector = new FileConnector(config);

    connector.execute(publisher);
    List<Document> documentList = messenger.getDocsSentForProcessing();

    // 5 docs from example (no file handlers!), 3 from directory 1
    assertEquals(8, documentList.size());
  }

  // Verifies that a concurrent traversal publishes the same files as a sequential one, and none of them twice.
  @Test
  public void testConcurrentTraversal() throws Exception {
    Config sequentialConfig = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf");
    Config concurrentConfig = sequentialConfig.withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1));

    List<Document> sequentialDocs = publishedDocuments(sequentialConfig);
    List<Document> concurrentDocs = publishedDocuments(concurrentConfig);

    // 3 files in each of the 3 directories
    assertEquals(9, concurrentDocs.size());
    assertEquals(documentIds(sequentialDocs), documentIds(concurrentDocs));
    // a file published twice would collapse in the Set above, so check the count separately
    assertEquals(concurrentDocs.size(), documentIds(concurrentDocs).size());
  }

  // Verifies that the paths are traversed concurrently. Each traversal waits for the others to start, so this times out
  // and fails if they ran one after another.
  @Test
  public void testConcurrentTraversalsOverlap() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    // the config has three paths, so all three traversals should be in flight at once
    CountDownLatch allStarted = new CountDownLatch(3);

    try (MockedStatic<StorageClient> mockedStorage = mockStatic(StorageClient.class)) {
      mockedStorage.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient mockClient = mock(StorageClient.class);

      doAnswer(invocation -> {
        allStarted.countDown();
        if (!allStarted.await(5, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Traversals did not overlap - they ran sequentially.");
        }
        return null;
      }).when(mockClient).traverse(any(), any(), any());

      mockedStorage.when(() -> StorageClient.createClients(any())).thenReturn(Map.of("file", mockClient));

      connector = new FileConnector(config);
      connector.execute(publisher);

      verify(mockClient, times(3)).traverse(any(), any(), any());
    }
  }

  // Verifies that concurrent traversal is rejected alongside collapse, which a Publisher cannot do concurrently.
  @Test
  public void testPreventConcurrentAndCollapse() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1))
        .withValue("collapse", ConfigValueFactory.fromAnyRef(true));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage().contains("collapse"));
  }

  // threadsPerPath uses concurrent publish() calls just as maxConcurrentPaths does, even with a single path
  @Test
  public void testPreventThreadsPerPathAndCollapse() {
    Config config = cloudTraversalConfig(Map.of("threadsPerPath", 2)).withValue("collapse", ConfigValueFactory.fromAnyRef(true));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("collapse"));
  }

  // A capped traversal doesn't reach every file, and the rest would be tombstoned and removed from state.
  @Test
  public void testPreventMaxDocumentsAndState() {
    Config config = cloudTraversalConfig(Map.of("maxDocuments", 10))
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:maxDocumentsAndState"));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("traversal.maxDocuments can't be combined with state"));
  }

  @Test
  public void testMaxDocumentsAllowedWithDisabledState() throws Exception {
    new FileConnector(cloudTraversalConfig(Map.of("maxDocuments", 10)).withValue("state.enabled", ConfigValueFactory.fromAnyRef(false))).close();
  }

  @Test
  public void testPreventFlatListingAndPathsToSkip() {
    Config config = cloudTraversalConfig(Map.of("listingMode", "flat"))
        .withValue("filterOptions.pathsToSkip", ConfigValueFactory.fromIterable(List.of("s3://bucket/data/skip/")));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("pathsToSkip"));
  }

  @Test
  public void testPreventFlatListingAndThreadsPerPath() {
    Config config = cloudTraversalConfig(Map.of("listingMode", "flat", "threadsPerPath", 2));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("can't be divided among threads"));
  }

  @Test
  public void testTraversalSettingsAreAcceptedInTheTraversalBlock() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("name", "connector", "pipeline", "pipeline", "class", FileConnector.class.getName(),
        "paths", List.of("/tmp/local"),
        "traversal", Map.of("maxConcurrentPaths", 2, "threadsPerPath", 2, "maxDocuments", 10, "listingMode", "hierarchical")));

    FileConnector.SPEC.validate(config, "FileConnector");
  }

  // The settings moved from the provider blocks to the traversal block, and under their old names they are rejected
  // rather than ignored.
  @Test
  public void testTraversalSettingsAreRejectedOutsideTheTraversalBlock() {
    Map<String, Map<String, Object>> blocks = Map.of(
        "s3", Map.of("region", "us-east-1"),
        "gcp", Map.of("serviceKeyPath", "key.json"),
        "azure", Map.of("connectionString", "connectionString"));
    Map<String, Object> base = Map.of("name", "connector", "pipeline", "pipeline", "class", FileConnector.class.getName(),
        "paths", List.of("/tmp/local"));

    for (Map.Entry<String, Map<String, Object>> block : blocks.entrySet()) {
      for (Map.Entry<String, Object> setting : Map.<String, Object>of("threadsPerPath", 2, "traversalThreads", 2, "maxDocuments", 10,
          "listingMode", "hierarchical").entrySet()) {
        Map<String, Object> options = new HashMap<>(block.getValue());
        options.put(setting.getKey(), setting.getValue());
        Map<String, Object> config = new HashMap<>(base);
        config.put(block.getKey(), options);

        assertThrows(block.getKey() + "." + setting.getKey(), IllegalArgumentException.class,
            () -> FileConnector.SPEC.validate(ConfigFactory.parseMap(config), "FileConnector"));
      }
    }

    Map<String, Object> config = new HashMap<>(base);
    config.put("maxThreads", 2);
    assertThrows(IllegalArgumentException.class, () -> FileConnector.SPEC.validate(ConfigFactory.parseMap(config), "FileConnector"));
  }

  // The local client walks the file tree itself, so it refuses threadsPerPath rather than ignoring it, and names the path.
  @Test
  public void testThreadsPerPathIsRejectedForALocalPath() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.threadsPerPath", ConfigValueFactory.fromAnyRef(2));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("directory1"));
    assertTrue(e.getMessage(), e.getMessage().contains("traversal.threadsPerPath above 1 isn't supported by "
        + LocalStorageClient.class.getName()));
  }

  @Test
  public void testListingModeIsRejectedForALocalPath() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.listingMode", ConfigValueFactory.fromAnyRef("flat"));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("traversal.listingMode"));
  }

  @Test
  public void testMaxDocumentsIsRejectedForALocalPath() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxDocuments", ConfigValueFactory.fromAnyRef(2));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage(), e.getMessage().contains("traversal.maxDocuments isn't supported by " + LocalStorageClient.class.getName()));
  }

  private static Config cloudTraversalConfig(Map<String, Object> traversalSettings) {
    return ConfigFactory.parseMap(Map.of("name", "connector", "pipeline", "pipeline", "paths", List.of("s3://bucket/data/"),
        "s3", Map.of("region", "us-east-1"), "traversal", traversalSettings));
  }

  private static Config treeStateConfig(List<String> keys, List<String> paths, Map<String, Object> traversalSettings, String database) {
    return ConfigFactory.parseMap(Map.of(
        "name", "connector",
        "pipeline", "pipeline",
        "paths", paths,
        "traversal", traversalSettings,
        "filterOptions", Map.of("publishMode", "incremental", "sendTombstones", true),
        "state", Map.of("connectionString", "jdbc:h2:mem:" + database + ";DB_CLOSE_DELAY=-1"),
        "storageClients", Map.of("tree", Map.of(
            "class", "com.kmwllc.lucille.connector.storageclient.TreeStorageClient",
            "keys", keys))));
  }

  // Each pool thread needs its own connection to the real state database. If per-file calls failed on those threads, they
  // would be swallowed per file: the first run would publish nothing, or the second would publish everything again.
  @Test
  public void testThreadsPerPathWithState() throws Exception {
    List<String> keys = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      keys.add("dir" + (i % 5) + "/file" + i + ".txt");
    }
    List<String> paths = List.of("tree://bucket/");
    Map<String, Object> settings = Map.of("threadsPerPath", 4);

    List<Document> firstRun = publishedDocuments(treeStateConfig(keys, paths, settings, "threadsPerPathState"));
    assertEquals(20, firstRun.size());
    assertEquals(20, documentIds(firstRun).size());

    // every file is unchanged and known, so nothing is republished and nothing is tombstoned
    assertEquals(List.of(), publishedDocuments(treeStateConfig(keys, paths, settings, "threadsPerPathState")));

    // only the file that went away is tombstoned
    List<Document> thirdRun = publishedDocuments(treeStateConfig(keys.subList(1, 20), paths, settings, "threadsPerPathState"));
    assertEquals(1, thirdRun.size());
    assertTrue(thirdRun.get(0).getBoolean(FileConnector.EXPIRED));
    assertEquals("tree://bucket/" + keys.get(0), thirdRun.get(0).getString(FileConnector.FILE_PATH));
  }

  // Both kinds of threads at once: path threads, each with its own pool of directory threads, and each of those threads
  // with its own connection to the state database.
  @Test
  public void testConcurrentPathsAndThreadsPerPathWithState() throws Exception {
    List<String> keys = new ArrayList<>();
    for (int i = 0; i < 60; i++) {
      keys.add("p" + (i % 3) + "/dir" + (i % 4) + "/file" + i + ".txt");
    }
    List<String> paths = List.of("tree://bucket/p0/", "tree://bucket/p1/", "tree://bucket/p2/");
    Map<String, Object> settings = Map.of("maxConcurrentPaths", 2, "threadsPerPath", 3);

    List<Document> firstRun = publishedDocuments(treeStateConfig(keys, paths, settings, "concurrentPathsAndThreadsState"));
    assertEquals(60, firstRun.size());
    assertEquals(60, documentIds(firstRun).size());

    assertEquals(List.of(), publishedDocuments(treeStateConfig(keys, paths, settings, "concurrentPathsAndThreadsState")));

    // one file from each path goes away, and only those are tombstoned
    List<String> remaining = keys.subList(3, 60);
    List<Document> thirdRun = publishedDocuments(treeStateConfig(remaining, paths, settings, "concurrentPathsAndThreadsState"));
    assertEquals(3, thirdRun.size());
    assertTrue(thirdRun.stream().allMatch(doc -> doc.getBoolean(FileConnector.EXPIRED)));
    assertEquals(Set.of("tree://bucket/" + keys.get(0), "tree://bucket/" + keys.get(1), "tree://bucket/" + keys.get(2)),
        thirdRun.stream().map(doc -> doc.getString(FileConnector.FILE_PATH)).collect(Collectors.toSet()));
  }

  // Verifies that overlapping paths are rejected for a concurrent traversal, but still allowed for a sequential one.
  @Test
  public void testPreventConcurrentOverlappingPaths() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("paths", ConfigValueFactory.fromIterable(List.of(
            "./src/test/resources/FileConnectorTest/directory1",
            "./src/test/resources/FileConnectorTest/directory1/nested")));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> new FileConnector(config.withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1))));
    assertTrue(e.getMessage().contains("overlapping"));

    // sequential traversals of overlapping paths already worked before concurrency was an option, so they still do
    assertDoesNotThrow(() -> new FileConnector(config));
  }

  // Verifies that paths sharing a name prefix, but not a path segment, are not mistaken for overlapping paths.
  @Test
  public void testConcurrentPathsSharingNamePrefixAllowed() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1))
        .withValue("paths", ConfigValueFactory.fromIterable(List.of(
            "./src/test/resources/FileConnectorTest/directory1",
            "./src/test/resources/FileConnectorTest/directory1-archive")));

    assertDoesNotThrow(() -> new FileConnector(config));
  }

  // Verifies that concurrent traversal with no paths is harmless, since it is skipped when there are fewer than two.
  @Test
  public void testConcurrentTraversalNoPaths() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1))
        .withValue("paths", ConfigValueFactory.fromIterable(List.of()));

    assertEquals(0, publishedDocuments(config).size());
  }

  // Verifies that a concurrent traversal with a state db, where each thread opens its own connection to the one
  // state table, publishes the same documents as a sequential run.
  @Test
  public void testConcurrentTraversalWithState() throws Exception {
    Config baseConfig = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf");

    // a separate in-memory database for each run, so the second run doesn't see the first run's publish times
    List<Document> sequentialDocs = publishedDocuments(baseConfig
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:sequentialRun")));

    List<Document> concurrentDocs = publishedDocuments(baseConfig
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1))
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:concurrentRun")));

    assertFalse(concurrentDocs.isEmpty());
    assertEquals(sequentialDocs.size(), concurrentDocs.size());
    assertEquals(documentIds(sequentialDocs), documentIds(concurrentDocs));
  }

  // Verifies a concurrent traversal with state run the way Runner runs it: execute() on a ConnectorThread and close() on
  // the calling thread. The state lock taken in execute() must be released by close(), or the next run blocks forever.
  @Test
  public void testConcurrentTraversalWithStateExecuteAndCloseOnDifferentThreads() throws Exception {
    // DB_CLOSE_DELAY=-1 keeps the in-memory database between runs, so the second run sees the first run's state
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1))
        .withValue("filterOptions.publishMode", ConfigValueFactory.fromAnyRef("incremental"))
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:executeAndCloseThreads;DB_CLOSE_DELAY=-1"));

    List<Document> firstRunDocs = publishedDocumentsExecutingOnOtherThread(config);
    assertFalse(firstRunDocs.isEmpty());

    // incremental: everything was published within lastPublishedCutoff, so the second run publishes nothing
    List<Document> secondRunDocs = publishedDocumentsExecutingOnOtherThread(config);
    assertEquals(0, secondRunDocs.size());
  }

  // Verifies that with fewer threads than paths, the queued paths are still traversed, and a thread reused for a second
  // path can open state again.
  @Test
  public void testConcurrentTraversalWithMaxConcurrentPaths() throws Exception {
    Config baseConfig = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/stateMultiplePaths.conf")
        .withValue("paths", ConfigValueFactory.fromIterable(List.of(
            "./src/test/resources/FileConnectorTest/example",
            "./src/test/resources/FileConnectorTest/defaults.csv",
            "./src/test/resources/FileConnectorTest/directory1")));

    List<Document> sequentialDocs = publishedDocuments(baseConfig
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:maxConcurrentPathsSequentialRun")));

    // three paths on two threads
    List<Document> cappedDocs = publishedDocuments(baseConfig
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(2))
        .withValue("state.connectionString", ConfigValueFactory.fromAnyRef("jdbc:h2:mem:maxConcurrentPathsCappedRun")));

    assertFalse(cappedDocs.isEmpty());
    assertEquals(sequentialDocs.size(), cappedDocs.size());
    assertEquals(documentIds(sequentialDocs), documentIds(cappedDocs));
  }

  // Verifies that maxConcurrentPaths sets the pool size. A fixed pool starts a new thread for each task until it is
  // full, so the number of distinct threads that traverse is exactly the pool size: one would mean sequential, three
  // would mean maxConcurrentPaths was ignored.
  @Test
  public void testMaxConcurrentPathsCapsPoolSize() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(2));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    Set<String> threadNames = ConcurrentHashMap.newKeySet();

    try (MockedStatic<StorageClient> mockedStorage = mockStatic(StorageClient.class)) {
      mockedStorage.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      StorageClient mockClient = mock(StorageClient.class);

      doAnswer(invocation -> {
        threadNames.add(Thread.currentThread().getName());
        return null;
      }).when(mockClient).traverse(any(), any(), any());

      mockedStorage.when(() -> StorageClient.createClients(any())).thenReturn(Map.of("file", mockClient));

      connector = new FileConnector(config);
      connector.execute(publisher);

      verify(mockClient, times(3)).traverse(any(), any(), any());
      assertEquals(2, threadNames.size());
    }
  }

  @Test
  public void testInvalidMaxThreads() {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(0));

    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new FileConnector(config));
    assertTrue(e.getMessage().contains("traversal.maxConcurrentPaths"));

    // -1 is the only negative value accepted
    e = assertThrows(IllegalArgumentException.class,
        () -> new FileConnector(config.withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-2))));
    assertTrue(e.getMessage().contains("traversal.maxConcurrentPaths"));
  }

  // Verifies that a failed traversal does not stop the others, and that the resulting exception names the failed path.
  @Test
  public void testConcurrentTraversalContinuesAfterFailure() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    StorageClient mockClient = publishOrFailFor(publisher, "directory2");

    try (MockedStatic<StorageClient> mockedStorage = mockStatic(StorageClient.class)) {
      mockedStorage.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      mockedStorage.when(() -> StorageClient.createClients(any())).thenReturn(Map.of("file", mockClient));

      connector = new FileConnector(config);
      ConnectorException e = assertThrows(ConnectorException.class, () -> connector.execute(publisher));

      // directory1 and directory3 both ran to completion, even though directory2 failed
      assertEquals(Set.of("directory1", "directory3"), documentIds(messenger.getDocsSentForProcessing()));
      assertTrue(e.getCause().getMessage().contains("directory2"));
    }
  }

  // Verifies that when more than one traversal fails, the failures after the first are kept as suppressed exceptions.
  @Test
  public void testConcurrentTraversalMultipleFailures() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("FileConnectorTest/multiplePathsLocal.conf")
        .withValue("traversal.maxConcurrentPaths", ConfigValueFactory.fromAnyRef(-1));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    StorageClient mockClient = publishOrFailFor(publisher, "directory1", "directory3");

    try (MockedStatic<StorageClient> mockedStorage = mockStatic(StorageClient.class)) {
      mockedStorage.when(() -> StorageClient.clientFor(any(), any(), any())).thenCallRealMethod();
      mockedStorage.when(() -> StorageClient.createClients(any())).thenReturn(Map.of("file", mockClient));

      connector = new FileConnector(config);
      ConnectorException e = assertThrows(ConnectorException.class, () -> connector.execute(publisher));

      assertEquals(Set.of("directory2"), documentIds(messenger.getDocsSentForProcessing()));

      // the paths are waited on in order, so directory1 becomes the cause and directory3 is suppressed onto it
      assertTrue(e.getCause().getMessage().contains("directory1"));
      assertEquals(1, e.getSuppressed().length);
      assertTrue(e.getSuppressed()[0].getMessage().contains("directory3"));
    }
  }

  // Returns a mock StorageClient. Traversing a directory in directoriesToFail throws an IOException.
  // Traversing any other directory publishes a single Document whose id is the directory name.
  private static StorageClient publishOrFailFor(Publisher publisher, String... directoriesToFail) throws Exception {
    Set<String> failing = Set.of(directoriesToFail);
    StorageClient mockClient = mock(StorageClient.class);

    doAnswer(invocation -> {
      TraversalParams params = invocation.getArgument(1);
      String directory = Paths.get(params.getURI().getPath()).getFileName().toString();

      if (failing.contains(directory)) {
        throw new IOException("Traversal of " + directory + " failed.");
      }

      publisher.publish(Document.create(directory));
      return null;
    }).when(mockClient).traverse(any(), any(), any());

    return mockClient;
  }

  private List<Document> publishedDocuments(Config config) throws Exception {
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    Connector conn = new FileConnector(config);
    try {
      conn.execute(publisher);
    } finally {
      conn.close();
    }

    return messenger.getDocsSentForProcessing();
  }

  // Like publishedDocuments(), but calls execute() on a separate thread and close() on this one, as Runner does.
  private List<Document> publishedDocumentsExecutingOnOtherThread(Config config) throws Exception {
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    Connector conn = new FileConnector(config);
    try {
      Thread connectorThread = new Thread(() -> {
        try {
          conn.execute(publisher);
        } catch (ConnectorException e) {
          throw new RuntimeException(e);
        }
      });
      connectorThread.start();
      connectorThread.join(TimeUnit.SECONDS.toMillis(10));
      assertFalse("execute() did not finish - is the state lock still held?", connectorThread.isAlive());
    } finally {
      conn.close();
    }

    return messenger.getDocsSentForProcessing();
  }

  private static Set<String> documentIds(List<Document> documents) {
    return documents.stream().map(Document::getId).collect(Collectors.toSet());
  }

  private Config maxSizeBytesConfig(File inputDir, Map<String, Object> fileOptions) {
    return ConfigFactory.parseMap(Map.of(
        "name", "file-connector-1",
        "pipeline", "pipeline1",
        "paths", List.of(inputDir.getAbsolutePath() + "/"),
        "fileOptions", fileOptions));
  }

  private List<Document> runConnector(Config config) throws Exception {
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    connector = new FileConnector(config);
    connector.execute(publisher);
    return messenger.getDocsSentForProcessing();
  }

  @Test
  public void testMaxSizeBytes() throws Exception {
    File inputDir = tempFolder.newFolder("input");
    File errorDir = new File(tempFolder.getRoot(), "error");
    Files.write(inputDir.toPath().resolve("small.txt"), new byte[10]);
    Files.write(inputDir.toPath().resolve("big.txt"), new byte[1000]);

    List<Document> docs = runConnector(maxSizeBytesConfig(inputDir,
        Map.of("maxSizeBytes", 100, "moveToErrorFolder", errorDir.getAbsolutePath())));

    // only the small file is published, and the big one is handled as a processing error
    assertEquals(1, docs.size());
    assertTrue(docs.get(0).getString(FILE_PATH).endsWith("small.txt"));
    assertEquals(10, docs.get(0).getBytes(FileConnector.CONTENT).length);
    assertTrue(new File(errorDir, "big.txt").exists());
  }

  @Test
  public void testMaxSizeBytesArchiveEntries() throws Exception {
    File inputDir = tempFolder.newFolder("input");
    try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(inputDir.toPath().resolve("files.zip")))) {
      zip.putNextEntry(new ZipEntry("small.txt"));
      zip.write(new byte[10]);
      zip.putNextEntry(new ZipEntry("big.txt"));
      zip.write(new byte[1000]);
      zip.putNextEntry(new ZipEntry("small2.txt"));
      zip.write(new byte[20]);
    }

    List<Document> docs = runConnector(maxSizeBytesConfig(inputDir,
        Map.of("maxSizeBytes", 100, "handleArchivedFiles", true)));

    // the oversized entry is skipped, and the entries after it are still published
    Set<String> paths = docs.stream().map(doc -> doc.getString(FILE_PATH)).collect(Collectors.toSet());
    assertEquals(2, paths.size());
    assertTrue(paths.stream().anyMatch(path -> path.endsWith("!small.txt")));
    assertTrue(paths.stream().anyMatch(path -> path.endsWith("!small2.txt")));
  }

  @Test
  public void testMaxSizeBytesCompressedFile() throws Exception {
    File inputDir = tempFolder.newFolder("input");
    try (GZIPOutputStream gzip = new GZIPOutputStream(Files.newOutputStream(inputDir.toPath().resolve("big.txt.gz")))) {
      // compresses to far fewer than 100 bytes, so only the decompressed size can trip the limit
      gzip.write(new byte[1000]);
    }

    List<Document> docs = runConnector(maxSizeBytesConfig(inputDir,
        Map.of("maxSizeBytes", 100, "handleCompressedFiles", true)));
    assertEquals(0, docs.size());

    connector.close();
    docs = runConnector(maxSizeBytesConfig(inputDir,
        Map.of("maxSizeBytes", 1000, "handleCompressedFiles", true)));
    assertEquals(1, docs.size());
    assertEquals(1000, docs.get(0).getBytes(FileConnector.CONTENT).length);
  }

  @Test
  public void testInvalidMaxSizeBytes() {
    Config zeroConfig = ConfigFactory.parseMap(Map.of("fileOptions", Map.of("maxSizeBytes", 0)));
    assertThrows(IllegalArgumentException.class, () -> new TraversalParams(zeroConfig, URI.create("file:///tmp/"), ""));

    Config tooLargeConfig = ConfigFactory.parseMap(Map.of("fileOptions", Map.of("maxSizeBytes", (long) Integer.MAX_VALUE)));
    assertThrows(IllegalArgumentException.class, () -> new TraversalParams(tooLargeConfig, URI.create("file:///tmp/"), ""));
  }
}
