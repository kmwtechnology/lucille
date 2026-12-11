package com.kmwllc.lucille.connector.storageclient;

import static com.kmwllc.lucille.connector.FileConnector.ARCHIVE_FILE_SEPARATOR;
import static com.kmwllc.lucille.connector.FileConnector.CONTENT;
import static com.kmwllc.lucille.connector.FileConnector.FILE_PATH;
import static com.kmwllc.lucille.connector.FileConnector.GET_FILE_CONTENT;
import static com.kmwllc.lucille.connector.FileConnector.GOOGLE_SERVICE_KEY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.CopyRequest;
import com.google.cloud.storage.contrib.nio.testing.LocalStorageHelper;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.core.filehandler.FileHandler;
import com.kmwllc.lucille.core.filehandler.JsonFileHandler;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Arrays;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import org.apache.commons.codec.digest.DigestUtils;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

public class GoogleStorageClientTest {

  Storage storage = LocalStorageHelper.getOptions().getService();

  @Test
  public void testInvalidPathToServiceKey() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "invalidPath"));
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);

    assertThrows(IOException.class, googleStorageClient::start);
  }

  @Test
  public void testPublishValidFiles() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(ConfigFactory.empty(), URI.create("gs://bucket/"), "prefix-");

    BlobId blobId = BlobId.of("bucket", "my-object");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello, World!".getBytes());

    BlobId blobId2 = BlobId.of("bucket", "my-object2");
    BlobInfo blobInfo2 = BlobInfo.newBuilder(blobId2).build();
    storage.create(blobInfo2, "Hello!".getBytes());

    BlobId blobId3 = BlobId.of("bucket", "my-object3");
    BlobInfo blobInfo3 = BlobInfo.newBuilder(blobId3).build();
    storage.create(blobInfo3, "World!".getBytes());

    BlobId blobId4 = BlobId.of("bucket", "my-object4");
    BlobInfo blobInfo4 = BlobInfo.newBuilder(blobId4).build();
    storage.create(blobInfo4, "foo".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);

    // validate that all 4 blobs are published
    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(4, documents.size());

    // validate that file_path is correct
    assertEquals("gs://bucket/my-object", documents.get(3).getString(FILE_PATH));
    assertEquals("gs://bucket/my-object2", documents.get(0).getString(FILE_PATH));
    assertEquals("gs://bucket/my-object3", documents.get(1).getString(FILE_PATH));
    assertEquals("gs://bucket/my-object4", documents.get(2).getString(FILE_PATH));

    // validate that the content of the documents is correct
    assertEquals("Hello, World!", new String(documents.get(3).getBytes(CONTENT)));
    assertEquals("Hello!", new String(documents.get(0).getBytes(CONTENT)));
    assertEquals("World!", new String(documents.get(1).getBytes(CONTENT)));
    assertEquals("foo", new String(documents.get(2).getBytes(CONTENT)));

    // validate that the docIdPrefix is correct
    assertTrue(documents.get(3).getId().startsWith("prefix-"));
    assertTrue(documents.get(0).getId().startsWith("prefix-"));
    assertTrue(documents.get(1).getId().startsWith("prefix-"));
    assertTrue(documents.get(2).getId().startsWith("prefix-"));


    // validate that the size is correct
    assertEquals("13", documents.get(3).getString("file_size_bytes"));
    assertEquals("6", documents.get(0).getString("file_size_bytes"));
    assertEquals("6", documents.get(1).getString("file_size_bytes"));
    assertEquals("3", documents.get(2).getString("file_size_bytes"));

    // closes storage too
    googleStorageClient.stop();
  }

  @Test
  public void testSkipFileContent() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of(GET_FILE_CONTENT, false)
    ));
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "prefix-");

    BlobId blobId = BlobId.of("bucket", "my-object");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello, World!".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(1, documents.size());
    assertEquals("gs://bucket/my-object", documents.get(0).getString(FILE_PATH));
    assertFalse(documents.get(0).has(CONTENT));

    // closes storage too
    googleStorageClient.stop();
  }

  @Test
  public void testTraverseWithExcludes() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("excludes", List.of("my-object2", "my-object3"))
    ));
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "prefix-");

    BlobId blobId = BlobId.of("bucket", "my-object");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello, World!".getBytes());

    BlobId blobId2 = BlobId.of("bucket", "my-object2");
    BlobInfo blobInfo2 = BlobInfo.newBuilder(blobId2).build();
    storage.create(blobInfo2, "Hello!".getBytes());

    BlobId blobId3 = BlobId.of("bucket", "my-object3");
    BlobInfo blobInfo3 = BlobInfo.newBuilder(blobId3).build();
    storage.create(blobInfo3, "World!".getBytes());

    BlobId blobId4 = BlobId.of("bucket", "my-object4");
    BlobInfo blobInfo4 = BlobInfo.newBuilder(blobId4).build();
    storage.create(blobInfo4, "foo".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);

    // validate that only 2 blob are published and none are object2 or object3
    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(2, documents.size());
    assertEquals("gs://bucket/my-object4", documents.get(0).getString(FILE_PATH));
    assertEquals("gs://bucket/my-object", documents.get(1).getString(FILE_PATH));

    // closes storage too
    googleStorageClient.stop();
  }

  @Test
  public void testPublishUsingFileHandler() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "path/to/service/key"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileHandlers", Map.of("json", Map.of())
    ));
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    BlobId blobId = BlobId.of("bucket", "json-1.json");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello, World!".getBytes());

    BlobId blobId2 = BlobId.of("bucket", "json-2.json");
    BlobInfo blobInfo2 = BlobInfo.newBuilder(blobId2).build();
    storage.create(blobInfo2, "Hello!".getBytes());

    // non Json blob
    BlobId blobId3 = BlobId.of("bucket", "my-object3");
    BlobInfo blobInfo3 = BlobInfo.newBuilder(blobId3).build();
    storage.create(blobInfo3, "World!".getBytes());

    // google storage client
    GoogleStorageClient gStorageClient = new GoogleStorageClient(cloudOptions);
    gStorageClient.setStorageForTesting(storage);

    try (MockedStatic<FileHandler> mockFileHandler = mockStatic(FileHandler.class)) {
      FileHandler jsonFileHandler = mock(JsonFileHandler.class);
      mockFileHandler.when(() -> FileHandler.createFromConfig(any())).thenReturn(Map.of("json", jsonFileHandler));

      TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "prefix-");

      gStorageClient.initializeForTesting();
      gStorageClient.traverse(publisher, params);
      // verify that the processFileAndPublish is only called twice for the 2 json files out of the 3 files
      ArgumentCaptor<String> fileNameCaptor = ArgumentCaptor.forClass(String.class);
      verify(jsonFileHandler, times(2)).processFileAndPublish(any(), any(), fileNameCaptor.capture());
      List<String> capturedFileNames = fileNameCaptor.getAllValues();
      assertEquals("gs://bucket/json-1.json", capturedFileNames.get(0));
      assertEquals("gs://bucket/json-2.json", capturedFileNames.get(1));
    }

    // closes storage too
    gStorageClient.stop();
  }

  @Test
  public void testPublishOnCompressedAndArchived() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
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
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);

    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "prefix-");

    Map<String, byte[]> fileContents = readAllFilesAsBytesWithMap("src/test/resources/StorageClientTest/testCompressedAndArchived");

    BlobId blobId = BlobId.of("bucket", "jsonlCsvAndFolderWithFooTxt.tar");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, fileContents.get("jsonlCsvAndFolderWithFooTxt.tar"));

    BlobId blobId2 = BlobId.of("bucket", "hello.zip");
    BlobInfo blobInfo2 = BlobInfo.newBuilder(blobId2).build();
    storage.create(blobInfo2, fileContents.get("hello.zip"));

    BlobId blobId3 = BlobId.of("bucket", "textFiles.tar");
    BlobInfo blobInfo3 = BlobInfo.newBuilder(blobId3).build();
    storage.create(blobInfo3, fileContents.get("textFiles.tar"));

    BlobId blobId4 = BlobId.of("bucket", "jsonlCsvAndFolderWithFooTxt.tar.gz");
    BlobInfo blobInfo4 = BlobInfo.newBuilder(blobId4).build();
    storage.create(blobInfo4, fileContents.get("jsonlCsvAndFolderWithFooTxt.tar.gz"));

    BlobId blobId5 = BlobId.of("bucket", "zippedFolder.zip");
    BlobInfo blobInfo5 = BlobInfo.newBuilder(blobId5).build();
    storage.create(blobInfo5, fileContents.get("zippedFolder.zip"));

    BlobId blobId6 = BlobId.of("bucket", "zipped.csv.zip");
    BlobInfo blobInfo6 = BlobInfo.newBuilder(blobId6).build();
    storage.create(blobInfo6, fileContents.get("zipped.csv.zip"));

    googleStorageClient.setStorageForTesting(storage);

    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);
    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(19, docs.size());

    // check documents published from jsonlCsvAndFolderWithFooTxt.tar
    Document doc1 = docs.get(0);
    assertEquals(DigestUtils.md5Hex(doc1.getString("file_path")) + "-1", doc1.getId());
    assertEquals("default.csv", doc1.getString("filename"));
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc1.getString("file_path"));
    Document doc2 = docs.get(1);
    assertEquals(DigestUtils.md5Hex(doc2.getString("file_path")) + "-2", doc2.getId());
    assertEquals("default.csv", doc2.getString("filename"));
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc2.getString("file_path"));
    Document doc3 = docs.get(2);
    assertEquals(DigestUtils.md5Hex(doc3.getString("file_path")) + "-3", doc3.getId());
    assertEquals("default.csv", doc3.getString("filename"));
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc3.getString("file_path"));
    Document doc4 = docs.get(3);
    assertEquals("2", doc4.getId());
    assertEquals("Gorgeous Woman Mug", doc4.getString("name"));
    Document doc5 = docs.get(4);
    assertEquals("3", doc5.getId());
    assertEquals("Awesome City Mug", doc5.getString("name"));
    Document doc6 = docs.get(5);
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar" + ARCHIVE_FILE_SEPARATOR + "FolderWithFooTxt/foo.txt", doc6.getString(FILE_PATH));

    // check documents published from textFiles.tar
    Document doc7 = docs.get(6);
    assertEquals("gs://bucket/textFiles.tar" + ARCHIVE_FILE_SEPARATOR + "helloWorld.txt", doc7.getString(FILE_PATH));
    Document doc8 = docs.get(7);
    assertEquals("gs://bucket/textFiles.tar" + ARCHIVE_FILE_SEPARATOR + "goodbye.txt", doc8.getString(FILE_PATH));

    // check documents published from jsonlCsvAndFolderWithFooTxt.tar.gz
    Document doc9 = docs.get(8);
    assertEquals(DigestUtils.md5Hex(doc9.getString("file_path")) + "-1", doc9.getId());
    assertEquals("default.csv", doc9.getString("filename"));
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc9.getString("file_path"));
    Document doc10 = docs.get(9);
    assertEquals(DigestUtils.md5Hex(doc10.getString("file_path")) + "-2", doc10.getId());
    assertEquals("default.csv", doc10.getString("filename"));
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc10.getString("file_path"));
    Document doc11 = docs.get(10);
    assertEquals(DigestUtils.md5Hex(doc11.getString("file_path")) + "-3", doc11.getId());
    assertEquals("default.csv", doc11.getString("filename"));
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "default.csv", doc11.getString("file_path"));
    Document doc12 = docs.get(11);
    assertEquals("2", doc12.getId());
    assertEquals("Gorgeous Woman Mug", doc12.getString("name"));
    Document doc13 = docs.get(12);
    assertEquals("3", doc13.getId());
    assertEquals("Awesome City Mug", doc13.getString("name"));
    Document doc14 = docs.get(13);
    assertEquals("gs://bucket/jsonlCsvAndFolderWithFooTxt.tar.gz" + ARCHIVE_FILE_SEPARATOR + "FolderWithFooTxt/foo.txt", doc14.getString(FILE_PATH));
    // check documents published from zipped.csv.zip
    Document doc15 = docs.get(14);
    assertEquals(DigestUtils.md5Hex(doc15.getString("file_path")) + "-1", doc15.getId());
    assertEquals("zipped.csv", doc15.getString("filename"));
    assertEquals("gs://bucket/zipped.csv.zip" + ARCHIVE_FILE_SEPARATOR + "zipped.csv", doc15.getString("file_path"));
    Document doc16 = docs.get(15);
    assertEquals(DigestUtils.md5Hex(doc16.getString("file_path")) + "-2", doc16.getId());
    assertEquals("zipped.csv", doc16.getString("filename"));
    assertEquals("gs://bucket/zipped.csv.zip" + ARCHIVE_FILE_SEPARATOR + "zipped.csv", doc16.getString("file_path"));
    Document doc17 = docs.get(16);
    assertEquals(DigestUtils.md5Hex(doc17.getString("file_path")) + "-3", doc17.getId());
    assertEquals("zipped.csv", doc17.getString("filename"));
    assertEquals("gs://bucket/zipped.csv.zip" + ARCHIVE_FILE_SEPARATOR + "zipped.csv", doc17.getString("file_path"));
    // check documents published from zippedFolder.zip
    Document doc18 = docs.get(17);
    assertEquals("gs://bucket/zippedFolder.zip" + ARCHIVE_FILE_SEPARATOR + "zippedFolder/foo.txt", doc18.getString(FILE_PATH));
    // check documents published from hello.zip
    Document doc19 = docs.get(18);
    assertEquals("gs://bucket/hello.zip" + ARCHIVE_FILE_SEPARATOR + "hello", doc19.getString(FILE_PATH));


    // closes storage too
    googleStorageClient.stop();
  }

  @Test
  public void testMovingFiles() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();

    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of(
            "moveToAfterProcessing", "gs://bucket/processed/",
            "moveToErrorFolder", "gs://bucket/error/"
        )
    ));

    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "prefix-");

    BlobId blobId = BlobId.of("bucket", "files/my-object1");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello, World!".getBytes());

    BlobId blobId2 = BlobId.of("bucket", "files/my-object2");
    BlobInfo blobInfo2 = BlobInfo.newBuilder(blobId2).build();
    storage.create(blobInfo2, "Hello!".getBytes());

    BlobId blobId3 = BlobId.of("bucket", "files/my-object3");
    BlobInfo blobInfo3 = BlobInfo.newBuilder(blobId3).build();
    storage.create(blobInfo3, "World!".getBytes());

    BlobId blobId4 = BlobId.of("bucket", "files/my-object4");
    BlobInfo blobInfo4 = BlobInfo.newBuilder(blobId4).build();
    storage.create(blobInfo4, "foo".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();

    googleStorageClient.traverse(publisher, params);

    BlobId movedBlobId1 = BlobId.of("bucket", "processed/files/my-object1");
    BlobId movedBlobId2 = BlobId.of("bucket", "processed/files/my-object2");
    BlobId movedBlobId3 = BlobId.of("bucket", "processed/files/my-object3");
    BlobId movedBlobId4 = BlobId.of("bucket", "processed/files/my-object4");

    // each of these should've been deleted.
    assertNull(storage.get(blobId));
    assertNull(storage.get(blobId2));
    assertNull(storage.get(blobId3));
    assertNull(storage.get(blobId4));

    assertEquals("Hello, World!", new String(storage.get(movedBlobId1).getContent()));
    assertEquals("Hello!", new String(storage.get(movedBlobId2).getContent()));
    assertEquals("World!", new String(storage.get(movedBlobId3).getContent()));
    assertEquals("foo", new String(storage.get(movedBlobId4).getContent()));

    googleStorageClient.stop();

    assertEquals(4, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testMovingFilesAcrossBuckets() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");

    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "fileOptions", Map.of("moveToAfterProcessing", "gs://processed/")
    ));

    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "prefix-");

    BlobId blobId = BlobId.of("bucket", "files/my-object1");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello, World!".getBytes());

    BlobId blobId2 = BlobId.of("bucket", "files/my-object2");
    BlobInfo blobInfo2 = BlobInfo.newBuilder(blobId2).build();
    storage.create(blobInfo2, "Hello!".getBytes());

    BlobId blobId3 = BlobId.of("bucket", "files/my-object3");
    BlobInfo blobInfo3 = BlobInfo.newBuilder(blobId3).build();
    storage.create(blobInfo3, "World!".getBytes());

    BlobId blobId4 = BlobId.of("bucket", "files/my-object4");
    BlobInfo blobInfo4 = BlobInfo.newBuilder(blobId4).build();
    storage.create(blobInfo4, "foo".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();

    googleStorageClient.traverse(publisher, params);

    BlobId movedBlobId1 = BlobId.of("processed", "files/my-object1");
    BlobId movedBlobId2 = BlobId.of("processed", "files/my-object2");
    BlobId movedBlobId3 = BlobId.of("processed", "files/my-object3");
    BlobId movedBlobId4 = BlobId.of("processed", "files/my-object4");

    // each of these should've been deleted.
    assertNull(storage.get(blobId));
    assertNull(storage.get(blobId2));
    assertNull(storage.get(blobId3));
    assertNull(storage.get(blobId4));

    assertEquals("Hello, World!", new String(storage.get(movedBlobId1).getContent()));
    assertEquals("Hello!", new String(storage.get(movedBlobId2).getContent()));
    assertEquals("World!", new String(storage.get(movedBlobId3).getContent()));
    assertEquals("foo", new String(storage.get(movedBlobId4).getContent()));

    googleStorageClient.stop();

    assertEquals(4, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testGetFileContentStream() throws Exception {
    GoogleStorageClient storageClient = new GoogleStorageClient(
        ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    URI testURI = new URI("gs://bucket/hello.txt");

    BlobId blobId = BlobId.of("bucket", "hello.txt");
    BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
    storage.create(blobInfo, "Hello there.".getBytes());

    storageClient.setStorageForTesting(storage);
    storageClient.initializeForTesting();

    InputStream results = storageClient.getFileContentStream(testURI);

    assertEquals("Hello there.", new String(results.readAllBytes()));

    storageClient.stop();
  }


  @Test
  public void testPathsToSkip() throws Exception {
    /*
      gs://bucket/
      ├── root-file.txt          (published)
      └── subdir/
          └── skip-file.txt      (skipped)
    */
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("pathsToSkip", List.of("gs://bucket/subdir/"))
    ));
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "");

    BlobId rootFileId = BlobId.of("bucket", "root-file.txt");
    storage.create(BlobInfo.newBuilder(rootFileId).build(), "hello".getBytes());

    BlobId skipFileId = BlobId.of("bucket", "subdir/skip-file.txt");
    storage.create(BlobInfo.newBuilder(skipFileId).build(), "skipped".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(1, docs.size());
    assertEquals("gs://bucket/root-file.txt", docs.get(0).getString(FILE_PATH));

    googleStorageClient.stop();
  }

  private Set<String> publishedFromBucket(String start, Map<String, Object> connectorConfig, Map<String, Object> traversalSettings) throws Exception {
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient client = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    client.setStorageForTesting(storage);
    client.initializeForTesting();

    Map<String, Object> fullConfig = new HashMap<>(connectorConfig);
    fullConfig.put("traversal", traversalSettings);
    TraversalParams params = new TraversalParams(ConfigFactory.parseMap(fullConfig), URI.create(start), "");
    client.validateTraversal(params);
    client.traverse(publisher, params);

    Set<String> paths = new HashSet<>();
    messenger.getDocsSentForProcessing().forEach(doc -> paths.add(doc.getString(FILE_PATH)));
    assertEquals(paths.size(), messenger.getDocsSentForProcessing().size());
    return paths;
  }

  private void createNestedBlobs() {
    for (String name : List.of("1.txt", "a/2.txt", "a/x/3.txt", "b/4.txt", "c/5.txt")) {
      storage.create(BlobInfo.newBuilder(BlobId.of("bucket", name)).build(), name.getBytes());
    }
  }

  // Sibling listings wait for each other, so this only passes if they run at the same time.
  @Test
  public void testTraversalThreadsListDirectoriesInParallel() throws Exception {
    createNestedBlobs();
    Set<String> sequential = publishedFromBucket("gs://bucket/", Map.of(), Map.of());
    assertEquals(5, sequential.size());

    Storage realStorage = storage;
    CyclicBarrier siblings = new CyclicBarrier(3);
    AtomicInteger listings = new AtomicInteger();
    storage = mock(Storage.class, delegatesTo(realStorage));
    doAnswer(invocation -> {
      // the root is listed first, and a/x/ only after its parent
      int listing = listings.incrementAndGet();
      if (listing >= 2 && listing <= 4) {
        siblings.await(20, TimeUnit.SECONDS);
      }
      return realStorage.list(invocation.<String>getArgument(0), Arrays.copyOfRange(invocation.getArguments(), 1, invocation.getArguments().length, BlobListOption[].class));
    }).when(storage).list(anyString(), any(BlobListOption[].class));

    try {
      assertEquals(sequential, publishedFromBucket("gs://bucket/", Map.of(), Map.of("threadsPerPath", 3)));
    } finally {
      storage = realStorage;
    }
  }

  @Test
  public void testFlatListing() throws Exception {
    createNestedBlobs();
    Set<String> hierarchical = publishedFromBucket("gs://bucket/", Map.of(), Map.of());

    Storage realStorage = storage;
    storage = mock(Storage.class, delegatesTo(realStorage));
    try {
      assertEquals(hierarchical, publishedFromBucket("gs://bucket/", Map.of(), Map.of("listingMode", "flat")));
      // one listing covers every level
      verify(storage, times(1)).list(anyString(), any(BlobListOption[].class));
    } finally {
      storage = realStorage;
    }
  }

  // the Console and gsutil create "folder/" objects; the SDK reports them as regular blobs, not directories
  @Test
  public void testFolderPlaceholderNotPublishedOrMoved() throws Exception {
    for (String mode : List.of("hierarchical", "flat")) {
      String bucket = "placeholder-" + mode;
      storage.create(BlobInfo.newBuilder(BlobId.of(bucket, "data/")).build(), new byte[0]);
      storage.create(BlobInfo.newBuilder(BlobId.of(bucket, "data/a.txt")).build(), "a".getBytes());

      Map<String, Object> connectorConfig = Map.of("fileOptions", Map.of("moveToAfterProcessing", "gs://" + bucket + "/processed/"));

      assertEquals(mode, Set.of("gs://" + bucket + "/data/a.txt"), publishedFromBucket("gs://" + bucket + "/", connectorConfig, Map.of("listingMode", mode)));
      assertNotNull(mode, storage.get(BlobId.of(bucket, "data/")));
      assertNull(mode, storage.get(BlobId.of(bucket, "processed/data/")));
      assertNotNull(mode, storage.get(BlobId.of(bucket, "processed/data/a.txt")));
    }
  }

  @Test
  public void testMaxDocuments() throws Exception {
    createNestedBlobs();

    assertEquals(2, publishedFromBucket("gs://bucket/", Map.of(), Map.of("maxDocuments", 2)).size());
  }

  // a start directory in pathsToSkip used to be traversed anyway
  @Test
  public void testPathsToSkipOnTheStartDirectory() throws Exception {
    createNestedBlobs();

    assertEquals(Set.of(), publishedFromBucket("gs://bucket/a/", Map.of("filterOptions", Map.of("pathsToSkip", List.of("gs://bucket/a/"))), Map.of()));
  }

  @Test
  public void testPathsToSkipNoTrailingSlash() throws Exception {
    /*
      gs://bucket/
      ├── root-file.txt          (published)
      └── subdir/
          └── skip-file.txt      (skipped)
    */
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "filterOptions", Map.of("pathsToSkip", List.of("gs://bucket/subdir"))
    ));
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(connectorConfig, URI.create("gs://bucket/"), "");

    BlobId rootFileId = BlobId.of("bucket", "root-file.txt");
    storage.create(BlobInfo.newBuilder(rootFileId).build(), "hello".getBytes());

    BlobId skipFileId = BlobId.of("bucket", "subdir/skip-file.txt");
    storage.create(BlobInfo.newBuilder(skipFileId).build(), "skipped".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(1, docs.size());
    assertEquals("gs://bucket/root-file.txt", docs.get(0).getString(FILE_PATH));

    googleStorageClient.stop();
  }

  // ** NOTE: There is not a test for the lastModifiedCutoff here. Unfortunately, there doesn't appear to be an easy way
  // to create objects with a certain modification time (including trying to do so via Mockito). If this somehow changes
  // in the future it would be worth a revisit. **

  private static Map<String, byte[]> readAllFilesAsBytesWithMap(String folderPath) throws Exception {
    Map<String, byte[]> fileBytesMap = new LinkedHashMap<>();

    File folder = new File(folderPath);

    if (folder.exists() && folder.isDirectory()) {
      File[] files = folder.listFiles();
      if (files != null) {
        for (File file : files) {
          if (file.isFile()) {
            byte[] fileBytes = Files.readAllBytes(file.toPath());
            fileBytesMap.put(file.getName(), fileBytes);
          }
        }
      }
    } else {
      throw new IllegalArgumentException("Invalid folder path: " + folderPath);
    }

    return fileBytesMap;
  }

  // Object names that aren't valid in a URI (space, '%', '[', '#') used to abort the traversal. They are now published,
  // and the published path round-trips to the object for content fetches.
  @Test
  public void testSpecialCharacterNamesRoundTrip() throws Exception {
    Config cloudOptions = ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath"));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(cloudOptions);
    TraversalParams params = new TraversalParams(ConfigFactory.empty(), URI.create("gs://special/"), "");

    Map<String, String> objects = Map.of(
        "folder with space/a b.txt", "spaced",
        "100%[x]#.txt", "special",
        "plain.txt", "plain");
    objects.forEach((name, content) -> storage.create(BlobInfo.newBuilder(BlobId.of("special", name)).build(), content.getBytes()));

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, params);

    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(3, documents.size());

    for (Document doc : documents) {
      URI published = new URI(doc.getString(FILE_PATH));
      String name = published.getPath().substring(1);
      assertTrue(objects.containsKey(name));
      assertEquals(objects.get(name), new String(googleStorageClient.getFileContentStream(published).readAllBytes()));
    }
  }

  @Test
  public void testMoveFileDeletesSourceOnlyAfterCopyFinishes() throws Exception {
    Storage mockStorage = mock(Storage.class);
    CopyWriter copyWriter = mock(CopyWriter.class);
    when(mockStorage.copy(any(CopyRequest.class))).thenReturn(copyWriter);
    when(copyWriter.getResult()).thenReturn(mock(Blob.class));

    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    googleStorageClient.setStorageForTesting(mockStorage);
    googleStorageClient.initializeForTesting();

    googleStorageClient.moveFile(URI.create("gs://moves/data/a.csv"), URI.create("gs://moves/processed/"));

    InOrder inOrder = inOrder(copyWriter, mockStorage);
    inOrder.verify(copyWriter).getResult();
    inOrder.verify(mockStorage).delete(BlobId.of("moves", "data/a.csv"));
  }

  @Test
  public void testMoveFileKeepsSourceWhenCopyReturnsNothing() throws Exception {
    Storage mockStorage = mock(Storage.class);
    CopyWriter copyWriter = mock(CopyWriter.class);
    when(mockStorage.copy(any(CopyRequest.class))).thenReturn(copyWriter);
    when(copyWriter.getResult()).thenReturn(null);

    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    googleStorageClient.setStorageForTesting(mockStorage);
    googleStorageClient.initializeForTesting();

    assertThrows(IOException.class, () -> googleStorageClient.moveFile(URI.create("gs://moves/data/a.csv"), URI.create("gs://moves/processed/")));
    verify(mockStorage, never()).delete(any(BlobId.class));
  }

  @Test
  public void testMoveFileFolderWithoutTrailingSlash() throws Exception {
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    storage.create(BlobInfo.newBuilder(BlobId.of("moves", "data/a.csv")).build(), "a".getBytes());
    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();

    googleStorageClient.moveFile(URI.create("gs://moves/data/a.csv"), URI.create("gs://moves/processed"));

    assertNull(storage.get(BlobId.of("moves", "data/a.csv")));
    assertNull(storage.get(BlobId.of("moves", "processeddata/a.csv")));
    assertEquals("a", new String(storage.get(BlobId.of("moves", "processed/data/a.csv")).getContent()));
  }

  @Test
  public void testMoveFileFolderWithTrailingSlash() throws Exception {
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    storage.create(BlobInfo.newBuilder(BlobId.of("moves-slash", "data/a.csv")).build(), "a".getBytes());
    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();

    googleStorageClient.moveFile(URI.create("gs://moves-slash/data/a.csv"), URI.create("gs://moves-slash/processed/"));

    assertNull(storage.get(BlobId.of("moves-slash", "data/a.csv")));
    assertEquals("a", new String(storage.get(BlobId.of("moves-slash", "processed/data/a.csv")).getContent()));
  }

  // A bucket on its own is the root of that bucket, with or without a trailing '/'.
  @Test
  public void testMoveFileToRootOfAnotherBucket() throws Exception {
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();

    for (String folder : List.of("gs://root-dest", "gs://root-dest/")) {
      storage.create(BlobInfo.newBuilder(BlobId.of("root-source", "data/a.csv")).build(), "a".getBytes());
      googleStorageClient.moveFile(URI.create("gs://root-source/data/a.csv"), URI.create(folder));

      assertNull(storage.get(BlobId.of("root-source", "data/a.csv")));
      assertEquals("a", new String(storage.get(BlobId.of("root-dest", "data/a.csv")).getContent()));
      storage.delete(BlobId.of("root-dest", "data/a.csv"));
    }
  }

  // The root of the path's own bucket would land each file on its own key, and the move's delete would then destroy it.
  @Test
  public void testMoveTargetInsidePath() {
    GoogleStorageClient client = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));

    assertTrue(client.moveTargetInsidePath(URI.create("gs://b/data/"), URI.create("gs://b")));
    assertTrue(client.moveTargetInsidePath(URI.create("gs://b/data/"), URI.create("gs://b/")));
    assertTrue(client.moveTargetInsidePath(URI.create("gs://b/data/"), URI.create("gs://b/data")));
    assertTrue(!client.moveTargetInsidePath(URI.create("gs://b/data/"), URI.create("gs://b/done")));
    assertTrue(!client.moveTargetInsidePath(URI.create("gs://b/data/"), URI.create("gs://other")));
  }

  @Test
  public void testMissingObjectThrowsIOException() throws Exception {
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();

    assertThrows(IOException.class, () -> googleStorageClient.getFileContentStream(URI.create("gs://nowhere/missing.txt")));
  }

  // GCS bucket names may contain '_', which a hostname can't, so URIs are built from the authority.
  @Test
  public void testBucketNameWithUnderscore() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run1", "pipeline1");
    GoogleStorageClient googleStorageClient = new GoogleStorageClient(ConfigFactory.parseMap(Map.of(GOOGLE_SERVICE_KEY, "validPath")));
    storage.create(BlobInfo.newBuilder(BlobId.of("my_bucket", "folder/a b.txt")).build(), "a".getBytes());

    googleStorageClient.setStorageForTesting(storage);
    googleStorageClient.initializeForTesting();
    googleStorageClient.traverse(publisher, new TraversalParams(ConfigFactory.empty(), URI.create("gs://my_bucket/"), ""));

    List<Document> documents = messenger.getDocsSentForProcessing();
    assertEquals(1, documents.size());
    URI published = new URI(documents.get(0).getString(FILE_PATH));
    assertEquals("my_bucket", published.getAuthority());
    assertEquals("a", new String(googleStorageClient.getFileContentStream(published).readAllBytes()));
  }
}
