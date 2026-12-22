package com.kmwllc.lucille.opensearch.indexer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.kmwllc.lucille.core.IndexerRetryableException;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.Random;
import java.util.TreeMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Collections;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.opensearch.client.json.jackson.JacksonJsonpMapper;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.ErrorCause;
import org.opensearch.client.opensearch._types.FieldValue;
import org.opensearch.client.opensearch._types.VersionType;
import org.opensearch.client.opensearch._types.query_dsl.BoolQuery;
import org.opensearch.client.opensearch._types.query_dsl.Query;
import org.opensearch.client.opensearch._types.query_dsl.TermsQuery;
import org.opensearch.client.opensearch.core.BulkRequest;
import org.opensearch.client.opensearch.core.BulkResponse;
import org.opensearch.client.opensearch.core.DeleteByQueryRequest;
import org.opensearch.client.opensearch.core.DeleteByQueryResponse;
import org.opensearch.client.opensearch.core.bulk.BulkOperation;
import org.opensearch.client.opensearch.core.bulk.DeleteOperation;
import org.opensearch.client.opensearch.core.bulk.BulkResponseItem;
import org.opensearch.client.opensearch.core.bulk.IndexOperation;
import org.opensearch.client.opensearch.core.bulk.UpdateOperation;
import org.opensearch.client.opensearch.indices.OpenSearchIndicesClient;
import org.opensearch.client.transport.OpenSearchTransport;
import org.opensearch.client.transport.endpoints.BooleanResponse;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Event;
import com.kmwllc.lucille.core.Event.Type;
import com.kmwllc.lucille.core.IndexerException;
import com.kmwllc.lucille.core.IndexerContext;
import com.kmwllc.lucille.core.IndexerFailure;
import com.kmwllc.lucille.core.PendingSend;
import com.kmwllc.lucille.core.KafkaDocument;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.message.IndexerMessenger;
import com.kmwllc.lucille.message.MessengerException;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueFactory;

public class OpenSearchIndexerTest {

  private OpenSearchClient mockClient;
  private OpenSearchIndicesClient mockIndicesClient;

  @Before
  public void setup() throws IOException {
    setupOpenSearchClient();
  }

  private void setupOpenSearchClient() throws IOException {
    mockClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(mockClient.ping()).thenReturn(mockBooleanResponse);

    // make first call to validateConnection succeed but subsequent calls to fail
    Mockito.when(mockBooleanResponse.value()).thenReturn(true, false);

    BulkRequest.Builder mockRequestBuilder = Mockito.mock(BulkRequest.Builder.class);
    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
    BulkRequest mockBulkRequest = Mockito.mock(BulkRequest.class);
    Mockito.when(mockRequestBuilder.build()).thenReturn(mockBulkRequest);
    Mockito.when(mockClient.bulk(any(BulkRequest.class))).thenReturn(mockResponse);

    DeleteByQueryResponse mockDeleteByQueryResponse = Mockito.mock(DeleteByQueryResponse.class);
    when(mockClient.deleteByQuery(any(DeleteByQueryRequest.class))).thenReturn(mockDeleteByQueryResponse);
    when(mockDeleteByQueryResponse.failures()).thenReturn(new ArrayList<>());

    mockIndicesClient = Mockito.mock(OpenSearchIndicesClient.class);
    when(mockClient.indices()).thenReturn(mockIndicesClient);
  }

  /**
   * Tests that the indexer correctly polls completed documents from the destination topic and sends them to OpenSearch.
   *
   * @throws Exception
   */
  @Test
  public void testOpenSearchIndexer() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    assertEquals(2, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    for (int i = 1; i <= events.size(); i++) {
      assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      assertEquals(Event.Type.FINISH, events.get(i - 1).getType());
    }
  }

  // When childDocumentsField is not configured, children are not indexed with a warning and indexing still succeeds.
  @Test
  public void testIndexerWithChildDocsNoChildField() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    doc.addChild(Document.create("childDoc1", "test_run"));

    Document doc2 = Document.create("doc2", "test_run");
    Document childDoc2 = Document.create("childDoc2", "test_run");
    doc2.addChild(childDoc2);
    childDoc2.addChild(Document.create("child_childDoc2", "test_run"));

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    Assert.assertEquals(2, messenger.getSentEvents().size());
  }

  @Test
  public void testChildDocumentsIndexed() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/childDocuments.conf");

    Document child1 = Document.create("child1");
    child1.setField("child_field", "value1");

    Document child2 = Document.create("child2");
    child2.setField("child_field", "value2");

    Document parent = Document.create("parent1");
    parent.setField("parent_field", "parentValue");
    parent.addChild(child1);
    parent.addChild(child2);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(parent);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());

    Map<String, Object> indexed = asSent(captor.getValue().operations().get(0).index().document());

    // parent should still be indexed as appropriate (parent_field: parentValue)
    assertEquals("parentValue", indexed.get("parent_field"));
    // sanity checking we aren't using our children field to index
    assertFalse(indexed.containsKey(Document.CHILDREN_FIELD));

    List<Map<String, Object>> children = (List<Map<String, Object>>) indexed.get("children");
    assertEquals(2, children.size());
    assertEquals("value1", children.get(0).get("child_field"));
    assertEquals("value2", children.get(1).get("child_field"));

    assertEquals(1, messenger.getSentEvents().size());
    assertEquals(Event.Type.FINISH, messenger.getSentEvents().get(0).getType());
  }

  @Test
  public void testChildDocumentsFieldFilterApplied() throws Exception {
    TestMessenger messenger = new TestMessenger();
    // blacklist.conf blacklists "id", "ignoreField1", and "ignoreField2"
    Config config = ConfigFactory.load("OpenSearchIndexerTest/blacklist.conf")
        .withValue("indexer.opensearch.childDocumentsField", ConfigValueFactory.fromAnyRef("children"));

    Document child = Document.create("child1");
    child.setField("ignoreField1", "shouldBeRemoved");
    child.setField("normalField", "shouldBeKept");

    Document parent = Document.create("doc1");
    parent.addChild(child);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(parent);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());

    Map<String, Object> indexed = asSent(captor.getValue().operations().get(0).index().document());
    List<Map<String, Object>> children = (List<Map<String, Object>>) indexed.get("children");

    assertEquals(1, children.size());
    assertFalse(children.get(0).containsKey("id"));
    assertFalse(children.get(0).containsKey("ignoreField1"));
    assertEquals("shouldBeKept", children.get(0).get("normalField"));
  }

  @Test
  public void testChildDocumentsGrandchildrenStripped() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/childDocuments.conf");

    Document grandchild = Document.create("grandchild1");
    grandchild.setField("grandchild_field", "gcValue");

    Document child = Document.create("child1");
    child.setField("child_field", "childValue");
    child.addChild(grandchild);

    Document parent = Document.create("parent1");
    parent.addChild(child);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(parent);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());

    Map<String, Object> indexed = asSent(captor.getValue().operations().get(0).index().document());
    List<Map<String, Object>> children = (List<Map<String, Object>>) indexed.get("children");

    assertEquals(1, children.size());
    assertEquals("childValue", children.get(0).get("child_field"));

    // the child document should not have its own child - either through our children field
    // or through the specified "childDocumentsField".
    assertFalse(children.get(0).containsKey("children"));
    assertFalse(children.get(0).containsKey(Document.CHILDREN_FIELD));
  }

  @Test
  public void testOpensearchIndexerUpdate() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/updateConfig.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    assertEquals(2, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    for (int i = 1; i <= events.size(); i++) {
      assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      assertEquals(Event.Type.FINISH, events.get(i - 1).getType());
    }
  }

  // When the method throws an exception, all documents fail
  @Test
  public void testOpenSearchIndexerException() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/exception.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");
    Document doc4 = Document.create("doc4", "test_run");
    Document doc5 = Document.create("doc5", "test_run");

    OpenSearchIndexer indexer = new ErroringOpenSearchIndexer(config.getConfig("indexer"), messenger, mockClient, "testing");
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);
    messenger.sendForIndexing(doc4);
    messenger.sendForIndexing(doc5);
    indexer.run(5);

    List<Event> events = messenger.getSentEvents();
    assertEquals(5, events.size());
    for (int i = 1; i <= events.size(); i++) {
      assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      assertEquals(Event.Type.FAIL, events.get(i - 1).getType());
    }
  }

  // When specific documents have an error, they are returned by sendToIndex & the method does not throw an Exception
  @Test
  public void testOpensearchDocumentErrors() throws Exception {
    OpenSearchClient mockClient2 = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(mockClient2.ping()).thenReturn(mockBooleanResponse);

    // make first call to validateConnection succeed but subsequent calls to fail
    Mockito.when(mockBooleanResponse.value()).thenReturn(true, false);

    BulkRequest.Builder mockRequestBuilder = Mockito.mock(BulkRequest.Builder.class);
    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
    BulkRequest mockBulkRequest = Mockito.mock(BulkRequest.class);
    Mockito.when(mockRequestBuilder.build()).thenReturn(mockBulkRequest);
    Mockito.when(mockClient2.bulk(any(BulkRequest.class))).thenReturn(mockResponse);

    // mocking for the bulk response items and error causes
    BulkResponseItem mockItemDoc1 = Mockito.mock(BulkResponseItem.class);
    BulkResponseItem mockItemDoc2 = Mockito.mock(BulkResponseItem.class);
    BulkResponseItem mockItemDoc3 = Mockito.mock(BulkResponseItem.class);
    ErrorCause mockError = new ErrorCause.Builder().reason("mock reason").type("mock-type").build();
    Mockito.when(mockItemDoc1.error()).thenReturn(mockError);
    Mockito.when(mockItemDoc3.error()).thenReturn(mockError);

    when(mockItemDoc1.id()).thenReturn("doc1");
    when(mockItemDoc2.id()).thenReturn("doc2");
    // testing that the idOverride field doesn't prevent a document from being returned in failed docs
    // the "id" will be set to be the override field. The exception would be thrown (instead of adding to failed docs)
    // if the id returned here doesn't match the id the doc gets indexed with.
    when(mockItemDoc3.id()).thenReturn("something_else");

    List<BulkResponseItem> bulkResponseItems = Arrays.asList(mockItemDoc1, mockItemDoc2, mockItemDoc3);
    Mockito.when(mockResponse.items()).thenReturn(bulkResponseItems);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/testOverride.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");
    doc3.setField("other_id", "something_else");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient2);
    List<IndexerFailure> failedDocs = indexer.sendToIndex(PendingSend.of(List.of(doc, doc2, doc3)));
    assertEquals(2, failedDocs.size());
    assertTrue(failedDocs.stream().anyMatch(p -> p.document().equals(doc)));
    assertFalse(failedDocs.stream().anyMatch(p -> p.document().equals(doc2)));
    assertTrue(failedDocs.stream().anyMatch(p -> p.document().equals(doc3)));
  }

  @Test
  public void testValidateConnection() throws Exception {
    OpenSearchClient mockFailPingClient = Mockito.mock(OpenSearchClient.class);
    when(mockFailPingClient.ping()).thenThrow(RuntimeException.class);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    assertTrue(indexer.validateConnection()); // should only work the first time with the mockClient
    assertFalse(indexer.validateConnection());
    assertFalse(indexer.validateConnection());

    OpenSearchIndexer bypassClientIndexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, true, "testing", null));
    Assert.assertTrue(bypassClientIndexer.validateConnection());

    OpenSearchIndexer failPingClientIndexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockFailPingClient);
    Assert.assertFalse(failPingClientIndexer.validateConnection());
  }

  @Test
  public void testMultipleBatches() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");
    Document doc4 = Document.create("doc4", "test_run");
    Document doc5 = Document.create("doc5", "test_run");

    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);
    messenger.sendForIndexing(doc4);
    messenger.sendForIndexing(doc5);
    indexer.run(5);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(
        BulkRequest.class);

    verify(mockClient, times(3)).bulk(bulkRequestArgumentCaptor.capture());

    List<BulkRequest> bulkRequestValue = bulkRequestArgumentCaptor.getAllValues();
    assertEquals(3, bulkRequestValue.size());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();

    assertEquals(doc5.getId(), indexRequest.id());
    assertEquals("lucille-default", indexRequest.index());
    assertEquals(5, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testMultipleBatchesIndexField() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batchingIndexOverride.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document doc = Document.create("doc1", "test_run");
    doc.setField("index", "i1");
    Document doc2 = Document.create("doc2", "test_run");
    doc2.setField("index", "i1");
    Document doc3 = Document.create("doc3", "test_run");
    doc3.setField("index", "i1");
    Document doc4 = Document.create("doc4", "test_run");
    doc4.setField("index", "i1");
    Document doc5 = Document.create("doc5", "test_run");
    doc5.setField("index", "i1");

    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);
    messenger.sendForIndexing(doc4);
    messenger.sendForIndexing(doc5);
    indexer.run(5);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(
        BulkRequest.class);

    verify(mockClient, times(3)).bulk(bulkRequestArgumentCaptor.capture());

    List<BulkRequest> bulkRequestValue = bulkRequestArgumentCaptor.getAllValues();
    assertEquals(3, bulkRequestValue.size());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();

    assertEquals(doc5.getId(), indexRequest.id());
    assertEquals(doc5.getString("index"), indexRequest.index());
    assertEquals(5, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testMultipleBatchesSeparateIndexFields() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batchingIndexOverride.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document doc = Document.create("doc1", "test_run");
    doc.setField("index", "i1");
    Document doc2 = Document.create("doc2", "test_run");
    doc2.setField("index", "i1");
    Document doc3 = Document.create("doc3", "test_run");
    doc3.setField("index", "i2");
    Document doc4 = Document.create("doc4", "test_run");
    doc4.setField("index", "i2");
    Document doc5 = Document.create("doc5", "test_run");
    doc5.setField("index", "i3");

    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);
    messenger.sendForIndexing(doc4);
    messenger.sendForIndexing(doc5);
    indexer.run(5);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(
        BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    List<BulkRequest> bulkRequestValue = bulkRequestArgumentCaptor.getAllValues();
    assertEquals(1, bulkRequestValue.size());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();

    assertEquals(doc.getId(), indexRequest.id());
    assertEquals(doc.getString("index"), indexRequest.index());
    assertEquals(5, messenger.getSentEvents().size());

    assertEquals(doc.getString("index"), requests.get(0).index().index());
    assertEquals(doc2.getString("index"), requests.get(1).index().index());
    assertEquals(doc3.getString("index"), requests.get(2).index().index());
    assertEquals(doc4.getString("index"), requests.get(3).index().index());
    assertEquals(doc5.getString("index"), requests.get(4).index().index());
    assertEquals(doc.getId(), requests.get(0).index().id());
    assertEquals(doc2.getId(), requests.get(1).index().id());
    assertEquals(doc3.getId(), requests.get(2).index().id());
    assertEquals(doc4.getId(), requests.get(3).index().id());
    assertEquals(doc5.getId(), requests.get(4).index().id());

    List<Event> events = messenger.getSentEvents();
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }



  @Test
  public void testSameIdSequencesInOneBatchResolveToLastWrite() throws Exception {
    // Longer same-id sequences in one batch than the add/delete/add case: the id must resolve to the LAST operation,
    // whichever kind it is (a delete-final sequence must leave no upload; an add-final one must carry the latest add's
    // content, never an earlier add's). "aN" is an add carrying version N, "d" is a delete.
    List<List<String>> sequences = List.of(
        List.of("a1", "d"),
        List.of("d", "a1"),
        List.of("d", "a1", "d"),
        List.of("a1", "a2", "a3"),
        List.of("d", "d"),
        List.of("a1", "d", "a2", "d"),
        List.of("a1", "d", "a2", "d", "a3"),
        List.of("d", "a1", "d", "a2", "d", "a3", "d"));
    for (List<String> sequence : sequences) {
      List<String> ops = new ArrayList<>();
      sequence.forEach(op -> ops.add("doc1:" + op));
      assertBatchResolvesToLastWritePerId(ops);
    }
  }

  @Test
  public void testLongRandomSameIdSequenceInOneBatchResolvesToLastWrite() throws Exception {
    // A long, seeded-random run of adds and deletes over a few ids, interleaved in one batch. Each id must resolve to its
    // own last operation, independent of the other ids' operations between them.
    Random random = new Random(42);
    String[] ids = {"doc1", "doc2", "doc3"};
    List<String> ops = new ArrayList<>();
    for (int version = 1; version <= 40; version++) {
      String id = ids[random.nextInt(ids.length)];
      ops.add(id + (random.nextInt(3) == 0 ? ":d" : ":a" + version));
    }
    assertBatchResolvesToLastWritePerId(ops);
  }

  // Sends one document per op ("<id>:a<version>" for an add carrying that version, "<id>:d" for a delete) through a
  // single batch, then checks that each id was sent exactly once, and as the last operation submitted for it: the
  // latest add's version, or a delete when the last operation was a delete.
  private void assertBatchResolvesToLastWritePerId(List<String> ops) throws Exception {
    Mockito.clearInvocations(mockClient);
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(ops.size()));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    // The model: the final state of each id is its last operation (null means deleted).
    Map<String, String> expected = new TreeMap<>();
    for (String op : ops) {
      String id = op.substring(0, op.indexOf(':'));
      String kind = op.substring(op.indexOf(':') + 1);
      Document doc = Document.create(id, "test_run");
      if (kind.equals("d")) {
        doc.setField("deleted", "true");
        expected.put(id, null);
      } else {
        doc.setField("version", kind.substring(1));
        expected.put(id, kind.substring(1));
      }
      messenger.sendForIndexing(doc);
    }

    indexer.run(ops.size());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, Mockito.atLeast(1)).bulk(captor.capture());
    Map<String, String> actual = new TreeMap<>();
    int operationCount = 0;
    for (BulkRequest request : captor.getAllValues()) {
      for (BulkOperation operation : request.operations()) {
        operationCount++;
        if (operation.isIndex()) {
          actual.put(operation.index().id(), (String) asSent(operation.index().document()).get("version"));
        } else {
          assertTrue("only index and delete operations are expected", operation.isDelete());
          actual.put(operation.delete().id(), null);
        }
      }
    }
    assertEquals("each id must be sent exactly once for sequence " + ops, expected.size(), operationCount);
    assertEquals("final state must match the last operation per id for sequence " + ops, expected, actual);
  }

  @Test
  public void testSameIdAddDeleteAddInOneBatch() throws Exception {
    // add, delete, then re-add the SAME id in one batch. OpenSearchIndexer collapses a batch per id (last write wins):
    // each operation removes the id from the opposite set, so an id ends up in either the upload set or the delete set,
    // never both. The final operation here is the re-add, so the id resolves to a single upload (carrying the latest
    // version) and no delete — the correct final state. This mirrors SolrIndexerTest.testSolrIndexerAddDeleteAdd, but
    // asserts the collapsed result rather than Solr's in-order replay, since the two indexers reach the correct final
    // state by different means.
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(3));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document add1 = Document.create("doc1", "test_run");
    add1.setField("version", "1");
    Document delete = Document.create("doc1", "test_run");
    delete.setField("deleted", "true");
    Document add2 = Document.create("doc1", "test_run");
    add2.setField("version", "2");

    messenger.sendForIndexing(add1);
    messenger.sendForIndexing(delete);
    messenger.sendForIndexing(add2);

    indexer.run(3);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    // The collapse leaves a single upload for the id and no delete, so one bulk request with one index operation.
    verify(mockClient, times(1)).bulk(captor.capture());
    verify(mockClient, never()).deleteByQuery(any(DeleteByQueryRequest.class));

    List<BulkOperation> operations = captor.getValue().operations();
    assertEquals(1, operations.size());
    BulkOperation operation = operations.get(0);
    assertNotNull("the id must resolve to an upload, not a delete, since the last operation was a re-add",
        operation.index());
    assertEquals("doc1", operation.index().id());
    // The surviving upload is the second add (version 2), not the first.
    Map<String, Object> indexed = asSent(operation.index().document());
    assertEquals("2", indexed.get("version"));
  }

  @Test
  public void testDeletion() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    Document doc3MarkedDeleted = Document.create("doc3", "test_run");
    doc3MarkedDeleted.setField("deleted", "true");
    Document doc4 = Document.create("doc4", "test_run");

    Document doc5 = Document.create("doc5", "test_run");
    Document doc6MarkedDeleted = Document.create("doc6", "test_run");
    doc6MarkedDeleted.setField("deleted", "true");

    Document doc7 = Document.create("doc7", "test_run");
    Document doc8DelByQuery = Document.create("doc8", "test_run");
    doc8DelByQuery.setField("deleted", "true");
    doc8DelByQuery.setField("field", "field");
    doc8DelByQuery.setField("value", "value");

    Document doc9MarkedDeleted = Document.create("doc9", "test_run");
    doc9MarkedDeleted.setField("deleted", "true");
    Document doc10DelByQuery = Document.create("doc10", "test_run");
    doc10DelByQuery.setField("deleted", "true");
    doc10DelByQuery.setField("field", "field");
    doc10DelByQuery.setField("value", "value");

    // batch 1
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    // batch 2
    messenger.sendForIndexing(doc3MarkedDeleted);
    messenger.sendForIndexing(doc4);
    // batch 3
    messenger.sendForIndexing(doc5);
    messenger.sendForIndexing(doc6MarkedDeleted);
    // batch 4
    messenger.sendForIndexing(doc7);
    messenger.sendForIndexing(doc8DelByQuery);
    // batch 5
    messenger.sendForIndexing(doc9MarkedDeleted);
    messenger.sendForIndexing(doc10DelByQuery);

    indexer.run(10);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(
        BulkRequest.class);
    ArgumentCaptor<DeleteByQueryRequest> deleteByQueryRequestArgumentCaptor = ArgumentCaptor.forClass(DeleteByQueryRequest.class);

    // batch 1 -> one bulk req to upload both
    // batch 2 -> one bulk req to delete, one bulk req to upload
    // batch 3 -> one bulk req to upload, one bulk req to delete
    // batch 4 -> one bulk req to upload, one delByQuery req
    // batch 5 -> one bulk req to delete, one delByQuery req
    verify(mockClient, times(7)).bulk(bulkRequestArgumentCaptor.capture());
    verify(mockClient, times(2)).deleteByQuery(deleteByQueryRequestArgumentCaptor.capture());

    // checking bulk request types and id
    List<BulkRequest> bulkRequestValue = bulkRequestArgumentCaptor.getAllValues();
    assertEquals("doc1", bulkRequestValue.get(0).operations().get(0).index().id());
    assertEquals("doc2", bulkRequestValue.get(0).operations().get(1).index().id());
    assertEquals("doc4", bulkRequestValue.get(1).operations().get(0).index().id());
    assertEquals("doc3", bulkRequestValue.get(2).operations().get(0).delete().id());
    assertEquals("doc5", bulkRequestValue.get(3).operations().get(0).index().id());
    assertEquals("doc6", bulkRequestValue.get(4).operations().get(0).delete().id());
    assertEquals("doc7", bulkRequestValue.get(5).operations().get(0).index().id());
    assertEquals("doc9", bulkRequestValue.get(6).operations().get(0).delete().id());

    // checking delByQuery has the remainder of the documents 8 and 10
    List<DeleteByQueryRequest> deleteByQueryRequestValue = deleteByQueryRequestArgumentCaptor.getAllValues();
    assertEquals(2, deleteByQueryRequestValue.size());
    // checking each request
    for (DeleteByQueryRequest deleteByQueryRequest : deleteByQueryRequestValue) {
      assert deleteByQueryRequest.query() != null;
      BoolQuery query = deleteByQueryRequest.query().bool();
      // check that we did not set filter, must or mustnot
      assertEquals(0,query.filter().size());
      assertEquals(0, query.must().size());
      assertEquals(0, query.mustNot().size());

      // we expect 1 termsQuery for each deleteByQueryRequest
      List<Query> queries = query.should();
      assertEquals(1, queries.size());
      TermsQuery termsQuery = queries.get(0).terms();

      // check that the terms and fieldValue is what we expect from doc8 and doc10
      assertEquals("field", termsQuery.field());
      List<FieldValue> fieldValues = termsQuery.terms().value();
      assertEquals(1, fieldValues.size());
      assertEquals("value", fieldValues.get(0).stringValue());
    }
  }

  @Test
  public void testDeleteByQuery() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/testDeleteByQuery.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document doc1DelByQuery = Document.create("doc1", "test_run");
    doc1DelByQuery.setField("deleted", "true");
    doc1DelByQuery.setField("field", "doc1field");
    doc1DelByQuery.setField("value", "doc1value");

    Document doc1v2DelByQuery = Document.create("doc1v2", "test_run");
    doc1v2DelByQuery.setField("deleted", "true");
    doc1v2DelByQuery.setField("field", "doc1field");
    doc1v2DelByQuery.setField("value", "doc1v2value");

    Document doc2DelByQuery = Document.create("doc2", "test_run");
    doc2DelByQuery.setField("deleted", "true");
    doc2DelByQuery.setField("field", "doc2field");
    doc2DelByQuery.setField("value", "doc2value");

    messenger.sendForIndexing(doc1DelByQuery);
    messenger.sendForIndexing(doc1v2DelByQuery);
    messenger.sendForIndexing(doc2DelByQuery);

    indexer.run(3);

    ArgumentCaptor<DeleteByQueryRequest> deleteByQueryRequestArgumentCaptor = ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(mockClient, times(1)).deleteByQuery(deleteByQueryRequestArgumentCaptor.capture());

    assertEquals(1, deleteByQueryRequestArgumentCaptor.getAllValues().size());
    DeleteByQueryRequest deleteByQueryRequestValue = deleteByQueryRequestArgumentCaptor.getAllValues().get(0);
    assert deleteByQueryRequestValue.query() != null;
    BoolQuery query = deleteByQueryRequestValue.query().bool();
    assertEquals("1", query.minimumShouldMatch());

    // check that bool query does not contain any filter/must/mustnots
    assertEquals(0,query.filter().size());
    assertEquals(0, query.must().size());
    assertEquals(0, query.mustNot().size());

    // we expect 2 termQueries doc1field and doc2field
    List<Query> queries = query.should();
    assertEquals(2, queries.size());
    TermsQuery query1 = queries.get(0).terms();
    TermsQuery query2 = queries.get(1).terms();

    assertEquals("doc1field", query1.field());
    assertEquals("doc2field", query2.field());

    List<FieldValue> fieldValues1 = query1.terms().value();
    List<FieldValue> fieldValues2 = query2.terms().value();
    assertEquals(2, fieldValues1.size());
    assertEquals(1, fieldValues2.size());

    assertEquals("doc1value", fieldValues1.get(0).stringValue());
    assertEquals("doc1v2value", fieldValues1.get(1).stringValue());
    assertEquals("doc2value", fieldValues2.get(0).stringValue());
  }

  // A delete-by-query applies only to documents before it in the batch: "delete the children of P" followed by P's new
  // children must not delete the new children.
  @Test
  public void testDeleteByQueryKeepsBatchOrder() throws Exception {
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/batching.conf").getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document oldChild = Document.create("oldChild");
    oldChild.setField("parent", "P");
    Document deleteChildren = Document.create("deleteChildren");
    deleteChildren.setField("deleted", "true");
    deleteChildren.setField("field", "parent");
    deleteChildren.setField("value", "P");
    Document newChild = Document.create("newChild");
    newChild.setField("parent", "P");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(oldChild, deleteChildren, newChild))).isEmpty());

    InOrder inOrder = Mockito.inOrder(mockClient, mockIndicesClient);
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));
    inOrder.verify(mockIndicesClient).refresh(any(Function.class));
    inOrder.verify(mockClient).deleteByQuery(any(DeleteByQueryRequest.class));
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(2)).bulk(captor.capture());
    verify(mockClient, times(1)).deleteByQuery(any(DeleteByQueryRequest.class));
    assertEquals("oldChild", captor.getAllValues().get(0).operations().get(0).index().id());
    assertEquals(1, captor.getAllValues().get(1).operations().size());
    assertEquals("newChild", captor.getAllValues().get(1).operations().get(0).index().id());
  }

  // Several delete-by-query documents, with several writes between them: each one sends the writes before it, then
  // its query, and the writes after it go in the next bulk.
  @Test
  public void testMultipleDeleteByQueriesKeepBatchOrder() throws Exception {
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/batching.conf").getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    List<Document> batch = new ArrayList<>();
    for (String id : List.of("add1", "add2", "dbq1", "add3", "add4", "dbq2", "add5", "add6")) {
      Document doc = Document.create(id);
      if (id.startsWith("dbq")) {
        doc.setField("deleted", "true");
        doc.setField("field", "parent");
        doc.setField("value", id);
      }
      batch.add(doc);
    }
    assertTrue(indexer.sendToIndex(PendingSend.of(batch)).isEmpty());

    InOrder inOrder = Mockito.inOrder(mockClient, mockIndicesClient);
    for (int i = 0; i < 2; i++) {
      inOrder.verify(mockClient).bulk(any(BulkRequest.class));
      inOrder.verify(mockIndicesClient).refresh(any(Function.class));
      inOrder.verify(mockClient).deleteByQuery(any(DeleteByQueryRequest.class));
    }
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(3)).bulk(captor.capture());
    verify(mockClient, times(2)).deleteByQuery(any(DeleteByQueryRequest.class));
    List<List<String>> idsPerBulk = new ArrayList<>();
    for (BulkRequest request : captor.getAllValues()) {
      List<String> ids = new ArrayList<>();
      request.operations().forEach(op -> ids.add(op.index().id()));
      idsPerBulk.add(ids);
    }
    assertEquals(List.of(List.of("add1", "add2"), List.of("add3", "add4"), List.of("add5", "add6")), idsPerBulk);
  }

  // A failed refresh before a delete-by-query is retryable, like a failed delete-by-query.
  @Test
  public void testRefreshFailureBeforeDeleteByQueryIsRetryable() throws Exception {
    when(mockIndicesClient.refresh(any(Function.class))).thenThrow(new IOException("Connection refused"));
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/batching.conf").getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("deleted", "true");
    doc.setField("field", "parent");
    doc.setField("value", "P");

    IndexerRetryableException exc =
        assertThrows(IndexerRetryableException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc))));
    assertEquals(IndexerRetryableException.UNKNOWN_STATUS_CODE, exc.getStatusCode());
    verify(mockClient, never()).deleteByQuery(any(DeleteByQueryRequest.class));
  }

  @Test
  public void testDeleteUsesIdOverride() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf")
        .withValue("indexer.idOverrideField", ConfigValueFactory.fromAnyRef("other_id"));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document deletedDoc = Document.create("doc-original", "test_run");
    deletedDoc.setField("other_id", "doc-override");
    deletedDoc.setField("deleted", "true");

    messenger.sendForIndexing(deletedDoc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());
    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    assertEquals(1, br.operations().size());
    // delete path should use id override just like index/update paths.
    assertNotNull(br.operations().get(0).delete());
    assertEquals("doc-override", br.operations().get(0).delete().id());
  }

  @Test
  public void testDeletionMarkerFieldAndValue() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf")
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("file_expired"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document expiredDoc = Document.create("doc-expired", "test_run");
    // deletion marker check uses getString(), so boolean true matches "true".
    expiredDoc.setField("file_expired", true);

    messenger.sendForIndexing(expiredDoc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());
    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    assertEquals(1, br.operations().size());
    assertNotNull(br.operations().get(0).delete());
    assertEquals("doc-expired", br.operations().get(0).delete().id());
  }

  @Test
  public void testOpenSearchIndexerNestedJson() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode jsonNode = mapper.readTree("{\"a\": [{\"aa\":1}, {\"aa\": 2}] }");
    doc.setField("myJsonField", jsonNode);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();

    Map<String, Object> map = asSent(indexRequest.document());

    assertEquals(doc.getId(), indexRequest.id());
    assertEquals(doc.asMap().get("myJsonField"), map.get("myJsonField"));

    assertEquals(1, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testOpenSearchIndexerNestedJsonMultivalued() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode jsonNode = mapper.readTree("{\"a\": [{\"aa\":1}, {\"aa\": 2}] }");
    doc.setField("myJsonField", jsonNode);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    assertEquals(doc.getId(), map.get("id"));
    assertEquals(doc.asMap().get("myJsonField"), map.get("myJsonField"));

    assertEquals(1, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testOpenSearchIndexerNestedJsonWithObjects() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode jsonNode = mapper.readTree("{\"a\": {\"aa\":1}, \"b\":{\"ab\": 2} }");
    doc.setField("myJsonField", jsonNode);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    assertEquals(doc.getId(), map.get("id"));
    assertEquals(doc.asMap().get("myJsonField"), map.get("myJsonField"));

    assertEquals(1, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testRouting() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/routing.conf");

    Document doc = Document.create("doc1");
    doc.setField("routing", "routing1");
    doc.setField("field1", "value1");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    assertEquals("doc1", indexRequest.id());

    // routing has been set appropriately even though routing field has been deleted by blacklist
    // note that id has also been deleted from the document, but the id is still passed to the OpenSearch Index
    // to id documents. Can be found as the field "_id"
    assertEquals("routing1", indexRequest.routing());
    assertEquals(Map.of("field1", "value1"), map);
  }

  @Test
  public void testRoutingAndUpdate() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/routingAndUpdate.conf");

    Document doc = Document.create("doc1");
    doc.setField("routing", "routing1");
    doc.setField("field1", "value1");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    UpdateOperation updateRequest = requests.get(0).update();

    assertEquals("doc1", updateRequest.id());
    assertEquals("routing1", updateRequest.routing());
  }

  @Test
  public void testDocumentVersioningWithVersionField() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/versioning.conf")
        .withValue("indexer.opensearch.versionField", ConfigValueFactory.fromAnyRef("my_version_field"));

    Document doc = Document.create("doc1");
    doc.setField("my_version_field", 12345L);
    doc.setField("field1", "value1");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);
    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    assertEquals("doc1", indexRequest.id());
    assertEquals(Long.valueOf(12345L), indexRequest.version());
    assertEquals(VersionType.ExternalGte, indexRequest.versionType());
    // asSent parses the JSON sent, which reads a number that fits in an int as an Integer
    assertEquals(Map.of("id", "doc1", "my_version_field", 12345, "field1", "value1"), map);
  }

  @Test
  public void testDocumentVersioningWithVersionFieldMissingInDoc() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/versioning.conf")
        .withValue("indexer.opensearch.versionField", ConfigValueFactory.fromAnyRef("my_version_field"));

    Document doc = Document.create("doc1");
    doc.setField("field1", "value1");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);
    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();

    assertEquals("doc1", indexRequest.id());
    // Should be null because field is missing and it's not a KafkaDocument
    assertEquals(null, indexRequest.version());
  }

  @Test
  public void testConstructorWithVersionFieldAndNoVersionType() {
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.opensearch.versionField", ConfigValueFactory.fromAnyRef("my_version_field"));
    TestMessenger messenger = new TestMessenger();
    assertThrows(IllegalArgumentException.class, () -> new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  @Test
  public void testDocumentVersioning() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/versioning.conf");

    KafkaDocument doc = new KafkaDocument(
        new ObjectMapper().createObjectNode()
            .put("id", "doc1")
            .put("field1", "value1"));
    doc.setKafkaMetadata("testing", 0, 100, null);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);
    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    Long expectedVersion = Long.valueOf(100);
    assertEquals("doc1", indexRequest.id());
    assertEquals(expectedVersion, indexRequest.version());
    assertEquals(VersionType.ExternalGte, indexRequest.versionType());
    assertEquals(Map.of("id", "doc1", "field1", "value1"), map);
  }

  @Test
  public void testUpdateWithExternalVersionTypeFails() {
    // a version on a bulk update action is rejected by the engine with a 400, so the combination fails at startup
    for (String type : List.of("External", "ExternalGte", "external_gte")) {
      Config config = ConfigFactory.load("OpenSearchIndexerTest/versioningUpdate.conf")
          .withValue("indexer.opensearch.versionType", ConfigValueFactory.fromAnyRef(type));
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
          () -> new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient));
      assertTrue(e.getMessage().contains("opensearch.update"));
      assertTrue(e.getMessage().contains("opensearch.versionType"));
    }
  }

  @Test
  public void testUpdateWithInternalVersionTypeSendsNoVersion() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/versioningUpdate.conf")
        .withValue("indexer.opensearch.versionType", ConfigValueFactory.fromAnyRef("Internal"));

    KafkaDocument doc = new KafkaDocument(
        new ObjectMapper().createObjectNode()
            .put("id", "doc1")
            .put("field1", "value1"));
    doc.setKafkaMetadata("testing", 0, 100, null);

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    UpdateOperation updateRequest = bulkRequestArgumentCaptor.getValue().operations().get(0).update();
    assertEquals("doc1", updateRequest.id());
    assertNull(updateRequest.version());
    assertNull(updateRequest.versionType());
  }

  // A delete by id carries the delete document's routingField value, as an upload does, so it reaches the shard that
  // holds the document. A delete document without the field is sent without routing.
  @Test
  public void testDeleteByIdRouting() throws Exception {
    Config config = ConfigFactory.load("OpenSearchIndexerTest/routing.conf")
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("deleted"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"))
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document routed = Document.create("doc1");
    routed.setField("routing", "parent1");
    routed.setField("deleted", "true");
    Document unrouted = Document.create("doc2");
    unrouted.setField("deleted", "true");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(routed, unrouted))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    List<BulkOperation> operations = captor.getValue().operations();
    assertEquals(2, operations.size());
    assertEquals("doc1", operations.get(0).delete().id());
    assertEquals("parent1", operations.get(0).delete().routing());
    assertEquals("doc2", operations.get(1).delete().id());
    assertNull(operations.get(1).delete().routing());
  }

  // Without routingField, a delete by id is sent without routing even if the document has a field named routing.
  @Test
  public void testDeleteByIdNoRoutingField() throws Exception {
    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("routing", "parent1");
    doc.setField("deleted", "true");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    assertNull(captor.getValue().operations().get(0).delete().routing());
  }

  private static Config versionedDeleteConfig() {
    return ConfigFactory.load("OpenSearchIndexerTest/versioning.conf")
        .withValue("indexer.opensearch.versionField", ConfigValueFactory.fromAnyRef("my_version_field"))
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("deleted"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"));
  }

  // A delete by id carries the document's opensearch.versionField value, with opensearch.versionType.
  @Test
  public void testVersionedDeleteById() throws Exception {
    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("my_version_field", 12345L);
    doc.setField("deleted", "true");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    DeleteOperation delete = captor.getValue().operations().get(0).delete();
    assertEquals("doc1", delete.id());
    assertEquals(Long.valueOf(12345L), delete.version());
    assertEquals(VersionType.ExternalGte, delete.versionType());
  }

  // A delete without opensearch.versionField is unversioned, and never takes its version from the Kafka offset, which is
  // not comparable to a versionField value.
  @Test
  public void testUnversionedDeleteById() throws Exception {
    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("deleted", "true");
    KafkaDocument kafkaDoc = new KafkaDocument(
        new ObjectMapper().createObjectNode()
            .put("id", "doc2")
            .put("deleted", "true"));
    kafkaDoc.setKafkaMetadata("testing", 0, 100, null);
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc, kafkaDoc))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    List<BulkOperation> operations = captor.getValue().operations();
    assertEquals(2, operations.size());
    for (BulkOperation operation : operations) {
      assertNull(operation.delete().version());
      assertNull(operation.delete().versionType());
    }
  }

  // Without opensearch.versionType, a delete is unversioned even when the document has a version-like field.
  @Test
  public void testDeleteByIdWithoutVersionType() throws Exception {
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batching.conf");
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("my_version_field", 12345L);
    doc.setField("deleted", "true");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    assertNull(captor.getValue().operations().get(0).delete().version());
    assertNull(captor.getValue().operations().get(0).delete().versionType());
  }

  // Stubs the delete bulk to reject doc1 with the given status.
  private void rejectDeleteWith(int status) throws Exception {
    BulkResponse response = Mockito.mock(BulkResponse.class);
    BulkResponseItem item = Mockito.mock(BulkResponseItem.class);
    when(item.id()).thenReturn("doc1");
    when(item.status()).thenReturn(status);
    when(item.error()).thenReturn(new ErrorCause.Builder().reason("rejected").type("version_conflict_engine_exception").build());
    when(response.errors()).thenReturn(true);
    when(response.items()).thenReturn(List.of(item));
    when(mockClient.bulk(any(BulkRequest.class))).thenReturn(response);
  }

  private static Document deleteDoc(Long version) {
    Document doc = Document.create("doc1");
    if (version != null) {
      doc.setField("my_version_field", version);
    }
    doc.setField("deleted", "true");
    return doc;
  }

  // A 409 on a versioned delete means the index already holds that version or a newer one, so the delete succeeds.
  @Test
  public void testStaleVersionedDeleteSucceeds() throws Exception {
    rejectDeleteWith(409);
    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(deleteDoc(1L)))).isEmpty());
  }

  // Any other error on a versioned delete still fails the delete, with the item's status.
  @Test
  public void testVersionedDeleteOtherErrorFails() throws Exception {
    rejectDeleteWith(400);
    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    Document delete = deleteDoc(1L);

    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(delete)));
    assertEquals(1, failures.size());
    assertSame(delete, failures.get(0).document());
    assertEquals(400, ((IndexerRetryableException) failures.get(0).cause()).getStatusCode());
  }

  // A 409 counts as success only for a delete sent with a version.
  @Test
  public void testUnversionedDeleteConflictFails() throws Exception {
    rejectDeleteWith(409);
    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document delete = deleteDoc(null);

    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(delete)));
    assertEquals(1, failures.size());
    assertSame(delete, failures.get(0).document());
    assertEquals(409, ((IndexerRetryableException) failures.get(0).cause()).getStatusCode());
  }

  // A versioned delete whose response is lost is sent again by the retry, although OpenSearch applied it. Under External
  // the replay has the same version as the delete it repeats, so OpenSearch rejects it (409); that must not fail the batch.
  @Test
  public void testReplayedVersionedDeleteSucceeds() throws Exception {
    OpenSearchClient replayClient = Mockito.mock(OpenSearchClient.class);
    BooleanResponse pingResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(pingResponse.value()).thenReturn(true);
    Mockito.when(replayClient.ping()).thenReturn(pingResponse);
    Mockito.when(replayClient.indices()).thenReturn(Mockito.mock(OpenSearchIndicesClient.class));

    BulkResponse conflict = Mockito.mock(BulkResponse.class);
    BulkResponseItem item = Mockito.mock(BulkResponseItem.class);
    when(item.id()).thenReturn("doc1");
    when(item.status()).thenReturn(409);
    when(item.error()).thenReturn(new ErrorCause.Builder().reason("version conflict").type("version_conflict_engine_exception").build());
    when(conflict.errors()).thenReturn(true);
    when(conflict.items()).thenReturn(List.of(item));
    // the first delete is applied but its response is lost, so the batch is retried
    Mockito.when(replayClient.bulk(any(BulkRequest.class)))
        .thenThrow(new IOException("Connection reset"))
        .thenReturn(conflict);
    DeleteByQueryResponse noFailures = Mockito.mock(DeleteByQueryResponse.class);
    Mockito.when(noFailures.failures()).thenReturn(new ArrayList<>());
    Mockito.when(replayClient.deleteByQuery(any(DeleteByQueryRequest.class))).thenReturn(noFailures);

    TestMessenger messenger = new TestMessenger();
    Config config = versionedDeleteConfig()
        .withValue("indexer.opensearch.versionType", ConfigValueFactory.fromAnyRef("External"))
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2))
        .withValue("indexer.deleteByQuery.fieldNameField", ConfigValueFactory.fromAnyRef("field"))
        .withValue("indexer.deleteByQuery.valueField", ConfigValueFactory.fromAnyRef("value"))
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(1))
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(1));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), replayClient);

    Document delete = Document.create("doc1", "test_run");
    delete.setField("my_version_field", 5L);
    delete.setField("deleted", "true");
    Document deleteByQuery = Document.create("doc2", "test_run");
    deleteByQuery.setField("deleted", "true");
    deleteByQuery.setField("field", "parent");
    deleteByQuery.setField("value", "P");
    messenger.sendForIndexing(delete);
    messenger.sendForIndexing(deleteByQuery);
    indexer.run(2);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(replayClient, times(2)).bulk(captor.capture());
    for (BulkRequest request : captor.getAllValues()) {
      assertEquals("doc1", request.operations().get(0).delete().id());
      assertEquals(Long.valueOf(5L), request.operations().get(0).delete().version());
    }
    // the first attempt stopped at the delete, so the query was sent once, after the retried delete
    verify(replayClient, times(1)).deleteByQuery(any(DeleteByQueryRequest.class));

    List<Event> events = messenger.getSentEvents();
    assertEquals(2, events.size());
    for (Event event : events) {
      assertEquals(Event.Type.FINISH, event.getType());
    }
  }

  @Test
  public void testBulkResponseErroring() throws Exception {
    OpenSearchClient mockClient2 = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(mockClient2.ping()).thenReturn(mockBooleanResponse);

    // make first call to validateConnection succeed but subsequent calls to fail
    Mockito.when(mockBooleanResponse.value()).thenReturn(true, false);

    BulkRequest.Builder mockRequestBuilder = Mockito.mock(BulkRequest.Builder.class);
    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
    BulkRequest mockBulkRequest = Mockito.mock(BulkRequest.class);
    Mockito.when(mockRequestBuilder.build()).thenReturn(mockBulkRequest);
    Mockito.when(mockClient2.bulk(any(BulkRequest.class))).thenReturn(mockResponse);

    // mocking for the bulk response items and error causes
    BulkResponseItem.Builder mockItemBuilder = Mockito.mock(BulkResponseItem.Builder.class);
    BulkResponseItem mockItemError = Mockito.mock(BulkResponseItem.class);
    BulkResponseItem mockItemNoError = Mockito.mock(BulkResponseItem.class);
    ErrorCause mockError = new ErrorCause.Builder().reason("mock reason").type("mock-type").build();
    Mockito.when(mockItemBuilder.build()).thenReturn(mockItemError);
    Mockito.when(mockItemError.error()).thenReturn(mockError);

    List<BulkResponseItem> bulkResponseItems = Arrays.asList(mockItemNoError, mockItemError, mockItemNoError);
    Mockito.when(mockResponse.items()).thenReturn(bulkResponseItems);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient2);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);

    indexer.run(3);

    IndexerException exc = assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(Arrays.asList(doc, doc2, doc3))));
    assertEquals("mock reason", exc.getMessage());

    List<Event> events = messenger.getSentEvents();
    assertEquals(3, events.size());
    for (int i = 1; i <= events.size(); i++) {
      assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      assertEquals(Type.FAIL, events.get(i - 1).getType());
    }
  }

  /**
   * Tests that the indexer correctly ignores fields stated in the blacklist portion of the config file
   * Note that indexer would even ignore the "id" field if configured, removing the id field in the Lucille document.
   * However, the id would still be passed to the OpenSearch index to id the documents.
   * @throws Exception
   */
  @Test
  public void testBlacklist() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/blacklist.conf");

    Document doc = Document.create("doc1");

    doc.setField("ignoreField1", "value1");
    doc.setField("ignoreField2", "value2");
    doc.setField("normalField", "normalValue");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that ignoreField1, ignoreField2 and id has been removed
    assertEquals(Map.of("normalField", "normalValue"), map);
  }

  @Test
  public void testWhitelist() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/whitelist.conf");

    Document doc = Document.create("doc1");

    doc.setField("includeField1", "value1");
    doc.setField("includeField2", "value2");
    doc.setField("normalField", "normalValue");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that normalField and id have been removed
    assertFalse(map.containsKey("normalField"));
    assertFalse(map.containsValue("normalValue"));
    assertFalse(map.containsKey("id"));
  }

  @Test
  public void testBlacklistAndWhitelist() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/whitelist.conf");

    Document doc = Document.create("doc1");

    doc.setField("ignoreField1", "value1");
    doc.setField("includeField2", "value2");
    doc.setField("normalField", "normalValue");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that ignoreField1, normalField, and id have been removed
    assertFalse(map.containsKey("ignoreField1"));
    assertFalse(map.containsKey("normalField1"));
    assertTrue(map.containsKey("includeField2"));
    assertTrue(map.containsValue("value2"));
    assertFalse(map.containsKey("id"));
  }

  /**
   * Tests that the indexer correctly ignores fields stated in the blacklist portion of the config file
   * In this case both id & idOverride is removed from the Lucille Document, but the idOverride is still
   * used as the Document id for the Indexer
   *
   * @throws Exception
   */
  @Test
  public void testBlacklistWithOverride() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/blacklistWithOverride.conf");

    Document doc = Document.create("doc1");

    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that id and other_id has been removed
    assertEquals(Map.of("normalField", "normalValue"), map);
  }

  @Test
  public void testWhitelistWithOverride() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/whitelistWithOverride.conf");

    Document doc = Document.create("doc1");

    doc.setField("whitelistField", "whitelistValue");
    doc.setField("other_id", "otherId");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that id and other_id has been removed
    assertEquals(Map.of("whitelistField", "whitelistValue"), map);
  }

  /**
   * Tests that the indexer correctly ignores fields stated in the blacklist portion of the config file
   * Even if idOverride exists, id is still removed and Indexer will use the idOverride as document id
   * @throws Exception
   */
  @Test
  public void testBlacklistWithOverride2() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/blacklistWithOverride2.conf");

    Document doc = Document.create("doc1");

    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that id has been removed and that other_id field remains
    assertEquals(Map.of("other_id", "otherId", "normalField", "normalValue"), map);
  }

  @Test
  public void testWhitelistWithOverride2() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/whitelistWithOverride2.conf");

    Document doc = Document.create("doc1");

    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that id has been removed and that other_id field remains
    assertEquals(Map.of("other_id", "otherId"), map);
  }

  /**
   * Tests that the indexer correctly overrides the id if it exists in conf
   * @throws Exception
   */
  @Test
  public void testOverride() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/testOverride.conf");

    Document doc = Document.create("doc1");

    doc.setField("other_id", "otherId");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    // verify that the bulk method has been called once by mockClient
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();
    Map<String, Object> map = asSent(indexRequest.document());

    // check that id has been overwritten and other_id remains
    assertEquals(Map.of("id", "otherId", "other_id", "otherId"), map);
  }

  @Test
  public void testCloseConnection() throws IOException {
    OpenSearchTransport mockTransport = Mockito.mock(OpenSearchTransport.class);
    OpenSearchClient mockTransportClient = Mockito.mock(OpenSearchClient.class);
    when(mockTransportClient._transport()).thenReturn(mockTransport);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), null);
    // will print out to the logs but no errors despite null client.
    indexer.closeConnection();

    // only the call to check if it is null
    indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    indexer.closeConnection();
    verify(mockClient, times(1))._transport();

    indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockTransportClient);
    indexer.closeConnection();
    // call to check if null (it isn't) and then a call to close.
    verify(mockTransportClient, times(2))._transport();
    verify(mockTransport, times(1)).close();

    // No error if the close goes wrong
    Mockito.doThrow(new RuntimeException("Mock Exception")).when(mockTransport).close();
    indexer.closeConnection();
  }

  /**
   * Tests that the indexer retries a failed batch and succeeds on a subsequent attempt.
   * The mock client throws on the first bulk call and succeeds on the second.
   * With maxRetries=3 and retryWaitDurationMs=1, the indexer should retry and ultimately
   * send FINISH events for all documents.
   */
  @Test
  public void testRetrySucceedsOnSecondAttempt() throws Exception {
    OpenSearchClient retryClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(retryClient.ping()).thenReturn(mockBooleanResponse);
    Mockito.when(mockBooleanResponse.value()).thenReturn(true);

    BulkResponse successResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(successResponse.errors()).thenReturn(false);
    Mockito.when(successResponse.items()).thenReturn(new ArrayList<>());

    // Throw on the first call, succeed on the second
    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenThrow(new IOException("Simulated transient failure"))
        .thenReturn(successResponse);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf");

    Document doc1 = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);
    messenger.sendForIndexing(doc1);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    // bulk() should have been called twice: once failing, once succeeding
    verify(retryClient, times(2)).bulk(any(BulkRequest.class));

    // Both documents should have received FINISH events
    List<Event> events = messenger.getSentEvents();
    assertEquals(2, events.size());
    assertTrue(events.stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  /**
   * Tests that the indexer exhausts all retries when every attempt fails, and that all
   * documents in the batch receive FAIL events after the final attempt.
   * With maxRetries=3, bulk() should be called 4 times total (1 initial + 3 retries).
   */
  @Test
  public void testRetryExhaustedAllDocumentsFail() throws Exception {
    OpenSearchClient retryClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(retryClient.ping()).thenReturn(mockBooleanResponse);
    Mockito.when(mockBooleanResponse.value()).thenReturn(true);

    // Always throw — every attempt fails
    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenThrow(new IOException("Persistent failure"));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf");

    Document doc1 = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);
    messenger.sendForIndexing(doc1);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);
    indexer.run(3);

    // bulk() should have been called 4 times: 1 initial + 3 retries
    verify(retryClient, times(4)).bulk(any(BulkRequest.class));

    // All documents should have received FAIL events
    List<Event> events = messenger.getSentEvents();
    assertEquals(3, events.size());
    assertTrue(events.stream().allMatch(e -> e.getType() == Event.Type.FAIL));
  }

  /**
   * Tests that no retry is attempted when the server returns an HTTP status code that is not
   * in the configured retryableStatusCodes list.
   *
   * The indexer is configured with retryableStatusCodes: [429] and maxRetries: 3.
   * The mock throws an IndexerRetryableException with status 503 (not in the list).
   * bulk() should be called exactly once — no retries — and all documents should receive FAIL events.
   */
  @Test
  public void testNoRetryForNonRetryableStatusCode() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retryWith429Only.conf");

    Document doc1 = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    // Use a subclass that throws IndexerRetryableException with status 503 (not in retryableStatusCodes)
    OpenSearchIndexer indexer = new Status503OpenSearchIndexer(config.getConfig("indexer"), messenger, mockClient, "testing");
    messenger.sendForIndexing(doc1);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    // bulk() on the mock client should never be called — the subclass overrides sendToIndex entirely
    verify(mockClient, times(0)).bulk(any(BulkRequest.class));

    // All documents should have received FAIL events with no retries
    List<Event> events = messenger.getSentEvents();
    assertEquals(2, events.size());
    assertTrue(events.stream().allMatch(e -> e.getType() == Event.Type.FAIL));
  }

  /**
   * Tests that the indexer retries when the bulk call returns without throwing but the response
   * contains an item-level error with a retryable status code (429). On the second attempt the
   * response is clean, so the document should receive a FINISH event and bulk() should be called
   * twice.
   */
  @Test
  public void testRetryOnRetryableItemLevelError() throws Exception {
    OpenSearchClient retryClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(retryClient.ping()).thenReturn(mockBooleanResponse);
    Mockito.when(mockBooleanResponse.value()).thenReturn(true);

    // First response: item carries a 429 error — should trigger a retry
    BulkResponseItem errorItem = Mockito.mock(BulkResponseItem.class);
    ErrorCause errorCause = new ErrorCause.Builder()
        .reason("too many requests").type("es_rejected_execution_exception").build();
    Mockito.when(errorItem.error()).thenReturn(errorCause);
    Mockito.when(errorItem.status()).thenReturn(429);
    Mockito.when(errorItem.id()).thenReturn("doc1");

    BulkResponse errorResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(errorResponse.items()).thenReturn(List.of(errorItem));

    // Second response: clean, no errors
    BulkResponseItem successItem = Mockito.mock(BulkResponseItem.class);
    Mockito.when(successItem.error()).thenReturn(null);
    Mockito.when(successItem.id()).thenReturn("doc1");

    BulkResponse successResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(successResponse.items()).thenReturn(List.of(successItem));

    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenReturn(errorResponse)
        .thenReturn(successResponse);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf");

    Document doc1 = Document.create("doc1", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);
    messenger.sendForIndexing(doc1);
    indexer.run(1);

    // bulk() should be called twice: first returns a 429 item error, second succeeds
    verify(retryClient, times(2)).bulk(any(BulkRequest.class));

    // Document should have received a FINISH event after the successful retry
    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  /**
   * Tests that no retry is attempted when the bulk call returns without throwing but the response
   * contains an item-level error with a non-retryable status code (400). bulk() should be called
   * exactly once and the document should receive a FAIL event carrying the item-level error reason.
   */
  @Test
  public void testNoRetryForNonRetryableItemLevelError() throws Exception {
    OpenSearchClient retryClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(retryClient.ping()).thenReturn(mockBooleanResponse);
    Mockito.when(mockBooleanResponse.value()).thenReturn(true);

    // Response: item has a 400 error (e.g. mapping conflict) — not in the retryable list
    BulkResponseItem errorItem = Mockito.mock(BulkResponseItem.class);
    ErrorCause errorCause = new ErrorCause.Builder()
        .reason("mapper parsing exception").type("mapper_parsing_exception").build();
    Mockito.when(errorItem.error()).thenReturn(errorCause);
    Mockito.when(errorItem.status()).thenReturn(400);
    Mockito.when(errorItem.id()).thenReturn("doc1");

    BulkResponse errorResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(errorResponse.items()).thenReturn(List.of(errorItem));

    Mockito.when(retryClient.bulk(any(BulkRequest.class))).thenReturn(errorResponse);

    TestMessenger messenger = new TestMessenger();
    // maxRetries: 3, retryableStatusCodes: [429] — 400 is not in the list
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retryWith429Only.conf");

    Document doc1 = Document.create("doc1", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);
    messenger.sendForIndexing(doc1);
    indexer.run(1);

    // bulk() should be called exactly once — 400 is not retryable
    verify(retryClient, times(1)).bulk(any(BulkRequest.class));

    // Document should receive a FAIL event containing the item-level error reason
    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FAIL, events.get(0).getType());
    assertTrue(events.get(0).getMessage().contains("mapper parsing exception"));
  }

  /**
   * Tests that when retries are exhausted due to persistent item-level retryable errors,
   * each document receives a per-document FAIL event with the specific item-level reason
   * rather than a generic batch-level message.
   * With maxRetries=3, bulk() should be called 4 times (1 initial + 3 retries), and every
   * document should receive a FAIL event containing the item-level error reason.
   */
  @Test
  public void testRetryExhaustedItemLevelErrorsProducePerDocFail() throws Exception {
    OpenSearchClient retryClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(retryClient.ping()).thenReturn(mockBooleanResponse);
    Mockito.when(mockBooleanResponse.value()).thenReturn(true);

    // Every response: both items carry a 429 error with distinct reasons — retries will be exhausted
    BulkResponseItem errorItem1 = Mockito.mock(BulkResponseItem.class);
    BulkResponseItem errorItem2 = Mockito.mock(BulkResponseItem.class);
    ErrorCause errorCause1 = new ErrorCause.Builder()
        .reason("too many requests on shard 1").type("es_rejected_execution_exception").build();
    ErrorCause errorCause2 = new ErrorCause.Builder()
        .reason("too many requests on shard 2").type("es_rejected_execution_exception").build();
    Mockito.when(errorItem1.error()).thenReturn(errorCause1);
    Mockito.when(errorItem1.status()).thenReturn(429);
    Mockito.when(errorItem1.id()).thenReturn("doc1");
    Mockito.when(errorItem2.error()).thenReturn(errorCause2);
    Mockito.when(errorItem2.status()).thenReturn(429);
    Mockito.when(errorItem2.id()).thenReturn("doc2");

    BulkResponse errorResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(errorResponse.items()).thenReturn(List.of(errorItem1, errorItem2));

    Mockito.when(retryClient.bulk(any(BulkRequest.class))).thenReturn(errorResponse);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf");

    Document doc1 = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);
    messenger.sendForIndexing(doc1);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    // bulk() should be called 4 times: 1 initial + 3 retries
    verify(retryClient, times(4)).bulk(any(BulkRequest.class));

    // Each document should receive a per-document FAIL event with its specific item-level reason
    List<Event> events = messenger.getSentEvents();
    assertEquals(2, events.size());
    assertTrue(events.stream().allMatch(e -> e.getType() == Event.Type.FAIL));

    Event doc1Event = events.stream().filter(e -> "doc1".equals(e.getDocumentId())).findFirst().orElseThrow();
    Event doc2Event = events.stream().filter(e -> "doc2".equals(e.getDocumentId())).findFirst().orElseThrow();
    assertTrue(doc1Event.getMessage().contains("too many requests on shard 1"));
    assertTrue(doc2Event.getMessage().contains("too many requests on shard 2"));
  }

  @Test
  public void testRetryAgainstLiveServer() throws Exception {
    AtomicInteger requestCount = new AtomicInteger(0);
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);

    // Minimal valid OpenSearch bulk API response for a single successful index operation
    String bulkSuccessBody = "{\"took\":1,\"errors\":false,\"items\":"
        + "[{\"index\":{\"_index\":\"lucille-default\",\"_id\":\"doc1\","
        + "\"result\":\"created\",\"status\":201}}]}";
    byte[] bulkSuccessBytes = bulkSuccessBody.getBytes(StandardCharsets.UTF_8);

    server.createContext("/", exchange -> {
      int count = requestCount.incrementAndGet();
      if (count == 1) {
        // First request: return 429 to trigger a retry
        exchange.sendResponseHeaders(429, -1);
        exchange.close();
      } else {
        // Second request: return a valid bulk success response
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bulkSuccessBytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(bulkSuccessBytes);
        }
        exchange.close();
      }
    });
    server.start();

    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf").
        withValue("indexer.opensearch.url", ConfigValueFactory.fromAnyRef("http://localhost:" + server.getAddress().getPort()));
    TestMessenger messenger = new TestMessenger();
    Document doc = Document.create("doc1");

    try {
      OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", "run1"));
      messenger.sendForIndexing(doc);
      indexer.run(1);
    } finally {
      server.stop(0);
    }
    assertEquals(1, messenger.getDocsSentForIndexing().size()); // only 1 doc was sent for indexing
    assertEquals(2, requestCount.get()); // server should have received 2 requests: initial request and retry
    assertEquals(1, messenger.getSentEvents().size()); // only 1 accounting event should have been sent
    assertEquals(Event.Type.FINISH, messenger.getSentEvents().get(0).getType()); // document should have succeeded
  }

  /**
   * A server that stalls longer than opensearch.socketTimeoutMs must fail the bulk with a retryable transport error, so
   * the retry goes out on a fresh connection instead of waiting out the stall.
   */
  @Test
  public void testSocketTimeoutIsRetried() throws Exception {
    AtomicInteger requestCount = new AtomicInteger(0);
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    java.util.concurrent.ExecutorService serverExecutor = java.util.concurrent.Executors.newCachedThreadPool();
    server.setExecutor(serverExecutor);

    String bulkSuccessBody = "{\"took\":1,\"errors\":false,\"items\":"
        + "[{\"index\":{\"_index\":\"lucille-default\",\"_id\":\"doc1\","
        + "\"result\":\"created\",\"status\":201}}]}";
    byte[] bulkSuccessBytes = bulkSuccessBody.getBytes(StandardCharsets.UTF_8);

    server.createContext("/", exchange -> {
      if (requestCount.incrementAndGet() == 1) {
        // First request: stall past the socket timeout
        try {
          Thread.sleep(5000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, bulkSuccessBytes.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(bulkSuccessBytes);
      }
      exchange.close();
    });
    server.start();

    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf")
        .withValue("indexer.opensearch.url", ConfigValueFactory.fromAnyRef("http://localhost:" + server.getAddress().getPort()))
        .withValue("indexer.opensearch.socketTimeoutMs", ConfigValueFactory.fromAnyRef(300));
    TestMessenger messenger = new TestMessenger();
    Document doc = Document.create("doc1");

    long start = System.nanoTime();
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", "run1"));
    try {
      messenger.sendForIndexing(doc);
      indexer.run(1);
    } finally {
      indexer.closeConnection();
      server.stop(0);
      serverExecutor.shutdownNow();
    }
    long elapsedMs = (System.nanoTime() - start) / 1_000_000;

    assertEquals(2, requestCount.get()); // the stalled request and its retry
    assertTrue("indexing waited out the stall: " + elapsedMs + " ms", elapsedMs < 4000);
    assertEquals(1, messenger.getSentEvents().size());
    assertEquals(Event.Type.FINISH, messenger.getSentEvents().get(0).getType());
  }

  /**
   * Tests that unknown-status-code failures (e.g. network timeouts) are NOT retried when the user
   * explicitly specifies retryableStatusCodes without including -1.
   * Config uses retryableStatusCodes: [429] — no -1, so IOException-based failures should not retry.
   */
  @Test
  public void testNoRetryForUnknownStatusCodeWhenNotInList() throws Exception {
    OpenSearchClient retryClient = Mockito.mock(OpenSearchClient.class);

    BooleanResponse mockBooleanResponse = Mockito.mock(BooleanResponse.class);
    Mockito.when(retryClient.ping()).thenReturn(mockBooleanResponse);
    Mockito.when(mockBooleanResponse.value()).thenReturn(true);

    // IOException becomes IndexerRetryableException with UNKNOWN_STATUS_CODE
    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenThrow(new IOException("Connection refused"));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retryWith429Only.conf");

    Document doc1 = Document.create("doc1", "test_run");

    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);
    messenger.sendForIndexing(doc1);
    indexer.run(1);

    // bulk() should have been called only once — no retries for unknown status code
    verify(retryClient, times(1)).bulk(any(BulkRequest.class));

    // Document should have received a FAIL event
    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FAIL, events.get(0).getType());
  }

  /**
   * Tests that an empty retryableStatusCodes list is rejected as invalid configuration.
   */
  @Test
  public void testEmptyRetryableStatusCodesRejected() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf")
        .withValue("indexer.retryableStatusCodes", ConfigValueFactory.fromIterable(List.of()));

    assertThrows(IllegalArgumentException.class, () ->
        new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  /**
   * Tests that maxRetries of 0 is rejected as invalid.
   */
  @Test
  public void testMaxRetriesZeroRejected() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/retry.conf")
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(0));

    assertThrows(IllegalArgumentException.class, () ->
        new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  /**
   * Tests that retryWaitDurationMs without maxRetries is rejected.
   */
  @Test
  public void testRetryWaitDurationWithoutMaxRetriesRejected() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(500));

    assertThrows(IllegalArgumentException.class, () ->
        new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  /**
   * Tests that retryableStatusCodes without maxRetries is rejected.
   */
  @Test
  public void testRetryableStatusCodesWithoutMaxRetriesRejected() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.retryableStatusCodes", ConfigValueFactory.fromIterable(List.of(429)));

    assertThrows(IllegalArgumentException.class, () ->
        new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  /**
   * Tests that retryMaxWaitDurationMs without maxRetries is rejected.
   */
  @Test
  public void testRetryMaxWaitDurationWithoutMaxRetriesRejected() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.retryMaxWaitDurationMs", ConfigValueFactory.fromAnyRef(5000));

    assertThrows(IllegalArgumentException.class, () ->
        new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  /**
   * Tests that retryRandomizationFactor without maxRetries is rejected.
   */
  @Test
  public void testRetryRandomizationFactorWithoutMaxRetriesRejected() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.retryRandomizationFactor", ConfigValueFactory.fromAnyRef(0.3));

    assertThrows(IllegalArgumentException.class, () ->
        new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient));
  }

  /**
   * Tests that the indexer accepts a retry configuration with all parameters set to their defaults.
   */
  @Test
  public void testRetryConfigWithAllParametersAccepted() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(3))
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(1000))
        .withValue("indexer.retryMaxWaitDurationMs", ConfigValueFactory.fromAnyRef(30000))
        .withValue("indexer.retryRandomizationFactor", ConfigValueFactory.fromAnyRef(0.5))
        .withValue("indexer.retryableStatusCodes", ConfigValueFactory.fromIterable(List.of(429, 503)));

    // Should not throw — all parameters are valid
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    assertTrue(indexer.validateConnection());
  }

  /**
   * Tests that the indexer accepts a retry configuration with non-default custom values
   * for max wait duration and randomization factor.
   */
  @Test
  public void testRetryConfigWithCustomMaxWaitAndRandomization() {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(5))
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(500))
        .withValue("indexer.retryMaxWaitDurationMs", ConfigValueFactory.fromAnyRef(10000))
        .withValue("indexer.retryRandomizationFactor", ConfigValueFactory.fromAnyRef(0.0));

    // Should not throw — custom values are valid
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    assertTrue(indexer.validateConnection());
  }


  public static class ErroringOpenSearchIndexer extends OpenSearchIndexer {

    public static final Spec SPEC = OpenSearchIndexer.SPEC;

    public ErroringOpenSearchIndexer(Config config, IndexerMessenger messenger,
        OpenSearchClient client, String metricsPrefix) {
      super(config, new IndexerContext(messenger, false, "testing", null), client);
    }

    @Override
    public List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException {
      throw new IndexerException("Test that errors when sending to indexer are correctly handled");
    }
  }

  /** Leaves out the document with id "leftOut" and passes the rest of each send to OpenSearchIndexer. */
  private static class LeavingOutOpenSearchIndexer extends OpenSearchIndexer {

    public static final Spec SPEC = OpenSearchIndexer.SPEC;

    LeavingOutOpenSearchIndexer(Config config, IndexerContext context, OpenSearchClient client) {
      super(config, context, client);
    }

    @Override
    protected List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException {
      return super.sendToIndex(send.withDocuments(
          send.documents().stream().filter(doc -> !doc.getId().equals("leftOut")).toList()));
    }
  }

  /**
   * An OpenSearchIndexer subclass that always throws an {@link IndexerRetryableException}
   * with HTTP status 503, used to verify that status codes not in the configured
   * retryableStatusCodes list do not trigger a retry.
   */
  public static class Status503OpenSearchIndexer extends OpenSearchIndexer {

    public static final Spec SPEC = OpenSearchIndexer.SPEC;

    public Status503OpenSearchIndexer(Config config, IndexerMessenger messenger,
        OpenSearchClient client, String metricsPrefix) {
      super(config, new IndexerContext(messenger, false, metricsPrefix, null), client);
    }

    @Override
    public List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException {
      throw new IndexerRetryableException(
          503, "Simulated 503 Service Unavailable", new IOException("backend unavailable"));
    }
  }

  // How long a concurrent-send test waits for the expected overlap before declaring a timeout.
  private static final long CONCURRENCY_WAIT_SECONDS = 2;

  /**
   * Verifies concurrent bulk sends through the real OpenSearchIndexer.sendToIndex path (only the final client.bulk call
   * is mocked). The stub makes each bulk call block until a second one is also inside the client, proving: two real
   * bulks run concurrently, the limit maxConcurrentBatches is respected, the doc2 batch finishes sending before doc0,
   * and yet batches still complete — events emitted, batchComplete called — in dispatch order.
   */
  @Test
  public void testConcurrentBatches() throws Exception {
    int maxConcurrentBatches = 2;
    AtomicInteger inClient = new AtomicInteger();
    AtomicInteger maxInClient = new AtomicInteger();
    CountDownLatch overlapping = new CountDownLatch(2);
    CountDownLatch doc2BatchSent = new CountDownLatch(1);
    List<String> sendFinishOrder = Collections.synchronizedList(new ArrayList<>());
    List<String> timeouts = Collections.synchronizedList(new ArrayList<>());
    BulkResponse response = Mockito.mock(BulkResponse.class);
    Mockito.when(mockClient.bulk(any(BulkRequest.class))).thenAnswer(invocation -> {
      blockingSend(lowestDocId(invocation.getArgument(0)), inClient, maxInClient, overlapping, doc2BatchSent,
          sendFinishOrder, timeouts);
      return response;
    });
    List<String> completedBatches = Collections.synchronizedList(new ArrayList<>());
    TestMessenger messenger = new TestMessenger() {
      @Override
      public void batchComplete(List<Document> batch) throws MessengerException {
        completedBatches.add(batch.get(0).getId());
        super.batchComplete(batch);
      }
    };
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2))
        .withValue("indexer.maxConcurrentBatches", ConfigValueFactory.fromAnyRef(maxConcurrentBatches));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    for (int i = 0; i < 6; i++) {
      messenger.sendForIndexing(Document.create("doc" + i, "test_run"));
    }
    long start = System.nanoTime();
    indexer.run(6);
    long elapsedMs = (System.nanoTime() - start) / 1_000_000;
    assertEquals("Sends timed out waiting for a concurrent send after " + elapsedMs + " ms", List.of(), timeouts);
    assertTrue("Expected at least 2 sends in flight at once, saw " + maxInClient.get(), maxInClient.get() >= 2);
    assertTrue("Saw " + maxInClient.get() + " sends in flight, above the limit of " + maxConcurrentBatches,
        maxInClient.get() <= maxConcurrentBatches);
    // The doc2 batch really did finish sending before the doc0 batch.
    assertEquals(List.of("doc2", "doc0"), sendFinishOrder.subList(0, 2));
    assertEquals(3, sendFinishOrder.size());
    // Despite out-of-order send finishes, completion events are emitted in dispatch (document) order.
    List<Event> events = messenger.getSentEvents();
    assertEquals(6, events.size());
    for (int i = 0; i < 6; i++) {
      assertEquals("doc" + i, events.get(i).getDocumentId());
      assertEquals(Event.Type.FINISH, events.get(i).getType());
    }
    // batchComplete also runs in dispatch order (doc0's batch, then doc2's, then doc4's).
    assertEquals(List.of("doc0", "doc2", "doc4"), completedBatches);
  }

  // Body of a stubbed client.bulk call for testConcurrentBatches, identifying the batch by its lowest doc id. Blocks
  // until a second send is also inside the client (proving overlap), and makes the doc0 batch wait for the doc2 batch
  // to finish first (proving out-of-order send completion).
  private static void blockingSend(String batch, AtomicInteger inClient, AtomicInteger maxInClient,
      CountDownLatch overlapping, CountDownLatch doc2BatchSent, List<String> sendFinishOrder, List<String> timeouts)
      throws InterruptedException {
    maxInClient.accumulateAndGet(inClient.incrementAndGet(), Math::max);
    overlapping.countDown();
    if (!overlapping.await(CONCURRENCY_WAIT_SECONDS, TimeUnit.SECONDS)) {
      timeouts.add(batch + " batch: no other send entered the client");
    }
    if ("doc0".equals(batch) && !doc2BatchSent.await(CONCURRENCY_WAIT_SECONDS, TimeUnit.SECONDS)) {
      timeouts.add("doc0 batch: doc2 batch never finished first");
    }
    sendFinishOrder.add(batch);
    inClient.decrementAndGet();
    if ("doc2".equals(batch)) {
      doc2BatchSent.countDown();
    }
  }

  // The lowest document id among a bulk request's operations, used to name the batch in testConcurrentBatches.
  private static String lowestDocId(BulkRequest request) {
    return request.operations().stream().map(op -> op.index().id()).sorted().findFirst().orElseThrow();
  }

  /**
   * With maxConcurrentBatches unset, every send runs on the indexer thread itself and never overlaps another.
   */
  @Test
  public void testSerialBatchesByDefault() throws Exception {
    AtomicInteger inClient = new AtomicInteger();
    AtomicInteger maxInClient = new AtomicInteger();
    java.util.Set<Thread> sendThreads = java.util.concurrent.ConcurrentHashMap.newKeySet();
    BulkResponse response = Mockito.mock(BulkResponse.class);
    Mockito.when(mockClient.bulk(any(BulkRequest.class))).thenAnswer(invocation -> {
      sendThreads.add(Thread.currentThread());
      maxInClient.accumulateAndGet(inClient.incrementAndGet(), Math::max);
      Thread.sleep(20);
      inClient.decrementAndGet();
      return response;
    });
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    for (int i = 0; i < 6; i++) {
      messenger.sendForIndexing(Document.create("doc" + i, "test_run"));
    }
    indexer.run(6);
    assertEquals("every send runs on the indexer thread, so none overlaps", 1, maxInClient.get());
    assertEquals(java.util.Set.of(Thread.currentThread()), sendThreads);
  }

  /**
   * The document handed to the client, as the client sends it: serialized by its JacksonJsonpMapper and parsed back. The
   * indexer may hand the client a Map or a body that writes the document's own tree.
   */
  private static Map<String, Object> asSent(Object document) {
    JacksonJsonpMapper mapper = new JacksonJsonpMapper();
    StringWriter json = new StringWriter();
    try (jakarta.json.stream.JsonGenerator generator = mapper.jsonProvider().createGenerator(json)) {
      mapper.serialize(document, generator);
    }
    try {
      return new ObjectMapper().readValue(json.toString(), new TypeReference<Map<String, Object>>() {});
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private static BulkResponseItem bulkItem(String id, boolean rejected) {
    BulkResponseItem item = Mockito.mock(BulkResponseItem.class);
    when(item.id()).thenReturn(id);
    if (rejected) {
      when(item.error()).thenReturn(new ErrorCause.Builder().reason("rejected " + id).type("mock-type").build());
      when(item.status()).thenReturn(400);
    }
    return item;
  }

  private static Document docInIndex(String id, String index) {
    Document doc = Document.create(id, "test_run");
    doc.setField("index", index);
    return doc;
  }

  private static OpenSearchIndexer indexerReturning(BulkResponseItem... items) throws Exception {
    BulkResponse response = Mockito.mock(BulkResponse.class);
    when(response.items()).thenReturn(List.of(items));
    OpenSearchClient client = Mockito.mock(OpenSearchClient.class);
    when(client.bulk(any(BulkRequest.class))).thenReturn(response);
    Config config = ConfigFactory.load("OpenSearchIndexerTest/batchingIndexOverride.conf");
    return new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), client);
  }

  @Test
  public void testRejectionIsAttributedToTheDocumentInItsIndex() throws Exception {
    Document unrelated = docInIndex("unrelated", "idx-a");
    Document inB = docInIndex("shared", "idx-b");
    Document inA = docInIndex("shared", "idx-a");

    OpenSearchIndexer indexer = indexerReturning(bulkItem("unrelated", false), bulkItem("shared", true), bulkItem("shared", false));
    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(unrelated, inB, inA)));

    assertEquals(1, failures.size());
    assertTrue(failures.get(0).document() == inB);
  }

  @Test
  public void testRejectionsOfDocumentsSharingAnIdLeaveOthersAlone() throws Exception {
    Document unrelated = docInIndex("unrelated", "idx-a");
    Document inB = docInIndex("shared", "idx-b");
    Document inA = docInIndex("shared", "idx-a");

    OpenSearchIndexer indexer = indexerReturning(bulkItem("unrelated", false), bulkItem("shared", true), bulkItem("shared", true));
    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(unrelated, inB, inA)));

    assertEquals(2, failures.size());
    assertTrue(failures.get(0).document() == inB);
    assertTrue(failures.get(1).document() == inA);
  }

  @Test
  public void testRejectionThatDoesNotLineUpFailsTheBatch() throws Exception {
    Document doc = docInIndex("doc1", "idx-a");
    OpenSearchIndexer indexer = indexerReturning(bulkItem("other", true));
    assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc))));
  }

  private static BulkResponse bulkResponse(Map<String, Integer> statusById) {
    BulkResponse response = Mockito.mock(BulkResponse.class);
    List<BulkResponseItem> items = new ArrayList<>();
    boolean errors = false;
    for (Map.Entry<String, Integer> entry : statusById.entrySet()) {
      BulkResponseItem item = Mockito.mock(BulkResponseItem.class);
      when(item.id()).thenReturn(entry.getKey());
      when(item.status()).thenReturn(entry.getValue());
      if (entry.getValue() >= 300) {
        when(item.error()).thenReturn(new ErrorCause.Builder().reason("status " + entry.getValue()).type("mock").build());
        errors = true;
      }
      items.add(item);
    }
    when(response.items()).thenReturn(items);
    when(response.errors()).thenReturn(errors);
    return response;
  }

  // Stubs the client's bulk calls to return a response with these per-id statuses, one response per call, in order.
  @SafeVarargs
  private void stubBulk(Map<String, Integer>... responses) throws IOException {
    BulkResponse[] built = new BulkResponse[responses.length];
    for (int i = 0; i < responses.length; i++) {
      built[i] = bulkResponse(responses[i]);
    }
    when(mockClient.bulk(any(BulkRequest.class))).thenReturn(built[0], Arrays.copyOfRange(built, 1, built.length));
  }

  private static Map<String, Integer> statuses(Object... idsAndStatuses) {
    Map<String, Integer> statuses = new LinkedHashMap<>();
    for (int i = 0; i < idsAndStatuses.length; i += 2) {
      statuses.put((String) idsAndStatuses[i], (Integer) idsAndStatuses[i + 1]);
    }
    return statuses;
  }

  private static List<String> operationIds(BulkRequest request) {
    List<String> ids = new ArrayList<>();
    for (BulkOperation operation : request.operations()) {
      ids.add(operation.isDelete() ? operation.delete().id() : operation.index().id());
    }
    return ids;
  }

  private static List<List<String>> bulkRequestIds(OpenSearchClient client, int expectedCalls) throws IOException {
    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(client, times(expectedCalls)).bulk(captor.capture());
    return captor.getAllValues().stream().map(OpenSearchIndexerTest::operationIds).toList();
  }

  private static Event.Type eventType(TestMessenger messenger, String docId) {
    return messenger.getSentEvents().stream().filter(e -> docId.equals(e.getDocumentId())).findFirst().orElseThrow().getType();
  }

  private static Document deleteByQueryDoc(String id, String value) {
    Document doc = Document.create(id, "test_run");
    doc.setField("deleted", "true");
    doc.setField("field", "parent");
    doc.setField("value", value);
    return doc;
  }

  private static Config retryWithDeletesConfig() {
    return ConfigFactory.load("OpenSearchIndexerTest/retry.conf")
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("deleted"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"))
        .withValue("indexer.deleteByQuery.fieldNameField", ConfigValueFactory.fromAnyRef("field"))
        .withValue("indexer.deleteByQuery.valueField", ConfigValueFactory.fromAnyRef("value"));
  }

  private void deleteByQuerySucceeds() throws IOException {
    DeleteByQueryResponse noFailures = Mockito.mock(DeleteByQueryResponse.class);
    when(noFailures.failures()).thenReturn(new ArrayList<>());
    when(mockClient.deleteByQuery(any(DeleteByQueryRequest.class))).thenReturn(noFailures);
  }

  // With external versioning, an upload rejected with a 409 succeeded: the index already holds that version or a newer
  // one. Other errors still fail.
  @Test
  public void testVersionedUploadConflictSucceeds() throws Exception {
    stubBulk(statuses("doc1", 409, "doc2", 400, "doc3", 201));
    Document doc1 = Document.create("doc1");
    Document doc2 = Document.create("doc2");
    Document doc3 = Document.create("doc3");
    doc1.setField("my_version_field", 1L);
    doc2.setField("my_version_field", 1L);
    doc3.setField("my_version_field", 1L);

    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(doc1, doc2, doc3)));
    assertEquals(1, failures.size());
    assertTrue(failures.get(0).document() == doc2);
  }

  // Without external versioning a 409 is a concurrent-modification conflict, not "already up to date", so it fails.
  @Test
  public void testUnversionedUploadConflictFails() throws Exception {
    stubBulk(statuses("doc1", 409));
    Document doc1 = Document.create("doc1");

    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/config.conf").getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(doc1)));
    assertEquals(1, failures.size());
    assertEquals(409, ((IndexerRetryableException) failures.get(0).cause()).getStatusCode());
  }

  // A retry of a batch doesn't re-send the documents OpenSearch accepted, nor one that failed permanently, whose failure
  // is reported again.
  @Test
  public void testRetrySendsOnlyUnacceptedDocuments() throws Exception {
    stubBulk(statuses("doc1", 201, "doc2", 429, "doc3", 400),
        statuses("doc2", 429),
        statuses("doc2", 201));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/retry.conf").getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(Document.create("doc1"));
    messenger.sendForIndexing(Document.create("doc2"));
    messenger.sendForIndexing(Document.create("doc3"));
    indexer.run(3);

    assertEquals(List.of(List.of("doc1", "doc2", "doc3"), List.of("doc2"), List.of("doc2")), bulkRequestIds(mockClient, 3));
    assertEquals(3, messenger.getSentEvents().size());
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc1"));
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc2"));
    assertEquals(Event.Type.FAIL, eventType(messenger, "doc3"));
  }

  // Without indexer.maxRetries, a delete that throws after the upload before it was indexed fails only the delete: the
  // upload counts as applied.
  @Test
  public void testDeleteFailureAfterUploadFailsOnlyDeleteWithoutRetries() throws Exception {
    BulkResponse uploaded = bulkResponse(statuses("doc1", 201));
    when(mockClient.bulk(any(BulkRequest.class))).thenReturn(uploaded).thenThrow(new IOException("connection reset"));
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/batching.conf").getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    Document doc1 = Document.create("doc1");
    Document doc2 = Document.create("doc2");
    doc2.setField("deleted", "true");

    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(doc1, doc2)));
    assertEquals(1, failures.size());
    assertSame(doc2, failures.get(0).document());
    assertEquals(-1, ((IndexerRetryableException) failures.get(0).cause()).getStatusCode());
  }

  // Once part of a batch is accepted, a delete that keeps failing fails only the delete, not the accepted upload, and
  // the retries send only the delete.
  @Test
  public void testFailureAfterPartialAcceptanceIsPerDocument() throws Exception {
    BulkResponse uploaded = bulkResponse(statuses("doc1", 201));
    when(mockClient.bulk(any(BulkRequest.class))).thenReturn(uploaded).thenThrow(new IOException("connection reset"));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    Document doc2 = Document.create("doc2");
    doc2.setField("deleted", "true");
    messenger.sendForIndexing(Document.create("doc1"));
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    // the upload, then the delete on the first attempt and each of the 3 retries
    assertEquals(List.of(List.of("doc1"), List.of("doc2"), List.of("doc2"), List.of("doc2"), List.of("doc2")),
        bulkRequestIds(mockClient, 5));
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc1"));
    assertEquals(Event.Type.FAIL, eventType(messenger, "doc2"));
  }

  // A delete-by-query that completed is not sent again by the retry: it would delete the documents after it in the batch
  // that OpenSearch already accepted, and which the retry doesn't send again.
  @Test
  public void testRetryDoesNotResendCompletedDeleteByQuery() throws Exception {
    deleteByQuerySucceeds();
    stubBulk(statuses("child1", 201, "child2", 429),
        statuses("child2", 201));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(deleteByQueryDoc("deleteChildren", "P"));
    messenger.sendForIndexing(Document.create("child1"));
    messenger.sendForIndexing(Document.create("child2"));
    indexer.run(3);

    verify(mockClient, times(1)).deleteByQuery(any(DeleteByQueryRequest.class));
    assertEquals(List.of(List.of("child1", "child2"), List.of("child2")), bulkRequestIds(mockClient, 2));
    assertTrue(messenger.getSentEvents().stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  // After a retryable failure, the rest of the batch isn't sent on that attempt, so the retry resumes in input order:
  // a delete-by-query is never sent before an earlier upload that the retry sends again.
  @Test
  public void testRetryResumesInInputOrder() throws Exception {
    deleteByQuerySucceeds();
    stubBulk(statuses("doc1", 429),
        statuses("doc1", 201),
        statuses("doc3", 201));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(Document.create("doc1"));
    messenger.sendForIndexing(deleteByQueryDoc("doc2", "P"));
    messenger.sendForIndexing(Document.create("doc3"));
    indexer.run(3);

    InOrder inOrder = Mockito.inOrder(mockClient);
    inOrder.verify(mockClient, times(2)).bulk(any(BulkRequest.class));
    inOrder.verify(mockClient).deleteByQuery(any(DeleteByQueryRequest.class));
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));
    assertEquals(List.of(List.of("doc1"), List.of("doc1"), List.of("doc3")), bulkRequestIds(mockClient, 3));
    assertTrue(messenger.getSentEvents().stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  // A subclass that passes on part of a send with withDocuments keeps the order across attempts: with PendingSend.of,
  // every attempt would look final, and the delete-by-query would be sent before the retry of doc1.
  @Test
  public void testRetryResumesInInputOrderWhenASubclassPassesOnPartOfTheSend() throws Exception {
    deleteByQuerySucceeds();
    stubBulk(statuses("doc1", 429),
        statuses("doc1", 201),
        statuses("doc3", 201));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new LeavingOutOpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(Document.create("doc1"));
    messenger.sendForIndexing(Document.create("leftOut"));
    messenger.sendForIndexing(deleteByQueryDoc("doc2", "P"));
    messenger.sendForIndexing(Document.create("doc3"));
    indexer.run(4);

    InOrder inOrder = Mockito.inOrder(mockClient);
    inOrder.verify(mockClient, times(2)).bulk(any(BulkRequest.class));
    inOrder.verify(mockClient).deleteByQuery(any(DeleteByQueryRequest.class));
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));
    assertEquals(List.of(List.of("doc1"), List.of("doc1"), List.of("doc3")), bulkRequestIds(mockClient, 3));
    assertEquals(4, messenger.getSentEvents().size());
    assertTrue(messenger.getSentEvents().stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  // The final attempt sends the whole rest of the batch, since no retry follows it.
  @Test
  public void testFinalAttemptSendsEverything() throws Exception {
    deleteByQuerySucceeds();
    stubBulk(statuses("doc1", 429),
        statuses("doc1", 429),
        statuses("doc3", 201));

    TestMessenger messenger = new TestMessenger();
    Config config = retryWithDeletesConfig().withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(1));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(Document.create("doc1"));
    messenger.sendForIndexing(deleteByQueryDoc("doc2", "P"));
    messenger.sendForIndexing(Document.create("doc3"));
    indexer.run(3);

    verify(mockClient, times(1)).deleteByQuery(any(DeleteByQueryRequest.class));
    assertEquals(List.of(List.of("doc1"), List.of("doc1"), List.of("doc3")), bulkRequestIds(mockClient, 3));
    assertEquals(Event.Type.FAIL, eventType(messenger, "doc1"));
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc2"));
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc3"));
  }

  // A document marked for delete by query with a null value fails on its own, without failing its batch.
  @Test
  public void testDeleteByQueryWithNullValueFailsDocument() throws Exception {
    deleteByQuerySucceeds();
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/testDeleteByQuery.conf").getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    Document nullValue = Document.create("doc1");
    nullValue.setField("deleted", "true");
    nullValue.setField("field", "author");
    nullValue.setField("value", (String) null);
    Document valid = Document.create("doc2");
    valid.setField("deleted", "true");
    valid.setField("field", "author");
    valid.setField("value", "someone");

    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(nullValue, valid)));
    assertEquals(1, failures.size());
    assertTrue(failures.get(0).document() == nullValue);

    ArgumentCaptor<DeleteByQueryRequest> captor = ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(mockClient, times(1)).deleteByQuery(captor.capture());
    TermsQuery terms = captor.getValue().query().bool().should().get(0).terms();
    assertEquals("author", terms.field());
    assertEquals(List.of("someone"), terms.terms().value().stream().map(FieldValue::stringValue).toList());
  }

  // An invalid delete-by-query fails on its own: it doesn't drop an earlier upload of the same id from the batch.
  @Test
  public void testDeleteByQueryWithNullValueKeepsEarlierUpload() throws Exception {
    stubBulk(statuses("doc1", 201));
    OpenSearchIndexer indexer = new OpenSearchIndexer(ConfigFactory.load("OpenSearchIndexerTest/testDeleteByQuery.conf").getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    Document upload = Document.create("doc1");
    Document nullValue = Document.create("doc1");
    nullValue.setField("deleted", "true");
    nullValue.setField("field", "author");
    nullValue.setField("value", (String) null);

    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(upload, nullValue)));
    assertEquals(1, failures.size());
    assertTrue(failures.get(0).document() == nullValue);
    assertEquals(List.of(List.of("doc1")), bulkRequestIds(mockClient, 1));
    verify(mockClient, never()).deleteByQuery(any(DeleteByQueryRequest.class));
  }

  // A valid delete-by-query doesn't drop an earlier upload with the same id. The upload is sent first, and the query
  // decides whether to delete it: pinned for an upload the query matches (doc1, parent P) and one it doesn't (doc2,
  // parent Q).
  @Test
  public void testDeleteByQueryKeepsEarlierUploadOfSameId() throws Exception {
    deleteByQuerySucceeds();
    stubBulk(statuses("doc1", 201, "doc2", 201));
    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    Document matched = Document.create("doc1", "test_run");
    matched.setField("parent", "P");
    Document unmatched = Document.create("doc2", "test_run");
    unmatched.setField("parent", "Q");
    messenger.sendForIndexing(matched);
    messenger.sendForIndexing(unmatched);
    messenger.sendForIndexing(deleteByQueryDoc("doc1", "P"));
    messenger.sendForIndexing(deleteByQueryDoc("doc2", "P"));
    indexer.run(4);

    InOrder inOrder = Mockito.inOrder(mockClient);
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));
    inOrder.verify(mockClient).deleteByQuery(any(DeleteByQueryRequest.class));
    assertEquals(List.of(List.of("doc1", "doc2")), bulkRequestIds(mockClient, 1));
    ArgumentCaptor<DeleteByQueryRequest> captor = ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(mockClient).deleteByQuery(captor.capture());
    TermsQuery terms = captor.getValue().query().bool().should().get(0).terms();
    assertEquals("parent", terms.field());
    assertEquals(List.of("P", "P"), terms.terms().value().stream().map(FieldValue::stringValue).toList());
    assertEquals(4, messenger.getSentEvents().size());
    assertTrue(messenger.getSentEvents().stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  // A batch's delete-by-queries are sent one per index. When one index's fails and the batch is retried, the retry
  // doesn't send again the delete-by-query another index completed, which could delete documents written since.
  @Test
  public void testRetryDoesNotResendDeleteByQueryCompletedForOtherIndex() throws Exception {
    DeleteByQueryResponse noFailures = Mockito.mock(DeleteByQueryResponse.class);
    when(noFailures.failures()).thenReturn(new ArrayList<>());
    // index-b's first delete-by-query fails; every other succeeds
    AtomicBoolean failIndexB = new AtomicBoolean(true);
    when(mockClient.deleteByQuery(any(DeleteByQueryRequest.class))).thenAnswer(invocation -> {
      DeleteByQueryRequest request = invocation.getArgument(0);
      if (request.index().equals(List.of("index-b")) && failIndexB.getAndSet(false)) {
        throw new IOException("connection reset");
      }
      return noFailures;
    });

    TestMessenger messenger = new TestMessenger();
    Config config = retryWithDeletesConfig()
        .withValue("indexer.indexOverrideField", ConfigValueFactory.fromAnyRef("idx"))
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(10));
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    Document inA = deleteByQueryDoc("docA", "P");
    inA.setField("idx", "index-a");
    Document inB = deleteByQueryDoc("docB", "P");
    inB.setField("idx", "index-b");
    messenger.sendForIndexing(inA);
    messenger.sendForIndexing(inB);
    // both documents are sent in the batch the final flush makes, which holds every index's documents
    indexer.run(2);

    ArgumentCaptor<DeleteByQueryRequest> captor = ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(mockClient, times(3)).deleteByQuery(captor.capture());
    List<List<String>> indexes = captor.getAllValues().stream().map(DeleteByQueryRequest::index).toList();
    assertEquals(1, indexes.stream().filter(List.of("index-a")::equals).count());
    assertEquals(2, indexes.stream().filter(List.of("index-b")::equals).count());
    assertTrue(messenger.getSentEvents().stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  // A 409 is accepted for a versioned upload only when the response item lines up with that upload. A misaligned
  // response can't be matched to the documents sent, so it fails as before.
  @Test
  public void testMisalignedUploadConflictNotAccepted() throws Exception {
    stubBulk(statuses("other", 409));
    Document doc1 = Document.create("doc1");
    doc1.setField("my_version_field", 1L);

    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc1))));
  }

  @Test
  public void testMisalignedDeleteConflictNotAccepted() throws Exception {
    stubBulk(statuses("other", 409));
    Document delete = Document.create("doc1");
    delete.setField("my_version_field", 1L);
    delete.setField("deleted", "true");

    OpenSearchIndexer indexer = new OpenSearchIndexer(versionedDeleteConfig().getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(delete))));
  }

  // A request that throws in the middle of a batch, after an earlier request was applied, fails only its own documents,
  // and the documents after it are held back. The retry sends only those: the upload already applied isn't sent again.
  @Test
  public void testRequestThrowingMidBatchDoesNotResendAppliedDocuments() throws Exception {
    DeleteByQueryResponse noFailures = Mockito.mock(DeleteByQueryResponse.class);
    when(noFailures.failures()).thenReturn(new ArrayList<>());
    when(mockClient.deleteByQuery(any(DeleteByQueryRequest.class)))
        .thenThrow(new IOException("connection reset"))
        .thenReturn(noFailures);
    stubBulk(statuses("doc1", 201), statuses("doc3", 201));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(Document.create("doc1"));
    messenger.sendForIndexing(deleteByQueryDoc("doc2", "P"));
    messenger.sendForIndexing(Document.create("doc3"));
    indexer.run(3);

    InOrder inOrder = Mockito.inOrder(mockClient);
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));
    inOrder.verify(mockClient, times(2)).deleteByQuery(any(DeleteByQueryRequest.class));
    inOrder.verify(mockClient).bulk(any(BulkRequest.class));
    assertEquals(List.of(List.of("doc1"), List.of("doc3")), bulkRequestIds(mockClient, 2));
    assertEquals(3, messenger.getSentEvents().size());
    assertTrue(messenger.getSentEvents().stream().allMatch(e -> e.getType() == Event.Type.FINISH));
  }

  // Called directly, after an upload was applied: the request that threw fails only its own documents instead of
  // throwing. A send made with PendingSend.of is final, so the later upload is sent rather than held back.
  @Test
  public void testRequestThrowingMidBatchFailsOnlyItsDocuments() throws Exception {
    when(mockClient.deleteByQuery(any(DeleteByQueryRequest.class))).thenThrow(new IOException("connection reset"));
    stubBulk(statuses("doc1", 201));
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);
    Document doc1 = Document.create("doc1");
    Document doc2 = deleteByQueryDoc("doc2", "P");
    Document doc3 = Document.create("doc3");

    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(doc1, doc2, doc3)));
    assertEquals(1, failures.size());
    assertSame(doc2, failures.get(0).document());
    assertEquals(-1, ((IndexerRetryableException) failures.get(0).cause()).getStatusCode());
    assertEquals(List.of(List.of("doc1"), List.of("doc3")), bulkRequestIds(mockClient, 2));
  }

  // A delete by id response with some deletes rejected fails only those deletes; the retry sends only them.
  @Test
  public void testDeleteByIdFailuresArePerDocument() throws Exception {
    stubBulk(statuses("doc1", 200, "doc2", 429, "doc3", 400),
        statuses("doc2", 200));

    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(retryWithDeletesConfig().getConfig("indexer"),
        new IndexerContext(messenger, false, "testing", null), mockClient);
    for (String id : List.of("doc1", "doc2", "doc3")) {
      Document delete = Document.create(id);
      delete.setField("deleted", "true");
      messenger.sendForIndexing(delete);
    }
    indexer.run(3);

    assertEquals(List.of(List.of("doc1", "doc2", "doc3"), List.of("doc2")), bulkRequestIds(mockClient, 2));
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc1"));
    assertEquals(Event.Type.FINISH, eventType(messenger, "doc2"));
    assertEquals(Event.Type.FAIL, eventType(messenger, "doc3"));
  }

  // Starts a server that indexes any bulk request without "big" in it, and rejects one with "big" with HTTP 413 and a
  // non-JSON body, as OpenSearch does for a body over http.max_content_length unless it is the only document.
  private static HttpServer startRequestTooLargeServer(List<List<String>> requests, boolean rejectBigAlone) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext("/", exchange -> {
      String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
      List<String> ids = new ArrayList<>();
      java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("\"_id\":\"([^\"]+)\"").matcher(body);
      while (matcher.find()) {
        ids.add(matcher.group(1));
      }
      requests.add(ids);
      byte[] response;
      if (ids.contains("big") && (rejectBigAlone || ids.size() > 1)) {
        response = "<html><body>413 Request Entity Too Large</body></html>".getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/html");
        exchange.sendResponseHeaders(413, response.length);
      } else {
        StringBuilder items = new StringBuilder();
        for (String id : ids) {
          items.append(items.length() == 0 ? "" : ",").append("{\"index\":{\"_index\":\"lucille-default\",\"_id\":\"")
              .append(id).append("\",\"result\":\"created\",\"status\":201}}");
        }
        response = ("{\"took\":1,\"errors\":false,\"items\":[" + items + "]}").getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, response.length);
      }
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(response);
      }
      exchange.close();
    });
    server.start();
    return server;
  }

  private static List<Event> indexAgainst(HttpServer server, boolean split, String... ids) throws Exception {
    Config config = ConfigFactory.load("OpenSearchIndexerTest/config.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(ids.length))
        .withValue("indexer.opensearch.url", ConfigValueFactory.fromAnyRef("http://localhost:" + server.getAddress().getPort()))
        .withValue("indexer.opensearch.splitOnRequestTooLarge", ConfigValueFactory.fromAnyRef(split));
    TestMessenger messenger = new TestMessenger();
    OpenSearchIndexer indexer = new OpenSearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", "run1"));
    try {
      for (String id : ids) {
        messenger.sendForIndexing(Document.create(id));
      }
      indexer.run(ids.length);
    } finally {
      indexer.closeConnection();
    }
    return messenger.getSentEvents();
  }

  // With opensearch.splitOnRequestTooLarge, a 413 splits the batch in half until each part is accepted, and the
  // document that is too large on its own fails by itself.
  @Test
  public void testRequestTooLargeIsSplit() throws Exception {
    List<List<String>> requests = Collections.synchronizedList(new ArrayList<>());
    HttpServer server = startRequestTooLargeServer(requests, true);
    List<Event> events;
    try {
      events = indexAgainst(server, true, "doc1", "doc2", "big", "doc4");
    } finally {
      server.stop(0);
    }

    assertEquals(List.of(List.of("doc1", "doc2", "big", "doc4"), List.of("doc1", "doc2"), List.of("big", "doc4"),
        List.of("big"), List.of("doc4")), requests);
    assertEquals(4, events.size());
    for (Event event : events) {
      assertEquals(event.getDocumentId(), "big".equals(event.getDocumentId()) ? Type.FAIL : Type.FINISH, event.getType());
    }
  }

  // A 413 that the split resolves fails nothing.
  @Test
  public void testRequestTooLargeSplitSucceeds() throws Exception {
    List<List<String>> requests = Collections.synchronizedList(new ArrayList<>());
    HttpServer server = startRequestTooLargeServer(requests, false);
    List<Event> events;
    try {
      events = indexAgainst(server, true, "doc1", "big", "doc3");
    } finally {
      server.stop(0);
    }

    assertEquals(List.of(List.of("doc1", "big", "doc3"), List.of("doc1"), List.of("big", "doc3"), List.of("big"),
        List.of("doc3")), requests);
    assertTrue(events.stream().allMatch(e -> e.getType() == Type.FINISH));
  }

  // Without the option, a 413 fails the whole batch, as before.
  @Test
  public void testRequestTooLargeNotSplitByDefault() throws Exception {
    List<List<String>> requests = Collections.synchronizedList(new ArrayList<>());
    HttpServer server = startRequestTooLargeServer(requests, true);
    List<Event> events;
    try {
      events = indexAgainst(server, false, "doc1", "big");
    } finally {
      server.stop(0);
    }

    assertEquals(1, requests.size());
    assertEquals(2, events.size());
    assertTrue(events.stream().allMatch(e -> e.getType() == Type.FAIL));
  }
}
