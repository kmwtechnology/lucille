package com.kmwllc.lucille.elasticsearch.indexer;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.ErrorCause;
import co.elastic.clients.elasticsearch._types.ErrorResponse;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch._types.query_dsl.TermsQuery;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.DeleteByQueryRequest;
import co.elastic.clients.elasticsearch.core.DeleteByQueryResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.DeleteOperation;
import co.elastic.clients.elasticsearch.core.bulk.IndexOperation;
import co.elastic.clients.elasticsearch._types.VersionType;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import co.elastic.clients.elasticsearch.indices.ElasticsearchIndicesClient;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.endpoints.BooleanResponse;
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
import com.kmwllc.lucille.core.IndexerRetryableException;
import com.kmwllc.lucille.core.KafkaDocument;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.message.IndexerMessenger;
import com.kmwllc.lucille.message.MessengerException;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.HashMap;
import java.util.Random;
import java.util.TreeMap;
import java.util.List;
import java.util.function.Function;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ElasticsearchIndexerTest {

  private ElasticsearchClient mockClient;
  private ElasticsearchIndicesClient mockIndicesClient;

  @Before
  public void setup() throws IOException {
    setupElasticsearchClient();
  }

  private void setupElasticsearchClient() throws IOException {
    mockClient = Mockito.mock(ElasticsearchClient.class);

    // make first call to validateConnection succeed but subsequent calls to fail
    Mockito.when(mockClient.ping()).thenReturn(new BooleanResponse(true), new BooleanResponse(false));

    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(mockClient.bulk(any(BulkRequest.class))).thenReturn(mockResponse);

    DeleteByQueryResponse mockDeleteByQueryResponse = Mockito.mock(DeleteByQueryResponse.class);
    when(mockClient.deleteByQuery(any(DeleteByQueryRequest.class))).thenReturn(mockDeleteByQueryResponse);
    when(mockDeleteByQueryResponse.failures()).thenReturn(new ArrayList<>());

    mockIndicesClient = Mockito.mock(ElasticsearchIndicesClient.class);
    when(mockClient.indices()).thenReturn(mockIndicesClient);
  }

  /**
   * Tests that the indexer correctly polls completed documents from the destination topic and sends them to
   * Elasticsearch.
   *
   * @throws Exception
   */
  @Test
  public void testElasticsearchIndexer() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    Assert.assertEquals(2, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    for (int i = 1; i <= events.size(); i++) {
      Assert.assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      Assert.assertEquals(Event.Type.FINISH, events.get(i - 1).getType());
    }
  }

  // When childDocumentsField is not configured, children are not indexed with a warning and indexing still succeeds.
  @Test
  public void testIndexerWithChildDocsNoChildField() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    doc.addChild(Document.create("childDoc1", "test_run"));

    Document doc2 = Document.create("doc2", "test_run");
    Document childDoc2 = Document.create("childDoc2", "test_run");
    doc2.addChild(childDoc2);
    childDoc2.addChild(Document.create("child_childDoc2", "test_run"));

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    Assert.assertEquals(2, messenger.getSentEvents().size());
  }

  @Test
  public void testChildDocumentsIndexed() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/childDocuments.conf");

    Document child1 = Document.create("child1");
    child1.setField("child_field", "value1");

    Document child2 = Document.create("child2");
    child2.setField("child_field", "value2");

    Document parent = Document.create("parent1");
    parent.setField("parent_field", "parentValue");
    parent.addChild(child1);
    parent.addChild(child2);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/blacklist.conf")
        .withValue("indexer.elasticsearch.childDocumentsField", com.typesafe.config.ConfigValueFactory.fromAnyRef("children"));

    Document child = Document.create("child1");
    child.setField("ignoreField1", "shouldBeRemoved");
    child.setField("normalField", "shouldBeKept");

    Document parent = Document.create("doc1");
    parent.addChild(child);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/childDocuments.conf");

    Document grandchild = Document.create("grandchild1");
    grandchild.setField("grandchild_field", "gcValue");

    Document child = Document.create("child1");
    child.setField("child_field", "childValue");
    child.addChild(grandchild);

    Document parent = Document.create("parent1");
    parent.addChild(child);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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
  public void testElasticsearchIndexerUpdate() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/updateConfig.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    indexer.run(2);

    Assert.assertEquals(2, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    for (int i = 1; i <= events.size(); i++) {
      Assert.assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      Assert.assertEquals(Event.Type.FINISH, events.get(i - 1).getType());
    }
  }

  // When throwing an exception, all documents fail
  @Test
  public void testElasticsearchIndexerException() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/exception.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");
    Document doc4 = Document.create("doc4", "test_run");
    Document doc5 = Document.create("doc5", "test_run");

    ElasticsearchIndexer indexer = new ErroringElasticsearchIndexer(config.getConfig("indexer"), messenger, "testing", mockClient);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);
    messenger.sendForIndexing(doc4);
    messenger.sendForIndexing(doc5);
    indexer.run(5);

    List<Event> events = messenger.getSentEvents();
    Assert.assertEquals(5, events.size());
    for (int i = 1; i <= events.size(); i++) {
      Assert.assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      Assert.assertEquals(Event.Type.FAIL, events.get(i - 1).getType());
    }
  }

  // When specific documents have an error, they are returned by sendToIndex & the method does not throw an Exception
  @Test
  public void testElasticsearchDocumentErrors() throws Exception {
    ElasticsearchClient mockClient2 = Mockito.mock(ElasticsearchClient.class);

    // make first call to validateConnection succeed but subsequent calls to fail
    Mockito.when(mockClient2.ping()).thenReturn(new BooleanResponse(true), new BooleanResponse(false));

    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(mockClient2.bulk(any(BulkRequest.class))).thenReturn(mockResponse);

    // mocking for the bulk response items and error causes
    BulkResponseItem mockItemDoc1 = Mockito.mock(BulkResponseItem.class);
    BulkResponseItem mockItemDoc2 = Mockito.mock(BulkResponseItem.class);
    BulkResponseItem mockItemDoc3 = Mockito.mock(BulkResponseItem.class);
    ErrorCause mockError = new ErrorCause.Builder().reason("mock reason").type("mock-type").build();
    Mockito.when(mockItemDoc1.error()).thenReturn(mockError);
    Mockito.when(mockItemDoc3.error()).thenReturn(mockError);

    Mockito.when(mockItemDoc1.id()).thenReturn("doc1");
    Mockito.when(mockItemDoc2.id()).thenReturn("doc2");
    // testing that the idOverride field doesn't prevent a document from being returned in failed docs
    // the "id" will be set to be the override field. The exception would be thrown (instead of adding to failed docs)
    // if the id returned here doesn't match the id the doc gets indexed with.
    Mockito.when(mockItemDoc3.id()).thenReturn("something_else");

    List<BulkResponseItem> bulkResponseItems = Arrays.asList(mockItemDoc1, mockItemDoc2, mockItemDoc3);
    Mockito.when(mockResponse.items()).thenReturn(bulkResponseItems);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/testOverride.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");
    doc3.setField("other_id", "something_else");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient2);
    List<IndexerFailure> failedDocs = indexer.sendToIndex(PendingSend.of(List.of(doc, doc2, doc3)));
    assertEquals(2, failedDocs.size());
    assertTrue(failedDocs.stream().anyMatch(p -> p.document().equals(doc)));
    assertFalse(failedDocs.stream().anyMatch(p -> p.document().equals(doc2)));
    assertTrue(failedDocs.stream().anyMatch(p -> p.document().equals(doc3)));
  }

  @Test
  public void testValidateConnection() throws Exception {
    ElasticsearchClient mockFailPingClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(mockFailPingClient.ping()).thenThrow(RuntimeException.class);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    Assert.assertTrue(indexer.validateConnection()); // should only work the first time with the mockClient
    Assert.assertFalse(indexer.validateConnection());
    Assert.assertFalse(indexer.validateConnection());

    ElasticsearchIndexer bypassClientIndexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, true, "testing", null));
    Assert.assertTrue(bypassClientIndexer.validateConnection());

    ElasticsearchIndexer failPingClientIndexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockFailPingClient);
    Assert.assertFalse(failPingClientIndexer.validateConnection());
  }

  @Test
  public void testMultipleBatches() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(3)).bulk(bulkRequestArgumentCaptor.capture());

    List<BulkRequest> bulkRequestValue = bulkRequestArgumentCaptor.getAllValues();
    assertEquals(3, bulkRequestValue.size());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation indexRequest = requests.get(0).index();

    assertEquals(doc5.getId(), indexRequest.id());

    Assert.assertEquals(5, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    Assert.assertEquals("doc1", events.get(0).getDocumentId());
    Assert.assertEquals(Event.Type.FINISH, events.get(0).getType());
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(ops.size()));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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
    // add, delete, then re-add the SAME id in one batch. ElasticsearchIndexer collapses a batch per id (last write
    // wins): each operation removes the id from the opposite set, so an id ends up in either the upload set or the
    // delete set, never both. The final operation here is the re-add, so the id resolves to a single upload (carrying
    // the latest version) and no delete — the correct final state. Mirrors SolrIndexerTest.testSolrIndexerAddDeleteAdd,
    // but asserts the collapsed result rather than Solr's in-order replay, since the two reach the correct final state
    // by different means.
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(3));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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
    IndexOperation<?> indexRequest = operations.get(0).index();
    assertNotNull("the id must resolve to an upload, not a delete, since the last operation was a re-add", indexRequest);
    assertEquals("doc1", indexRequest.id());
    // The surviving upload is the second add (version 2), not the first.
    Map<String, Object> indexed = asSent(indexRequest.document());
    assertEquals("2", indexed.get("version"));
  }

  @Test
  public void testDeletion() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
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
      assertNotNull(deleteByQueryRequest.query());
      BoolQuery query = deleteByQueryRequest.query().bool();
      // check that we did not set filter, must or mustnot
      assertEquals(0, query.filter().size());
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/testDeleteByQuery.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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
    assertNotNull(deleteByQueryRequestValue.query());
    BoolQuery query = deleteByQueryRequestValue.query().bool();
    assertEquals("1", query.minimumShouldMatch());

    // check that bool query does not contain any filter/must/mustnots
    assertEquals(0, query.filter().size());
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
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(ConfigFactory.load("ElasticsearchIndexerTest/batching.conf").getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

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
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(ConfigFactory.load("ElasticsearchIndexerTest/batching.conf").getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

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
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(ConfigFactory.load("ElasticsearchIndexerTest/batching.conf").getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf")
        .withValue("indexer.idOverrideField", ConfigValueFactory.fromAnyRef("other_id"));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf")
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("file_expired"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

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
  public void testElasticsearchIndexerNestedJson() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode jsonNode = mapper.readTree("{\"a\": [{\"aa\":1}, {\"aa\": 2}] }");
    doc.setField("myJsonField", jsonNode);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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

    Assert.assertEquals(1, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    Assert.assertEquals("doc1", events.get(0).getDocumentId());
    Assert.assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testElasticsearchIndexerNestedJsonMultivalued() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode jsonNode = mapper.readTree("{\"a\": [{\"aa\":1}, {\"aa\": 2}] }");
    doc.setField("myJsonField", jsonNode);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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

    Assert.assertEquals(1, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    Assert.assertEquals("doc1", events.get(0).getDocumentId());
    Assert.assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  @Test
  public void testElasticsearchIndexerNestedJsonWithObjects() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode jsonNode = mapper.readTree("{\"a\": {\"aa\":1}, \"b\":{\"ab\": 2} }");
    doc.setField("myJsonField", jsonNode);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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

    Assert.assertEquals(1, messenger.getSentEvents().size());

    List<Event> events = messenger.getSentEvents();
    Assert.assertEquals("doc1", events.get(0).getDocumentId());
    Assert.assertEquals(Event.Type.FINISH, events.get(0).getType());
  }


  @Test
  public void testRouting() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/routing.conf");

    Document doc = Document.create("doc1");
    doc.setField("routing", "routing1");
    doc.setField("field1", "value1");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);
    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();

    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    assertEquals("doc1", indexRequest.id());

    // routing has been set appropriately even though routing field has been deleted by blacklist
    // note that id has also been deleted from the document, but the id is still passed to the ElasticSearch Index
    // to id documents.
    assertEquals("routing1", indexRequest.routing());
    assertEquals(Map.of("field1", "value1"), asSent(indexRequest.document()));
  }

  @Test
  public void testRoutingAndUpdate() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/routingAndUpdate.conf");

    Document doc = Document.create("doc1");
    doc.setField("routing", "routing1");
    doc.setField("field1", "value1");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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
  public void testDocumentVersioning() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioning.conf");

    KafkaDocument doc = new KafkaDocument(
        new ObjectMapper().createObjectNode()
            .put("id", "doc1")
            .put("field1", "value1"));
    doc.setKafkaMetadata("testing", 0, 100, null);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();

    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    assertEquals("doc1", indexRequest.id());
    assertEquals(Long.valueOf(100), indexRequest.version());
    assertEquals(VersionType.ExternalGte, indexRequest.versionType());
    assertEquals(Map.of("id", "doc1", "field1", "value1"), asSent(indexRequest.document()));
  }

  @Test
  public void testUpdateWithExternalVersionTypeFails() {
    // a version on a bulk update action is rejected by the engine with a 400, so the combination fails at startup
    for (String type : List.of("External", "ExternalGte", "external_gte")) {
      Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioningUpdate.conf")
          .withValue("indexer.elasticsearch.versionType", ConfigValueFactory.fromAnyRef(type));
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
          () -> new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient));
      assertTrue(e.getMessage().contains("elasticsearch.update"));
      assertTrue(e.getMessage().contains("elasticsearch.versionType"));
    }
  }

  @Test
  public void testUpdateWithInternalVersionTypeSendsNoVersion() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioningUpdate.conf")
        .withValue("indexer.elasticsearch.versionType", ConfigValueFactory.fromAnyRef("Internal"));

    KafkaDocument doc = new KafkaDocument(
        new ObjectMapper().createObjectNode()
            .put("id", "doc1")
            .put("field1", "value1"));
    doc.setKafkaMetadata("testing", 0, 100, null);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/routing.conf")
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("deleted"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"))
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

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
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("routing", "parent1");
    doc.setField("deleted", "true");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    assertNull(captor.getValue().operations().get(0).delete().routing());
  }

  private static Config versionedDeleteConfig() {
    return ConfigFactory.load("ElasticsearchIndexerTest/versioning.conf")
        .withValue("indexer.elasticsearch.versionField", ConfigValueFactory.fromAnyRef("my_version_field"))
        .withValue("indexer.deletionMarker.field", ConfigValueFactory.fromAnyRef("deleted"))
        .withValue("indexer.deletionMarker.value", ConfigValueFactory.fromAnyRef("true"));
  }

  // A delete by id carries the document's elasticsearch.versionField value, with elasticsearch.versionType.
  @Test
  public void testVersionedDeleteById() throws Exception {
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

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

  // A delete without elasticsearch.versionField is unversioned, and never takes its version from the Kafka offset, which is
  // not comparable to a versionField value.
  @Test
  public void testUnversionedDeleteById() throws Exception {
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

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

  // Without elasticsearch.versionType, a delete is unversioned even when the document has a version-like field.
  @Test
  public void testDeleteByIdWithoutVersionType() throws Exception {
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    doc.setField("my_version_field", 12345L);
    doc.setField("deleted", "true");
    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc))).isEmpty());

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(1)).bulk(captor.capture());
    assertNull(captor.getValue().operations().get(0).delete().version());
    assertNull(captor.getValue().operations().get(0).delete().versionType());
  }

  // Stubs the bulk request to reject doc1 with the given status.
  private void rejectBulkWith(int status) throws Exception {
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

  // A 409 on a versioned upload means the index already holds that version or a newer one, so the upload succeeds.
  @Test
  public void testStaleVersionedUploadSucceeds() throws Exception {
    rejectBulkWith(409);
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioning.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    KafkaDocument doc = new KafkaDocument(new ObjectMapper().createObjectNode().put("id", "doc1"));
    doc.setKafkaMetadata("testing", 0, 100, null);

    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(doc))).isEmpty());
  }

  // A bulk request can be applied even though its response is lost. Under External the retry has the same version as the
  // upload it repeats, so Elasticsearch rejects it (409); that must not fail the document.
  @Test
  public void testRetriedVersionedUploadConflictSucceeds() throws Exception {
    BulkResponse conflict = Mockito.mock(BulkResponse.class);
    BulkResponseItem item = Mockito.mock(BulkResponseItem.class);
    when(item.id()).thenReturn("doc1");
    when(item.status()).thenReturn(409);
    when(item.error()).thenReturn(new ErrorCause.Builder().reason("version conflict").type("version_conflict_engine_exception").build());
    when(conflict.errors()).thenReturn(true);
    when(conflict.items()).thenReturn(List.of(item));
    when(mockClient.bulk(any(BulkRequest.class)))
        .thenThrow(new IOException("Connection reset"))
        .thenReturn(conflict);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioning.conf")
        .withValue("indexer.elasticsearch.versionType", ConfigValueFactory.fromAnyRef("External"))
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(1))
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(1));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    KafkaDocument doc = new KafkaDocument(new ObjectMapper().createObjectNode().put("id", "doc1").put("run_id", "test_run"));
    doc.setKafkaMetadata("testing", 0, 100, null);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(mockClient, times(2)).bulk(captor.capture());
    for (BulkRequest request : captor.getAllValues()) {
      IndexOperation<?> upload = request.operations().get(0).index();
      assertEquals("doc1", upload.id());
      assertEquals(Long.valueOf(100L), upload.version());
      assertEquals(VersionType.External, upload.versionType());
    }

    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals("doc1", events.get(0).getDocumentId());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  // A 409 counts as success only for an upload sent with a version.
  @Test
  public void testUnversionedUploadConflictFails() throws Exception {
    rejectBulkWith(409);
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioning.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    Document doc = Document.create("doc1");
    List<IndexerFailure> failures = indexer.sendToIndex(PendingSend.of(List.of(doc)));

    assertEquals(1, failures.size());
    assertEquals(doc, failures.get(0).document());
  }

  // Any other error on a versioned upload still fails the document.
  @Test
  public void testVersionedUploadOtherErrorFails() throws Exception {
    rejectBulkWith(400);
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/versioning.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    KafkaDocument doc = new KafkaDocument(new ObjectMapper().createObjectNode().put("id", "doc1"));
    doc.setKafkaMetadata("testing", 0, 100, null);

    assertEquals(1, indexer.sendToIndex(PendingSend.of(List.of(doc))).size());
  }

  // A 409 on a versioned delete means the index already holds that version or a newer one, so the delete succeeds.
  @Test
  public void testStaleVersionedDeleteSucceeds() throws Exception {
    rejectBulkWith(409);
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    assertTrue(indexer.sendToIndex(PendingSend.of(List.of(deleteDoc(1L)))).isEmpty());
  }

  // Any other error on a versioned delete still fails the batch.
  @Test
  public void testVersionedDeleteOtherErrorFails() throws Exception {
    rejectBulkWith(400);
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(deleteDoc(1L)))));
  }

  // A 409 counts as success only for a delete sent with a version.
  @Test
  public void testUnversionedDeleteConflictFails() throws Exception {
    rejectBulkWith(409);
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(versionedDeleteConfig().getConfig("indexer"), new IndexerContext(new TestMessenger(), false, "testing", null), mockClient);

    assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(deleteDoc(null)))));
  }

  // When a send throws, a retry resends every pending document, including a versioned delete that already succeeded. Under External the replay
  // has the same version as the delete it repeats, so Elasticsearch rejects it (409); that must not fail the batch.
  @Test
  public void testReplayedVersionedDeleteSucceeds() throws Exception {
    ElasticsearchClient replayClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(replayClient.ping()).thenReturn(new BooleanResponse(true));
    Mockito.when(replayClient.indices()).thenReturn(Mockito.mock(ElasticsearchIndicesClient.class));

    BulkResponse deleted = Mockito.mock(BulkResponse.class);
    Mockito.when(deleted.items()).thenReturn(List.of());
    BulkResponse conflict = Mockito.mock(BulkResponse.class);
    BulkResponseItem item = Mockito.mock(BulkResponseItem.class);
    when(item.id()).thenReturn("doc1");
    when(item.status()).thenReturn(409);
    when(item.error()).thenReturn(new ErrorCause.Builder().reason("version conflict").type("version_conflict_engine_exception").build());
    when(conflict.errors()).thenReturn(true);
    when(conflict.items()).thenReturn(List.of(item));
    Mockito.when(replayClient.bulk(any(BulkRequest.class))).thenReturn(deleted, conflict);
    // fails the first attempt after the delete by id was sent, so the batch is retried
    DeleteByQueryResponse noFailures = Mockito.mock(DeleteByQueryResponse.class);
    Mockito.when(noFailures.failures()).thenReturn(new ArrayList<>());
    Mockito.when(replayClient.deleteByQuery(any(DeleteByQueryRequest.class)))
        .thenThrow(new IOException("Connection reset"))
        .thenReturn(noFailures);

    TestMessenger messenger = new TestMessenger();
    Config config = versionedDeleteConfig()
        .withValue("indexer.elasticsearch.versionType", ConfigValueFactory.fromAnyRef("External"))
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2))
        .withValue("indexer.deleteByQuery.fieldNameField", ConfigValueFactory.fromAnyRef("field"))
        .withValue("indexer.deleteByQuery.valueField", ConfigValueFactory.fromAnyRef("value"))
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(1))
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(1));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), replayClient);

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
    verify(replayClient, times(2)).deleteByQuery(any(DeleteByQueryRequest.class));

    List<Event> events = messenger.getSentEvents();
    assertEquals(2, events.size());
    for (Event event : events) {
      assertEquals(Event.Type.FINISH, event.getType());
    }
  }

  private void testJoin(String configPath, Document doc, Map<String, Object> expected) throws Exception {

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load(configPath);

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);

    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // add doc id to expected
    expected.put("id", doc.getId());
    assertEquals(expected, asSent(indexRequest.document()));
  }

  @Test
  public void testJoinParent() throws Exception {

    Document doc = Document.create("doc1");

    Map<String, Object> expected = new HashMap<>();
    expected.put("my_join_field", "parentName1");

    testJoin("ElasticsearchIndexerTest/joinParent.conf", doc, expected);
  }

  @Test
  public void testJoinChild() throws Exception {

    Document doc = Document.create("doc1");
    // define parent id
    doc.setField("parentDocumentIdSource1", "parentId1");

    Map<String, Object> joinData = new HashMap<>();
    joinData.put("name", "childName1");
    joinData.put("parent", "parentId1");

    Map<String, Object> expected = new HashMap<>();
    expected.put("parentDocumentIdSource1", "parentId1");
    expected.put("my_join_field", joinData);

    testJoin("ElasticsearchIndexerTest/joinChild.conf", doc, expected);
  }

  // A document that already has the join field fails even when the whitelist leaves the join field out, so a misconfigured
  // pipeline is caught instead of indexing documents with no join value.
  @Test
  public void testJoinFieldCollisionFailsWhenFiltered() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/joinParent.conf")
        .withValue("indexer.includeFields", ConfigValueFactory.fromIterable(List.of("id")));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);

    Document doc = Document.create("doc1", "test_run");
    doc.setField("my_join_field", "fromUpstream");
    messenger.sendForIndexing(doc);
    indexer.run(1);

    verify(mockClient, never()).bulk(any(BulkRequest.class));
    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FAIL, events.get(0).getType());
  }

  @Test
  public void testBulkResponseErroring() throws Exception {
    ElasticsearchClient mockClient2 = Mockito.mock(ElasticsearchClient.class);

    // make first call to validateConnection succeed but subsequent calls to fail
    Mockito.when(mockClient2.ping()).thenReturn(new BooleanResponse(true), new BooleanResponse(false));

    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");

    Document doc = Document.create("doc1", "test_run");
    Document doc2 = Document.create("doc2", "test_run");
    Document doc3 = Document.create("doc3", "test_run");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient2);
    messenger.sendForIndexing(doc);
    messenger.sendForIndexing(doc2);
    messenger.sendForIndexing(doc3);

    indexer.run(3);

    IndexerException exc = assertThrows(IndexerException.class, () -> indexer.sendToIndex(PendingSend.of(Arrays.asList(doc, doc2, doc3))));
    assertEquals("mock reason", exc.getMessage());

    List<Event> events = messenger.getSentEvents();
    assertEquals(3, events.size());
    for (int i = 1; i <= events.size(); i++) {
      Assert.assertEquals("doc" + i, events.get(i - 1).getDocumentId());
      Assert.assertEquals(Type.FAIL, events.get(i - 1).getType());
    }
  }

  /**
   * Tests that the indexer correctly ignores fields stated in the blacklist portion of the config file
   * Note that indexer would even ignore the "id" field if configured, removing the id field in the Lucille document.
   * However, the id would still be passed to the ElasticSearch index to id the documents.
   * @throws Exception
   */
  @Test
  public void testBlacklist() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/blacklist.conf");

    Document doc = Document.create("doc1");
    doc.setField("ignoreField1", "value1");
    doc.setField("ignoreField2", "value2");
    doc.setField("normalField", "normalValue");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that ignoreField1, ignoreField2, and id has been removed
    assertEquals(Map.of("normalField", "normalValue"), asSent(indexRequest.document()));
  }

  @Test
  public void testWhitelist() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/whitelist.conf");

    Document doc = Document.create("doc1");
    doc.setField("includeField1", "value1");
    doc.setField("includeField2", "value2");
    doc.setField("normalField", "normalValue");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that normalField and id have been removed
    assertEquals(Map.of("includeField1", "value1", "includeField2", "value2"), asSent(indexRequest.document()));
  }

  @Test
  public void testBlacklistAndWhitelist() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/whitelist.conf");

    Document doc = Document.create("doc1");
    doc.setField("ignoreField1", "value1");
    doc.setField("includeField2", "value2");
    doc.setField("normalField", "normalValue");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that ignoreField1, normalField, and id have been removed
    assertEquals(Map.of("includeField2", "value2"), asSent(indexRequest.document()));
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/blacklistWithOverride.conf");

    Document doc = Document.create("doc1");
    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that id and other_id has been removed
    assertEquals(Map.of("normalField", "normalValue"), asSent(indexRequest.document()));
  }

  @Test
  public void testWhitelistWithOverride() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/whitelistWithOverride.conf");

    Document doc = Document.create("doc1");
    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that id and other_id have been removed
    assertEquals(Map.of("normalField", "normalValue"), asSent(indexRequest.document()));
  }

  /**
   * Tests that the indexer correctly ignores fields stated in the blacklist portion of the config file
   * Even if idOverride exists, id is still removed and Indexer will use the idOverride as document id
   * @throws Exception
   */
  @Test
  public void testBlacklistWithOverride2() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/blacklistWithOverride2.conf");

    Document doc = Document.create("doc1");
    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that id has been removed and that other_id field remains
    assertEquals(Map.of("other_id", "otherId", "normalField", "normalValue"), asSent(indexRequest.document()));
  }

  @Test
  public void testWhitelistWithOverride2() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/whitelistWithOverride2.conf");

    Document doc = Document.create("doc1");
    doc.setField("normalField", "normalValue");
    doc.setField("other_id", "otherId");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that id and normalField have been removed and that other_id field remains
    assertEquals(Map.of("other_id", "otherId"), asSent(indexRequest.document()));
  }

  /**
   * Tests that the indexer correctly overrides the id if it exists in conf
   * @throws Exception
   */

  @Test
  public void testOverride() throws Exception {
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/testOverride.conf");

    Document doc = Document.create("doc1");
    doc.setField("other_id", "otherId");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
    // verify that bulk has been called by the mockClient once
    verify(mockClient, times(1)).bulk(bulkRequestArgumentCaptor.capture());

    BulkRequest br = bulkRequestArgumentCaptor.getValue();
    List<BulkOperation> requests = br.operations();
    IndexOperation<Map<String, Object>> indexRequest = requests.get(0).index();

    // check that id has been overwritten and that other_id field remains
    assertEquals(Map.of("id", "otherId", "other_id", "otherId"), asSent(indexRequest.document()));
  }

  @Test
  public void testInvalidConfig() {
    // cannot use the indexOverrideField
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/invalidConfig.conf");

    assertThrows(IllegalArgumentException.class,
        () -> new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient)
    );
  }

  @Test
  public void testCloseConnection() throws IOException {
    ElasticsearchTransport mockTransport = Mockito.mock(ElasticsearchTransport.class);
    ElasticsearchClient mockTransportClient = Mockito.mock(ElasticsearchClient.class);
    when(mockTransportClient._transport()).thenReturn(mockTransport);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/testOverride.conf");

    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), null);
    // will print out to the logs but no errors despite null client.
    indexer.closeConnection();

    // only the call to check if it is null
    indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    indexer.closeConnection();
    verify(mockClient, times(1))._transport();

    indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockTransportClient);
    indexer.closeConnection();
    // call to check if null (it isn't) and then a call to close.
    verify(mockTransportClient, times(2))._transport();
    verify(mockTransport, times(1)).close();

    // No error if the close goes wrong
    Mockito.doThrow(new RuntimeException("Mock Exception")).when(mockTransport).close();
    indexer.closeConnection();
  }

  /**
   * A bulk-API-level failure carrying an HTTP status (ElasticsearchException) should be rethrown as
   * an IndexerRetryableException carrying that same status code, so the base Indexer can apply its
   * retry policy.
   */
  @Test
  public void testBulkExceptionRethrownAsRetryableWithStatus() throws Exception {
    ElasticsearchClient throwingClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(throwingClient.ping()).thenReturn(new BooleanResponse(true));

    ErrorResponse errorResponse = ErrorResponse.of(b -> b
        .status(503)
        .error(ec -> ec.type("unavailable_shards_exception").reason("service unavailable")));
    Mockito.when(throwingClient.bulk(any(BulkRequest.class)))
        .thenThrow(new ElasticsearchException("es/bulk", errorResponse));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), throwingClient);

    Document doc = Document.create("doc1", "test_run");

    IndexerRetryableException exc =
        assertThrows(IndexerRetryableException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc))));
    assertEquals(503, exc.getStatusCode());
  }

  /**
   * A transport-level failure (IOException) carries no HTTP status, so it should be rethrown as an
   * IndexerRetryableException with the UNKNOWN_STATUS_CODE sentinel.
   */
  @Test
  public void testTransportFailureRethrownAsRetryableWithUnknownStatus() throws Exception {
    ElasticsearchClient throwingClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(throwingClient.ping()).thenReturn(new BooleanResponse(true));
    Mockito.when(throwingClient.bulk(any(BulkRequest.class)))
        .thenThrow(new IOException("connection refused"));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), throwingClient);

    Document doc = Document.create("doc1", "test_run");

    IndexerRetryableException exc =
        assertThrows(IndexerRetryableException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc))));
    assertEquals(IndexerRetryableException.UNKNOWN_STATUS_CODE, exc.getStatusCode());
  }

  /**
   * A per-document (item-level) error whose id matches an uploaded document should be returned in the
   * failedDocs set as an IndexerRetryableException carrying the item's HTTP status code, rather than
   * thrown. This lets the base Indexer retry only the documents whose status code is retryable.
   */
  @Test
  public void testItemLevelErrorReturnedAsRetryableWithStatus() throws Exception {
    ElasticsearchClient itemErrorClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(itemErrorClient.ping()).thenReturn(new BooleanResponse(true));

    BulkResponse mockResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(itemErrorClient.bulk(any(BulkRequest.class))).thenReturn(mockResponse);

    BulkResponseItem errorItem = Mockito.mock(BulkResponseItem.class);
    ErrorCause errorCause = new ErrorCause.Builder()
        .reason("too many requests").type("es_rejected_execution_exception").build();
    Mockito.when(errorItem.error()).thenReturn(errorCause);
    Mockito.when(errorItem.status()).thenReturn(429);
    Mockito.when(errorItem.id()).thenReturn("doc1");
    Mockito.when(mockResponse.items()).thenReturn(List.of(errorItem));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), itemErrorClient);

    Document doc = Document.create("doc1", "test_run");
    List<IndexerFailure> failedDocs = indexer.sendToIndex(PendingSend.of(List.of(doc)));

    assertEquals(1, failedDocs.size());
    Exception failure = failedDocs.get(0).cause();
    assertTrue(failure instanceof IndexerRetryableException);
    assertEquals(429, ((IndexerRetryableException) failure).getStatusCode());
  }

  @Test
  public void testDeleteByIdExceptionRethrownAsRetryableWithStatus() throws Exception {
    ElasticsearchClient throwingClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(throwingClient.ping()).thenReturn(new BooleanResponse(true));

    ErrorResponse errorResponse = ErrorResponse.of(b -> b
        .status(503)
        .error(ec -> ec.type("unavailable_shards_exception").reason("service unavailable")));
    Mockito.when(throwingClient.bulk(any(BulkRequest.class)))
        .thenThrow(new ElasticsearchException("es/bulk", errorResponse));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/batching.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), throwingClient);

    // marked for deletion by id only (no deleteByField field/value present) -> routed to deleteById
    Document doc = Document.create("doc1", "test_run");
    doc.setField("deleted", "true");

    IndexerRetryableException exc =
        assertThrows(IndexerRetryableException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc))));
    assertEquals(503, exc.getStatusCode());
  }

  @Test
  public void testDeleteByQueryExceptionRethrownAsRetryableWithStatus() throws Exception {
    ElasticsearchClient throwingClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(throwingClient.ping()).thenReturn(new BooleanResponse(true));
    Mockito.when(throwingClient.indices()).thenReturn(Mockito.mock(ElasticsearchIndicesClient.class));

    ErrorResponse errorResponse = ErrorResponse.of(b -> b
        .status(503)
        .error(ec -> ec.type("unavailable_shards_exception").reason("service unavailable")));
    Mockito.when(throwingClient.deleteByQuery(any(DeleteByQueryRequest.class)))
        .thenThrow(new ElasticsearchException("es/delete_by_query", errorResponse));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/testDeleteByQuery.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), throwingClient);

    // marked for deletion with deleteByField field/value present -> routed to deleteByQuery
    Document doc = Document.create("doc1", "test_run");
    doc.setField("deleted", "true");
    doc.setField("field", "doc1field");
    doc.setField("value", "doc1value");

    IndexerRetryableException exc =
        assertThrows(IndexerRetryableException.class, () -> indexer.sendToIndex(PendingSend.of(List.of(doc))));
    assertEquals(503, exc.getStatusCode());
  }

  /**
   * End-to-end check that a retryable bulk-level failure is actually retried: the client throws a
   * 503 (retryable under the default status codes) on the first attempt and succeeds on the second,
   * so the document should ultimately receive a FINISH event. Mirrors
   * OpenSearchIndexerTest#testRetrySucceedsOnSecondAttempt.
   */
  @Test
  public void testRetrySucceedsOnSecondAttempt() throws Exception {
    ElasticsearchClient retryClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(retryClient.ping()).thenReturn(new BooleanResponse(true));

    ErrorResponse errorResponse = ErrorResponse.of(b -> b
        .status(503)
        .error(ec -> ec.type("unavailable_shards_exception").reason("service unavailable")));
    BulkResponse successResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(successResponse.items()).thenReturn(List.of());

    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenThrow(new ElasticsearchException("es/bulk", errorResponse))
        .thenReturn(successResponse);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/retry.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);

    Document doc = Document.create("doc1", "test_run");
    messenger.sendForIndexing(doc);
    indexer.run(1);

    verify(retryClient, times(2)).bulk(any(BulkRequest.class));

    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  // The join field must not be left on the Document, or the retry finds it already set and fails the batch.
  @Test
  public void testJoinRetrySucceedsOnSecondAttempt() throws Exception {
    ElasticsearchClient retryClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(retryClient.ping()).thenReturn(new BooleanResponse(true));

    ErrorResponse errorResponse = ErrorResponse.of(b -> b
        .status(503)
        .error(ec -> ec.type("unavailable_shards_exception").reason("service unavailable")));
    BulkResponse successResponse = Mockito.mock(BulkResponse.class);
    Mockito.when(successResponse.items()).thenReturn(List.of());

    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenThrow(new ElasticsearchException("es/bulk", errorResponse))
        .thenReturn(successResponse);

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/joinParent.conf")
        .withValue("indexer.maxRetries", ConfigValueFactory.fromAnyRef(3))
        .withValue("indexer.retryWaitDurationMs", ConfigValueFactory.fromAnyRef(1));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);

    Document doc = Document.create("doc1");
    messenger.sendForIndexing(doc);
    indexer.run(1);

    ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
    verify(retryClient, times(2)).bulk(captor.capture());
    assertEquals(Map.of("id", "doc1", "my_join_field", "parentName1"),
        asSent(captor.getAllValues().get(1).operations().get(0).index().document()));
    assertFalse(doc.has("my_join_field"));

    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FINISH, events.get(0).getType());
  }

  /**
   * When the failure carries a status code that is not in the configured retryableStatusCodes list,
   * no retry should be attempted. Here the client throws a 503 but only 429 is configured as
   * retryable, so bulk() is called exactly once and the document fails.
   */
  @Test
  public void testNoRetryForNonRetryableStatusCode() throws Exception {
    ElasticsearchClient retryClient = Mockito.mock(ElasticsearchClient.class);
    Mockito.when(retryClient.ping()).thenReturn(new BooleanResponse(true));

    ErrorResponse errorResponse = ErrorResponse.of(b -> b
        .status(503)
        .error(ec -> ec.type("unavailable_shards_exception").reason("service unavailable")));
    Mockito.when(retryClient.bulk(any(BulkRequest.class)))
        .thenThrow(new ElasticsearchException("es/bulk", errorResponse));

    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/retryWith429Only.conf");
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), retryClient);

    Document doc = Document.create("doc1", "test_run");
    messenger.sendForIndexing(doc);
    indexer.run(1);

    verify(retryClient, times(1)).bulk(any(BulkRequest.class));

    List<Event> events = messenger.getSentEvents();
    assertEquals(1, events.size());
    assertEquals(Event.Type.FAIL, events.get(0).getType());
  }

  public static class ErroringElasticsearchIndexer extends ElasticsearchIndexer {

    public static final Spec SPEC = ElasticsearchIndexer.SPEC;

    public ErroringElasticsearchIndexer(Config config, IndexerMessenger messenger,
        String metricsPrefix, ElasticsearchClient client) {
      super(config, new IndexerContext(messenger, false, "testing", null), client);
    }

    @Override
    public List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException {
      throw new IndexerException("Test that errors when sending to indexer are correctly handled");
    }
  }

  // How long a concurrent-send test waits for the expected overlap before declaring a timeout.
  private static final long CONCURRENCY_WAIT_SECONDS = 2;

  /**
   * Verifies concurrent bulk sends through the real ElasticsearchIndexer.sendToIndex path (only the final client.bulk
   * call is mocked). The stub blocks each bulk until a second is also in the client, proving two real bulks overlap,
   * the limit is respected, doc2's batch finishes sending before doc0's, and batches still complete in dispatch order.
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
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2))
        .withValue("indexer.maxConcurrentBatches", ConfigValueFactory.fromAnyRef(maxConcurrentBatches));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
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
    List<Event> events = messenger.getSentEvents();
    assertEquals(6, events.size());
    for (int i = 0; i < 6; i++) {
      assertEquals("doc" + i, events.get(i).getDocumentId());
      assertEquals(Event.Type.FINISH, events.get(i).getType());
    }
    assertEquals(List.of("doc0", "doc2", "doc4"), completedBatches);
  }

  /**
   * With maxConcurrentBatches unset, every send runs on the indexer thread itself and never overlaps another.
   */
  @Test
  public void testSerialBatchesByDefault() throws Exception {
    AtomicInteger inClient = new AtomicInteger();
    AtomicInteger maxInClient = new AtomicInteger();
    Set<Thread> sendThreads = ConcurrentHashMap.newKeySet();
    BulkResponse response = Mockito.mock(BulkResponse.class);
    Mockito.when(mockClient.bulk(any(BulkRequest.class))).thenAnswer(invocation -> {
      recordingSend(inClient, maxInClient, sendThreads);
      return response;
    });
    TestMessenger messenger = new TestMessenger();
    Config config = ConfigFactory.load("ElasticsearchIndexerTest/config.conf")
        .withValue("indexer.batchSize", ConfigValueFactory.fromAnyRef(2));
    ElasticsearchIndexer indexer = new ElasticsearchIndexer(config.getConfig("indexer"), new IndexerContext(messenger, false, "testing", null), mockClient);
    for (int i = 0; i < 6; i++) {
      messenger.sendForIndexing(Document.create("doc" + i, "test_run"));
    }
    indexer.run(6);
    verify(mockClient, times(3)).bulk(any(BulkRequest.class));
    assertEquals(1, maxInClient.get());
    assertEquals(Set.of(Thread.currentThread()), sendThreads);
    List<Event> events = messenger.getSentEvents();
    assertEquals(6, events.size());
    for (int i = 0; i < 6; i++) {
      assertEquals("doc" + i, events.get(i).getDocumentId());
      assertEquals(Event.Type.FINISH, events.get(i).getType());
    }
  }

  // Body of a stubbed client.bulk call for testConcurrentBatches. Identifies the batch by its lowest doc id. Blocks
  // until a second send overlaps, and makes the doc0 batch wait for the doc2 batch to finish first.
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

  // Body of a stubbed client call for testSerialBatchesByDefault. The short sleep gives any overlap a chance to show.
  private static void recordingSend(AtomicInteger inClient, AtomicInteger maxInClient, Set<Thread> sendThreads)
      throws InterruptedException {
    sendThreads.add(Thread.currentThread());
    maxInClient.accumulateAndGet(inClient.incrementAndGet(), Math::max);
    Thread.sleep(20);
    inClient.decrementAndGet();
  }

  // The lowest document id among a bulk request's operations, used to name the batch in testConcurrentBatches.
  private static String lowestDocId(BulkRequest request) {
    return request.operations().stream().map(op -> op.index().id()).sorted().findFirst().orElseThrow();
  }

  /**
   * Converts the document handed to the client into plain Java values. The indexer may pass the document's own
   * JsonNodes as map values, which the client serializes the same way as the converted values.
   */
  private static Map<String, Object> asSent(Object document) {
    return new ObjectMapper().convertValue(document, new TypeReference<Map<String, Object>>() {});
  }
}
