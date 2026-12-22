package com.kmwllc.lucille.solr.indexer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.IndexerContext;
import com.kmwllc.lucille.core.PendingSend;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.message.IndexerMessenger;
import com.kmwllc.lucille.message.TestMessenger;
import com.kmwllc.lucille.solr.connector.SolrConnector;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4.SuppressSSL;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudHttp2SolrClient;
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient;
import org.apache.solr.client.solrj.request.AbstractUpdateRequest;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.MiniSolrCloudCluster;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.embedded.JettySolrRunner;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Contains test that verify the integration with a working MiniSolrCloudCluster using the
 * SolrTestFramework.
 */
@SuppressSSL
@ThreadLeakScope(ThreadLeakScope.Scope.SUITE)
public class SolrIndexerIT extends SolrCloudTestCase {

  private static MiniSolrCloudCluster cluster;

  private static final String COL = "test";
  // nested documents for the SolrConnector to read, so they can be indexed into COL
  private static final String NESTED_SOURCE = "nested_source";

  @BeforeClass
  public static void setupCluster() throws Exception {
    cluster =
        configureCluster(1)
            .addConfig(
                COL,
                Path.of(
                    SolrIndexerIT.class
                        .getClassLoader()
                        .getResource("SolrIndexerIntegrationTest/configsets/test/conf")
                        .toURI()))
            .configure();

    CollectionAdminRequest.createCollection(COL, COL, 1, 1)
        .process(cluster.getSolrClient());
    CollectionAdminRequest.createCollection(NESTED_SOURCE, COL, 1, 1)
        .process(cluster.getSolrClient());
  }

  @Before
  public void setup() throws SolrServerException, IOException {
    for (String collection : List.of(COL, NESTED_SOURCE)) {
      cluster.getSolrClient().deleteByQuery(collection, "*:*");
      cluster.getSolrClient().commit(collection);
    }
  }

  @Test
  public void testNestedDocumentsReadByConnectorAreIndexedOnceParentVersionIsRemoved() throws Exception {
    SolrInputDocument order = new SolrInputDocument("id", "order1", "customer_s", "Acme");
    order.setField("items", List.of(new SolrInputDocument("id", "item1", "sku_s", "A100")));
    cluster.getSolrClient().add(NESTED_SOURCE, order);
    cluster.getSolrClient().commit(NESTED_SOURCE);
    String url = cluster.getJettySolrRunners().get(0).getBaseUrl().toString();

    Config connectorConfig = ConfigFactory.parseMap(Map.of(
        "name", "connector1",
        "pipeline", "pipeline1",
        "solr.url", List.of(url),
        "solr.useCloudClient", true,
        "solr.defaultCollection", NESTED_SOURCE,
        "readChildrenAsNested", true,
        "solrParams.q", "*:*"));
    TestMessenger messenger = new TestMessenger();
    SolrConnector connector = new SolrConnector(connectorConfig);
    try {
      connector.execute(new PublisherImpl(connectorConfig, messenger, "run", "pipeline1"));
    } finally {
      connector.close();
    }
    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(List.of("order1"), docs.stream().map(Document::getId).toList());

    // Solr returns _version_ on the children too, and DeleteFields removes it only from the parent; that is enough
    assertTrue(docs.get(0).getChildren().get(0).has("_version_"));
    docs.forEach(d -> d.removeField("_version_"));

    Config indexerConfig = ConfigFactory.parseMap(Map.of(
        "solr.url", List.of(url),
        "solr.useCloudClient", true,
        "solr.defaultCollection", COL,
        "type", "solr"));
    SolrIndexer indexer = new SolrIndexer(indexerConfig, new IndexerContext(mock(IndexerMessenger.class), false, "solr", null));
    try {
      assertEquals(List.of(), indexer.sendToIndex(PendingSend.of(docs)));
    } finally {
      indexer.closeConnection();
    }

    cluster.getSolrClient().commit(COL);
    // the child was written in the parent's block
    SolrQuery parentOfItem = new SolrQuery("{!parent which=\"id:order1\"}id:item1");
    assertEquals(List.of("order1"), cluster.getSolrClient().query(COL, parentOfItem).getResults().stream()
        .map(d -> d.getFieldValue("id")).toList());
  }

  @Test
  public void testDeleteById() throws Exception {
    new UpdateRequest()
        .add(
            Arrays.asList(
                new SolrInputDocument(
                    "id", "id_1",
                    "delete_by_id", "deleteid_1"),
                new SolrInputDocument(
                    "id", "id_2",
                    "delete_by_id", "deleteid_1")))
        .setAction(AbstractUpdateRequest.ACTION.COMMIT, true, true)
        .process(cluster.getSolrClient(), COL);

    JettySolrRunner jetty = cluster.getJettySolrRunners().get(0);

    Map<String, Object> map = new HashMap<>();
    map.put("indexer.solr.url", Arrays.asList(jetty.getBaseUrl().toString()));
    map.put("indexer.solr.useCloudClient", true);
    map.put("indexer.solr.defaultCollection", "test");
    map.put("indexer.batchTimeoutMs", 5000);
    map.put("indexer.batchSize", 1);
    map.put("indexer.type", "solr");
    map.put("indexer.sendEnabled", true);
    map.put("indexer.indexOverrideField", "collection");
    map.put("indexer.deletionMarker.field", "is_delete");
    map.put("indexer.deletionMarker.value", "true");

    Config config = ConfigFactory.parseMap(map);

    SolrIndexer indexer = null;
    IndexerMessenger mockIndexerMessenger = mock(IndexerMessenger.class);

    try {
      indexer = new SolrIndexer(config.getConfig("indexer"), new IndexerContext(mockIndexerMessenger, false, "solr", null));
      assertTrue(indexer.validateConnection());

      SolrQuery qr = new SolrQuery();
      qr.set("q", "*:*");

      assertEquals(
          "The test documents should have been indexed.",
          2,
          cluster.getSolrClient().query(COL, qr).getResults().size());

      Document delete = Document.create("id_1");
      delete.setField("is_delete", "true");
      delete.setField("collection", COL);
      indexer.sendToIndex(PendingSend.of(List.of(delete)));

      cluster.getSolrClient().commit(COL);
      assertEquals(
          "One of the test documents should have been deleted",
          1,
          cluster.getSolrClient().query(COL, qr).getResults().size());

    } finally {
      if (indexer != null) {
        indexer.closeConnection();
      }
    }
  }

  @Test
  public void testDeleteByField() throws Exception {
    new UpdateRequest()
        .add(
            Arrays.asList(
                new SolrInputDocument(
                    "id", "id_1",
                    "myField", "123"),
                new SolrInputDocument(
                    "id", "id_2",
                    "myField", "321")))
        .setAction(AbstractUpdateRequest.ACTION.COMMIT, true, true)
        .process(cluster.getSolrClient(), COL);

    JettySolrRunner jetty = cluster.getJettySolrRunners().get(0);

    Map<String, Object> map = new HashMap<>();
    map.put("indexer.solr.url", Arrays.asList(jetty.getBaseUrl().toString()));
    map.put("indexer.solr.useCloudClient", true);
    map.put("indexer.solr.defaultCollection", "test");
    map.put("indexer.batchTimeoutMs", 5000);
    map.put("indexer.batchSize", 1);
    map.put("indexer.type", "solr");
    map.put("indexer.sendEnabled", true);
    map.put("indexer.indexOverrideField", "collection");
    map.put("indexer.deletionMarker.field", "is_delete");
    map.put("indexer.deletionMarker.value", "true");
    /*
    The field on the document named by deleteByQuery.fieldNameField contains the field name in solr that the document
    is indicating should be used in a delete by query request. The field on the document named by deleteByQuery.valueField
    contains the value of the field that should be used in a delete by query request. When a document has
    deletionMarker.field set to deletionMarker.value and has both of those fields, then all
    of the documents in solr containing the value for that field will be deleted.
     */
    map.put("indexer.deleteByQuery.fieldNameField", "delete.FieldName");
    map.put("indexer.deleteByQuery.valueField", "delete.FieldValue");

    Config config = ConfigFactory.parseMap(map);

    SolrIndexer indexer = null;
    IndexerMessenger mockIndexerMessenger = mock(IndexerMessenger.class);

    try {
      indexer = new SolrIndexer(config.getConfig("indexer"), new IndexerContext(mockIndexerMessenger, false, "solr", null));
      assertTrue(indexer.validateConnection());

      SolrQuery qr = new SolrQuery();
      qr.set("q", "*:*");

      assertEquals(
          "The test documents should have been indexed.",
          2,
          cluster.getSolrClient().query(COL, qr).getResults().size());

      Document delete = Document.create("id_2");
      delete.setField("is_delete", "true");
      delete.setField("delete.FieldName", "myField");
      delete.setField("delete.FieldValue", "123");
      delete.setField("collection", COL);
      indexer.sendToIndex(PendingSend.of(List.of(delete)));

      cluster.getSolrClient().commit(COL);
      assertEquals(
          "One of the test documents should have been deleted",
          1,
          cluster.getSolrClient().query(COL, qr).getResults().size());

    } finally {
      if (indexer != null) {
        indexer.closeConnection();
      }
    }
  }

  @Test
  public void testDeleteByIdsAndFields() throws Exception {
    new UpdateRequest()
        .add(
            Arrays.asList(
                new SolrInputDocument(
                    "id", "id_1",
                    "myField", "123"),
                new SolrInputDocument(
                    "id", "id_2",
                    "myField", "234"),
                new SolrInputDocument(
                    "id", "id_3",
                    "myField", "234"),
                new SolrInputDocument(
                    "id", "id_4",
                    "myField", "321")))
        .setAction(AbstractUpdateRequest.ACTION.COMMIT, true, true)
        .process(cluster.getSolrClient(), COL);

    JettySolrRunner jetty = cluster.getJettySolrRunners().get(0);

    Map<String, Object> map = new HashMap<>();
    map.put("indexer.solr.url", Arrays.asList(jetty.getBaseUrl().toString()));
    map.put("indexer.solr.useCloudClient", true);
    map.put("indexer.solr.defaultCollection", "test");
    map.put("indexer.batchTimeoutMs", 5000);
    map.put("indexer.batchSize", 2);
    map.put("indexer.type", "solr");
    map.put("indexer.sendEnabled", true);
    map.put("indexer.indexOverrideField", "collection");
    map.put("indexer.deletionMarker.field", "is_delete");
    map.put("indexer.deletionMarker.value", "true");
    /*
    The field on the document named by deleteByQuery.fieldNameField contains the field name in solr that the document
    is indicating should be used in a delete by query request. The field on the document named by deleteByQuery.valueField
    contains the value of the field that should be used in a delete by query request. When a document has
    deletionMarker.field set to deletionMarker.value and has both of those fields, then all
    of the documents in solr containing the value for that field will be deleted.
     */
    map.put("indexer.deleteByQuery.fieldNameField", "delete.FieldName");
    map.put("indexer.deleteByQuery.valueField", "delete.FieldValue");

    Config config = ConfigFactory.parseMap(map);

    SolrIndexer indexer = null;
    IndexerMessenger mockIndexerMessenger = mock(IndexerMessenger.class);

    try {
      indexer = new SolrIndexer(config.getConfig("indexer"), new IndexerContext(mockIndexerMessenger, false, "solr", null));
      assertTrue(indexer.validateConnection());

      SolrQuery qr = new SolrQuery();
      qr.set("q", "*:*");

      assertEquals(
          "The test documents should have been indexed.",
          4,
          cluster.getSolrClient().query(COL, qr).getResults().size());

      // Send one delete that deletes the id:id_1 document from the index.
      Document delete1 = Document.create("id_1");
      delete1.setField("is_delete", "true");
      delete1.setField("collection", COL);

      // Send a second delete that deletes all documents with a field "myField" containing "234" from the index.
      Document delete2 = Document.create("id_2");
      delete2.setField("is_delete", "true");
      delete2.setField("delete.FieldName", "myField");
      delete2.setField("delete.FieldValue", "234");
      delete2.setField("collection", COL);

      indexer.sendToIndex(PendingSend.of(List.of(delete1, delete2)));

      cluster.getSolrClient().commit(COL);
      QueryResponse response = cluster.getSolrClient().query(COL, qr);
      assertEquals(
          "The test documents except for one should have been deleted",
          1,
          response.getResults().size());
      assertEquals(
          "The test document that was not deleted should be id_4",
          "id_4",
          response.getResults().get(0).getFirstValue("id"));

    } finally {
      if (indexer != null) {
        indexer.closeConnection();
      }
    }
  }

  @Test
  public void testValidateConnection() throws SolrServerException, IOException {
    /*
    We've found a case whereby the indexer.validateConnection tests for the SolrIndexer against the embedded Solr Server used in
    this integration test will pass in a build, but not pass against a live Solr cluster / server. Config properties such as
    defaultCollection, zkHosts, and zkChroot will not be considered in these tests and their relevant functionality
    may error in manual testing. It is recommended that when making changes to related code to perform a manual test as well.
     */

    HttpJdkSolrClient mockHttp2Client = mock(HttpJdkSolrClient.class);
    CloudHttp2SolrClient mockCloudHttp2Client = mock(CloudHttp2SolrClient.class);

    JettySolrRunner jetty = cluster.getJettySolrRunners().get(0);

    // Create a HTTP2SolrClient config
    Map<String, Object> mapHttp = new HashMap<>();
    mapHttp.put("indexer.solr.url", List.of(jetty.getBaseUrl().toString() + "/test"));
    mapHttp.put("indexer.batchTimeoutMs", 5000);
    mapHttp.put("indexer.batchSize", 2);
    mapHttp.put("indexer.type", "solr");
    Config configHttp = ConfigFactory.parseMap(mapHttp);

    // Create a CloudHTTP2SolrClient config
    Map<String, Object> mapCloud = new HashMap<>();
    mapCloud.put("indexer.solr.url", Arrays.asList(jetty.getBaseUrl().toString()));
    mapCloud.put("indexer.solr.useCloudClient", true);
    mapCloud.put("indexer.solr.defaultCollection", "test");
    mapCloud.put("indexer.batchTimeoutMs", 5000);
    mapCloud.put("indexer.batchSize", 2);
    mapCloud.put("indexer.type", "solr");
    Config configCloud = ConfigFactory.parseMap(mapCloud);

    IndexerMessenger mockIndexerMessenger = mock(IndexerMessenger.class);

    SolrIndexer indexer1 = new SolrIndexer(configHttp.getConfig("indexer"), new IndexerContext(mockIndexerMessenger, false, "solr", null), mockHttp2Client);
    SolrIndexer indexer2 = new SolrIndexer(configCloud.getConfig("indexer"), new IndexerContext(mockIndexerMessenger, false, "solr", null), mockCloudHttp2Client);

    indexer1.validateConnection();
    indexer2.validateConnection();

    verify(mockHttp2Client).ping();
    verify(mockCloudHttp2Client).request(Mockito.any(CollectionAdminRequest.ClusterStatus.class));
  }

  @Test
  public void testDeleteByIdWithIdOverride() throws Exception {
    JettySolrRunner jetty = cluster.getJettySolrRunners().get(0);

    Map<String, Object> map = new HashMap<>();
    map.put("indexer.solr.url", Arrays.asList(jetty.getBaseUrl().toString()));
    map.put("indexer.solr.useCloudClient", true);
    map.put("indexer.solr.defaultCollection", "test");
    map.put("indexer.batchTimeoutMs", 5000);
    map.put("indexer.batchSize", 1);
    map.put("indexer.type", "solr");
    map.put("indexer.sendEnabled", true);
    map.put("indexer.idOverrideField", "other_id");
    map.put("indexer.deletionMarker.field", "is_delete");
    map.put("indexer.deletionMarker.value", "true");

    Config config = ConfigFactory.parseMap(map);

    SolrIndexer indexer = null;
    IndexerMessenger mockIndexerMessenger = mock(IndexerMessenger.class);

    try {
      indexer = new SolrIndexer(config.getConfig("indexer"), new IndexerContext(mockIndexerMessenger, false, "solr", null));
      assertTrue(indexer.validateConnection());

      // Index documents through the indexer with override IDs
      // These will be stored in Solr with id=override1, override2, doc3
      Document doc1 = Document.create("doc1");
      doc1.setField("other_id", "override1");
      doc1.setField("content", "First document");

      Document doc2 = Document.create("doc2");
      doc2.setField("other_id", "override2");
      doc2.setField("content", "Second document");

      // This document does not have an other_id field, so the id remains doc3
      Document doc3 = Document.create("doc3");
      doc3.setField("content", "Third document");

      indexer.sendToIndex(PendingSend.of(List.of(doc1, doc2, doc3)));

      cluster.getSolrClient().commit(COL);

      // Verify all 3 documents were indexed with override IDs
      SolrQuery qr = new SolrQuery();
      qr.set("q", "*:*");
      assertEquals(
          "Should have 3 documents after indexing",
          3,
          cluster.getSolrClient().query(COL, qr).getResults().size());

      // Delete document 2 using the override ID mechanism
      Document deleteDoc = Document.create("override2");
      deleteDoc.setField("is_delete", "true");
      indexer.sendToIndex(PendingSend.of(List.of(deleteDoc)));
      cluster.getSolrClient().commit(COL);

      // Verify only 2 documents remain
      assertEquals(
          "One document should have been deleted using the overridden ID",
          2,
          cluster.getSolrClient().query(COL, qr).getResults().size());

      // Verify the correct document was deleted (override2)
      SolrQuery qr2 = new SolrQuery();
      qr2.set("q", "id:override2");
      assertEquals(
          "Document with override2 should be deleted",
          0,
          cluster.getSolrClient().query(COL, qr2).getResults().size());

      // Verify the other documents still exist
      SolrQuery qr1 = new SolrQuery();
      qr1.set("q", "id:override1");
      assertEquals(
          "Document with override1 should still exist",
          1,
          cluster.getSolrClient().query(COL, qr1).getResults().size());

      SolrQuery qr3 = new SolrQuery();
      qr3.set("q", "id:doc3");
      assertEquals(
          "Document with doc3 should still exist",
          1,
          cluster.getSolrClient().query(COL, qr3).getResults().size());

    } finally {
      if (indexer != null) {
        indexer.closeConnection();
      }
    }
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    if (cluster != null) {
      cluster.shutdown();
    }
  }
}
