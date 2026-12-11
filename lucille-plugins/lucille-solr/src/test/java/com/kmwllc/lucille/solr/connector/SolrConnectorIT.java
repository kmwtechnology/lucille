package com.kmwllc.lucille.solr.connector;


import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4.SuppressSSL;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.cloud.MiniSolrCloudCluster;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Reads nested documents from a real Solr collection, whose schema has _root_ and _nest_path_.
 */
@SuppressSSL
@ThreadLeakScope(ThreadLeakScope.Scope.SUITE)
public class SolrConnectorIT extends SolrCloudTestCase {

  private static MiniSolrCloudCluster cluster;
  private static SolrClient client;

  private static final String COL = "connector_nested";

  @BeforeClass
  public static void setupCluster() throws Exception {
    cluster = configureCluster(1)
        .addConfig(COL, Path.of(SolrConnectorIT.class.getClassLoader()
            .getResource("SolrIndexerIntegrationTest/configsets/test/conf").toURI()))
        .configure();
    CollectionAdminRequest.createCollection(COL, COL, 1, 1).process(cluster.getSolrClient());
    client = cluster.getSolrClient(COL);
  }

  @AfterClass
  public static void tearDownCluster() throws Exception {
    // the connector is not closed in these tests, as closing it would close this shared client
    if (client != null) {
      client.close();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @Before
  public void clear() throws Exception {
    client.deleteByQuery("*:*");
    client.commit();
  }

  @Test
  public void testLabelledChildrenAndGrandchildrenAreRead() throws Exception {
    SolrInputDocument part = new SolrInputDocument("id", "part1", "partNo_s", "P9");
    SolrInputDocument item1 = new SolrInputDocument("id", "item1", "sku_s", "A100");
    item1.setField("parts", List.of(part));
    SolrInputDocument item2 = new SolrInputDocument("id", "item2", "sku_s", "B200");
    SolrInputDocument note = new SolrInputDocument("id", "note1", "text_s", "rush");

    SolrInputDocument order = new SolrInputDocument("id", "order1", "customer_s", "Acme");
    order.setField("items", List.of(item1, item2));
    order.setField("notes", List.of(note));

    client.add(List.of(order, new SolrInputDocument("id", "order2", "customer_s", "Beta")));
    client.commit();

    List<Document> docs = readWithChildren();

    // only the parents are published at the top level
    assertEquals(List.of("order1", "order2"), docs.stream().map(Document::getId).toList());

    Document order1 = docs.get(0);
    assertEquals("Acme", order1.getString("customer_s"));
    assertFalse(order1.has("items"));
    assertFalse(order1.has("_root_"));
    assertFalse(order1.has("_nest_path_"));

    // both labels end up in one list; the order Solr returns them in is not part of the contract
    List<Document> children = sortedById(order1.getChildren());
    assertEquals(List.of("item1", "item2", "note1"), children.stream().map(Document::getId).toList());
    assertEquals("A100", children.get(0).getString("sku_s"));
    assertEquals("rush", children.get(2).getString("text_s"));
    assertFalse(children.get(0).has("_nest_path_"));

    List<Document> grandchildren = children.get(0).getChildren();
    assertEquals(List.of("part1"), grandchildren.stream().map(Document::getId).toList());
    assertEquals("P9", grandchildren.get(0).getString("partNo_s"));

    assertFalse(docs.get(1).hasChildren());
  }

  @Test
  public void testNarrowFlWithOwnChildTransformer() throws Exception {
    addOrderWithItem();
    // Solr applies the top-level fl to children too, so it names the label and the child's fields
    List<Document> docs = read(true, List.of("id,customer_s,items,sku_s", "[child fl=id,sku_s]"));

    assertEquals(1, docs.size());
    Document order1 = docs.get(0);
    assertEquals("Acme", order1.getString("customer_s"));
    assertFalse(order1.has("_version_"));
    List<Document> children = order1.getChildren();
    assertEquals(List.of("item1"), children.stream().map(Document::getId).toList());
    assertEquals("A100", children.get(0).getString("sku_s"));
  }

  @Test
  public void testChildrenKeepStringFormWithoutTheFlag() throws Exception {
    addOrderWithItem();
    // the child's fl has no id: without the flag the child is still kept, as a string, as before readChildrenAsNested
    List<Document> docs = read(false, List.of("*", "[child fl=sku_s]"));

    Document order1 = docs.stream().filter(d -> d.getId().equals("order1")).findFirst().orElseThrow();
    assertFalse(order1.hasChildren());
    assertTrue(order1.getString("items"), order1.getString("items").contains("sku_s=A100"));
  }

  private static void addOrderWithItem() throws Exception {
    SolrInputDocument order = new SolrInputDocument("id", "order1", "customer_s", "Acme");
    order.setField("items", List.of(new SolrInputDocument("id", "item1", "sku_s", "A100")));
    client.add(order);
    client.commit();
  }

  // reads the collection with this fl, and the default parent filter when readChildrenAsNested is set
  private static List<Document> read(boolean readChildrenAsNested, List<String> fl) throws Exception {
    Config config = ConfigFactory.parseMap(Map.of(
        "name", "connector1",
        "pipeline", "pipeline1",
        "solr.url", List.of("http://localhost:8983/solr"),
        "readChildrenAsNested", readChildrenAsNested,
        "solrParams.q", "*:*",
        "solrParams.fl", fl));
    TestMessenger messenger = new TestMessenger();
    new SolrConnector(config, client).execute(new PublisherImpl(config, messenger, "run", "pipeline1"));
    return messenger.getDocsSentForProcessing();
  }

  // reads the collection with readChildrenAsNested and the default parent filter
  private static List<Document> readWithChildren() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of(
        "name", "connector1",
        "pipeline", "pipeline1",
        "solr.url", List.of("http://localhost:8983/solr"),
        "readChildrenAsNested", true,
        "solrParams.q", "*:*"));
    TestMessenger messenger = new TestMessenger();
    new SolrConnector(config, client).execute(new PublisherImpl(config, messenger, "run", "pipeline1"));
    return messenger.getDocsSentForProcessing();
  }

  private static List<Document> sortedById(List<Document> docs) {
    return docs.stream().sorted(Comparator.comparing(Document::getId)).toList();
  }
}
