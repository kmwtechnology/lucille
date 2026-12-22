package com.kmwllc.lucille.solr.connector;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;

import com.fasterxml.jackson.databind.node.BinaryNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.FloatNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.ConnectorException;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueFactory;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.EnumFieldValue;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.params.CursorMarkParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.junit.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SolrConnectorTest {

  @Test
  public void testExecute() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf");
    SolrClient mockClient = mock(SolrClient.class);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    // the connector reuses one SolrQuery and moves its cursor, so record the cursor as each query is sent
    List<String> cursorMarksSent = new ArrayList<>();
    when(mockClient.query(any(SolrQuery.class))).then(new Answer<>() {
      @Override
      public QueryResponse answer(InvocationOnMock invocationOnMock) throws Throwable {
        SolrQuery q = invocationOnMock.getArgument(0);
        cursorMarksSent.add(q.get(CursorMarkParams.CURSOR_MARK_PARAM));

        SolrDocument doc = new SolrDocument();
        doc.setField(Document.ID_FIELD, "doc");
        for (String param : q.getParameterNames()) {
          if (param.equals("cursorMark")) {
            continue;
          }
          doc.setField(param.toLowerCase(), q.getParams(param));
        }

        MockQueryResponse resp = new MockQueryResponse();
        resp.addToResults(doc);
        resp.getResults().setNumFound(3);
        return resp;
      }
    });

    Connector connector = new SolrConnector(config, mockClient);
    connector.execute(publisher);

    // the first query starts the cursor with "*", the value Solr expects
    verify(mockClient, times(2)).query(any(SolrQuery.class));
    assertEquals(List.of("*", "**"), cursorMarksSent);

    Document testDoc = Document.create("doc", "run");
    testDoc.update("q", UpdateMode.DEFAULT, "type:product");
    testDoc.update("fq", UpdateMode.DEFAULT, "devId:[5 TO 20]", "date:today");
    testDoc.update("fl", UpdateMode.DEFAULT, "date", "devId", "id", "name", "category");
    testDoc.update("sort", UpdateMode.DEFAULT, "devId desc", "id asc");
    testDoc.update("rows", UpdateMode.DEFAULT, "1");

    //verify(mockPublisher, times(2)).publish(testDoc);

    assertEquals(2, messenger.getDocsSentForProcessing().size());
    for (Document doc : messenger.getDocsSentForProcessing()) {
      assertEquals(testDoc, doc);
    }
  }

  @Test
  public void testDocumentsWithNullOrBlankIdsAreSkipped() throws Exception {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf");
    SolrClient mockClient = mock(SolrClient.class);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    when(mockClient.query(any(SolrQuery.class))).then(invocation -> {
      MockQueryResponse resp = new MockQueryResponse();
      for (String id : new String[] {"ok1", null, "   ", "ok2"}) {
        SolrDocument doc = new SolrDocument();
        if (id != null) {
          doc.setField(Document.ID_FIELD, id);
        }
        doc.setField("name", "name-" + id);
        resp.addToResults(doc);
      }
      return resp;
    });

    Connector connector = new SolrConnector(config, mockClient);
    // does not throw: the documents without a usable id are skipped, not treated as a failure of the connector
    connector.execute(publisher);

    // the mock serves the same page twice, so each usable document arrives twice
    List<String> ids = messenger.getDocsSentForProcessing().stream().map(Document::getId).toList();
    assertEquals(List.of("ok1", "ok2", "ok1", "ok2"), ids);
  }

  @Test
  public void testExecuteWithNonStringAndMixedCaseFields() throws Exception {
    Date created = new Date(1_700_000_000_000L);
    SolrDocument solrDoc = new SolrDocument();
    // a numeric unique key
    solrDoc.setField(Document.ID_FIELD, 42L);
    solrDoc.setField("_version_", 1234567890123L);
    solrDoc.setField("devId", 7);
    solrDoc.setField("price", 9.5);
    solrDoc.setField("rating", 4.5f);
    solrDoc.setField("thumbnail", new byte[] {1, 2, 3});
    solrDoc.setField("inStock", true);
    solrDoc.setField("created", created);
    solrDoc.setField("Tags", List.of("a", "b"));
    // a type a Document cannot hold, such as an enum field's value, keeps its string form
    solrDoc.setField("status", new EnumFieldValue(1, "active"));

    Document doc = publishOne(ConfigFactory.empty(), solrDoc);

    assertEquals("42", doc.getId());
    // compare the stored JSON nodes, not the typed getters: getInt, getLong, getDouble and getBoolean also parse a
    // string, so they would pass if the values were copied as strings
    assertEquals(LongNode.valueOf(1234567890123L), doc.getJson("_version_"));
    // field names keep their case by default
    assertEquals(IntNode.valueOf(7), doc.getJson("devId"));
    assertEquals(DoubleNode.valueOf(9.5), doc.getJson("price"));
    assertEquals(FloatNode.valueOf(4.5f), doc.getJson("rating"));
    assertEquals(BinaryNode.valueOf(new byte[] {1, 2, 3}), doc.getJson("thumbnail"));
    assertEquals(BooleanNode.TRUE, doc.getJson("inStock"));
    // a Document stores a Date as an ISO-8601 instant string
    assertEquals(TextNode.valueOf(created.toInstant().toString()), doc.getJson("created"));
    assertEquals(created.toInstant(), doc.getInstant("created"));
    assertEquals(List.of("a", "b"), doc.getStringList("Tags"));
    assertEquals(TextNode.valueOf("active"), doc.getJson("status"));
    assertFalse(doc.has("devid"));
    assertFalse(doc.has("instock"));
    assertFalse(doc.has("tags"));
  }

  @Test
  public void testLowercaseFields() throws Exception {
    SolrDocument solrDoc = new SolrDocument();
    solrDoc.setField(Document.ID_FIELD, "doc1");
    solrDoc.setField("devId", 7);
    solrDoc.setField("Tags", List.of("a", "b"));
    solrDoc.setField("name", "n1");

    Document doc = publishOne(lowercase(true), solrDoc);

    // the field is read by its own name; only the Document's field name is lower-cased, and the value keeps its type
    assertEquals(IntNode.valueOf(7), doc.getJson("devid"));
    assertEquals(List.of("a", "b"), doc.getStringList("tags"));
    assertEquals("n1", doc.getString("name"));
    assertFalse(doc.has("devId"));
    assertFalse(doc.has("Tags"));
  }

  @Test
  public void testLowercaseFieldsFalseIsTheDefault() throws Exception {
    SolrDocument solrDoc = new SolrDocument();
    solrDoc.setField(Document.ID_FIELD, "doc1");
    solrDoc.setField("devId", 7);

    Document doc = publishOne(lowercase(false), solrDoc);

    assertEquals(IntNode.valueOf(7), doc.getJson("devId"));
    assertFalse(doc.has("devid"));
  }

  @Test
  public void testFieldsDifferingOnlyInCase() throws Exception {
    SolrDocument solrDoc = new SolrDocument();
    solrDoc.setField(Document.ID_FIELD, "doc1");
    solrDoc.setField("Author", "upper");
    solrDoc.setField("author", "lower");

    // kept apart by default
    Document doc = publishOne(ConfigFactory.empty(), solrDoc);
    assertEquals("upper", doc.getString("Author"));
    assertEquals("lower", doc.getString("author"));

    // lower-cased, they share a name and the later field overwrites the earlier
    doc = publishOne(lowercase(true), solrDoc);
    assertFalse(doc.has("Author"));
    assertEquals(List.of("lower"), doc.getStringList("author"));
  }

  @Test
  public void testLowercaseFieldsIgnoresTheDefaultLocale() throws Exception {
    Locale original = Locale.getDefault();
    // in Turkish, "I".toLowerCase() is a dotless "ı", so "ID" would become "ıd" and get past the reserved check
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try {
      SolrDocument solrDoc = new SolrDocument();
      solrDoc.setField(Document.ID_FIELD, "doc1");
      solrDoc.setField("ID", "other");
      solrDoc.setField("TITLE", "t1");

      Document doc = publishOne(lowercase(true), solrDoc);

      assertEquals("doc1", doc.getId());
      assertFalse(doc.has("\u0131d"));
      assertEquals("t1", doc.getString("title"));
    } finally {
      Locale.setDefault(original);
    }
  }

  @Test
  public void testMixedCaseIdFieldIsNotCopied() throws Exception {
    SolrDocument solrDoc = new SolrDocument();
    solrDoc.setField("docKey", "k1");
    solrDoc.setField("name", "n1");

    for (boolean lowercaseFields : new boolean[] {false, true}) {
      Document doc = publishOne(lowercase(lowercaseFields).withValue("idField", ConfigValueFactory.fromAnyRef("docKey")),
          solrDoc);

      assertEquals("k1", doc.getId());
      assertFalse(doc.has("docKey"));
      assertFalse(doc.has("dockey"));
      assertEquals("n1", doc.getString("name"));
    }
  }

  @Test
  public void testReservedFieldNamesAreNotCopied() throws Exception {
    SolrDocument solrDoc = reservedFieldsDoc();

    for (boolean lowercaseFields : new boolean[] {false, true}) {
      Document doc = publishOne(lowercase(lowercaseFields), solrDoc);

      // the exact reserved names are never copied, whatever the setting
      assertEquals("doc1", doc.getId());
      assertEquals("run", doc.getRunId());
      assertFalse(doc.isDropped());
      assertFalse(doc.hasChildren());
      assertEquals("n1", doc.getString("name"));
    }
  }

  @Test
  public void testMixedCaseReservedFieldNamesAreCopiedWhenCaseIsKept() throws Exception {
    Document doc = publishOne(ConfigFactory.empty(), reservedFieldsDoc());

    // the reserved names are lower case, so these are ordinary fields when their case is kept
    assertEquals("other", doc.getString("ID"));
    assertEquals("otherRun", doc.getString("RUN_ID"));
    assertEquals("yes", doc.getString("___DROPPED"));
    assertEquals("doc1", doc.getId());
    assertEquals("run", doc.getRunId());
    assertFalse(doc.isDropped());
  }

  @Test
  public void testMixedCaseReservedFieldNamesAreSkippedWhenLowercased() throws Exception {
    Document doc = publishOne(lowercase(true), reservedFieldsDoc());

    // lower-cased, these become reserved names, so they are skipped rather than failing the document
    assertEquals("doc1", doc.getId());
    assertEquals("run", doc.getRunId());
    assertFalse(doc.isDropped());
    assertFalse(doc.has("ID"));
    assertFalse(doc.has("RUN_ID"));
    assertFalse(doc.has("___DROPPED"));
    assertEquals("n1", doc.getString("name"));
  }

  @Test
  public void testLowercaseFieldsMustBeBoolean() {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf")
        .withValue("lowercaseFields", ConfigValueFactory.fromAnyRef(List.of("yes")));
    Exception e = assertThrows(IllegalArgumentException.class, () -> new SolrConnector(config, mock(SolrClient.class)));
    // rejected for its type, not as an unknown property
    assertTrue(e.getMessage(), e.getMessage().contains("lowercaseFields must be a boolean"));
  }

  @Test
  public void testIncludeChildrenAddsParentFilterAndChildTransformer() throws Exception {
    SolrParams sent = paramsSent(nested().withValue("solrParams.fl", ConfigValueFactory.fromAnyRef("*,score")));
    // the user's filters are kept, with the parents-only filter after them
    assertEquals(List.of("devId:[5 TO 20]", "date:today", "-_nest_path_:*"), List.of(sent.getParams("fq")));
    assertEquals(List.of("*,score", "[child limit=-1]"), List.of(sent.getParams("fl")));
  }

  @Test
  public void testIncludeChildrenRejectsFlWithoutStar() {
    // execute.conf's fl lists fields; Solr would drop the child labels from it and return no children
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf")
        .withValue("readChildrenAsNested", ConfigValueFactory.fromAnyRef(true));
    Exception e = assertThrows(IllegalArgumentException.class, () -> new SolrConnector(config, mock(SolrClient.class)));
    assertTrue(e.getMessage(), e.getMessage().contains("must contain \"*\""));
  }

  @Test
  public void testIncludeChildrenRejectsChildFlWithoutId() {
    for (String child : List.of("[child fl=sku,qty]", "[child fl='sku qty' limit=3]", "[child limit=3 fl=\"sku\"]")) {
      Config config = nested()
          .withValue("solrParams.fl", ConfigValueFactory.fromAnyRef(List.of("*", child)))
          .withFallback(ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf"));
      Exception e = assertThrows(child, IllegalArgumentException.class, () -> new SolrConnector(config, mock(SolrClient.class)));
      assertTrue(e.getMessage(), e.getMessage().contains("must contain \"id\" or \"*\""));
    }
  }

  @Test
  public void testIncludeChildrenAcceptsChildFlWithIdOrStar() throws Exception {
    for (String child : List.of("[child fl=id,sku]", "[child fl='sku id']", "[child fl=*]", "[child limit=3]")) {
      // with its own [child], fl need not contain * (the labels must then be named in it)
      List<String> fl = List.of("id,name,items", child);
      SolrParams sent = paramsSent(nested().withValue("solrParams.fl", ConfigValueFactory.fromAnyRef(fl)));
      assertEquals(fl, List.of(sent.getParams("fl")));
    }
  }

  @Test
  public void testChildFlMustContainTheConfiguredIdField() {
    Config config = nested()
        .withValue("idField", ConfigValueFactory.fromAnyRef("key"))
        .withValue("solrParams.fl", ConfigValueFactory.fromAnyRef(List.of("*", "[child fl=id,sku]")))
        .withFallback(ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf"));
    Exception e = assertThrows(IllegalArgumentException.class, () -> new SolrConnector(config, mock(SolrClient.class)));
    assertTrue(e.getMessage(), e.getMessage().contains("\"key\""));
  }

  @Test
  public void testIncludeChildrenWithoutFlRequestsAllFields() throws Exception {
    Config config = ConfigFactory.empty()
        .withValue("readChildrenAsNested", ConfigValueFactory.fromAnyRef(true))
        .withValue("parentFilter", ConfigValueFactory.fromAnyRef("doc_type:order"))
        .withValue("childLimit", ConfigValueFactory.fromAnyRef(5))
        .withFallback(ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf").withoutPath("solrParams.fl"));
    SolrParams sent = paramsSentWith(config);
    assertEquals(List.of("devId:[5 TO 20]", "date:today", "doc_type:order"), List.of(sent.getParams("fq")));
    assertEquals(List.of("*", "[child limit=5]"), List.of(sent.getParams("fl")));
  }

  @Test
  public void testIncludeChildrenKeepsUsersChildTransformer() throws Exception {
    Config config = nested()
        .withValue("solrParams.fl", ConfigValueFactory.fromAnyRef(List.of("*", "[child childFilter=sku:A* limit=3]")))
        .withFallback(ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf"));
    SolrParams sent = paramsSent(config);
    assertEquals(List.of("*", "[child childFilter=sku:A* limit=3]"), List.of(sent.getParams("fl")));
  }

  @Test
  public void testWithoutIncludeChildrenQueryIsUnchanged() throws Exception {
    SolrParams sent = paramsSent(ConfigFactory.empty());
    assertEquals(List.of("devId:[5 TO 20]", "date:today"), List.of(sent.getParams("fq")));
    assertEquals(List.of("date", "devId", "id", "name", "category"), List.of(sent.getParams("fl")));
  }

  @Test
  public void testLabelledAndAnonymousChildrenAreReadRecursively() throws Exception {
    SolrDocument grandchild = new SolrDocument();
    grandchild.setField(Document.ID_FIELD, "part1");
    grandchild.setField("partNo", "P9");
    grandchild.setField("_nest_path_", "/items#0/parts#0");

    SolrDocument item1 = new SolrDocument();
    item1.setField(Document.ID_FIELD, "item1");
    item1.setField("sku", "A100");
    item1.setField("qty", 2);
    item1.setField("_root_", "order1");
    item1.addChildDocument(grandchild);

    SolrDocument item2 = new SolrDocument();
    item2.setField(Document.ID_FIELD, "item2");
    item2.setField("sku", "B200");

    SolrDocument note = new SolrDocument();
    note.setField(Document.ID_FIELD, "note1");
    note.setField("text", "rush");

    SolrDocument order = new SolrDocument();
    order.setField(Document.ID_FIELD, "order1");
    order.setField("customer", "Acme");
    order.setField("_root_", "order1");
    // labelled children, as [child] returns them on a nested schema
    order.setField("items", List.of(item1, item2));
    // an anonymous child, as [child] returns it without _nest_path_
    order.addChildDocument(note);

    Document doc = publishOne(nested(), order);

    assertEquals("Acme", doc.getString("customer"));
    // the children are not left behind as field values, and Solr's nesting fields are not copied
    assertFalse(doc.has("items"));
    assertFalse(doc.has("_root_"));

    List<Document> children = doc.getChildren();
    assertEquals(List.of("item1", "item2", "note1"), children.stream().map(Document::getId).toList());
    assertEquals("A100", children.get(0).getString("sku"));
    assertEquals(Integer.valueOf(2), children.get(0).getInt("qty"));
    assertFalse(children.get(0).has("_root_"));
    assertEquals("rush", children.get(2).getString("text"));

    List<Document> grandchildren = children.get(0).getChildren();
    assertEquals(1, grandchildren.size());
    assertEquals("part1", grandchildren.get(0).getId());
    assertEquals("P9", grandchildren.get(0).getString("partNo"));
    assertFalse(grandchildren.get(0).has("_nest_path_"));
  }

  @Test
  public void testChildFieldsFollowParentRules() throws Exception {
    SolrDocument child = new SolrDocument();
    child.setField(Document.ID_FIELD, "c1");
    child.setField("SKU", "A100");
    child.setField(Document.RUNID_FIELD, "oldRun");

    SolrDocument parent = new SolrDocument();
    parent.setField(Document.ID_FIELD, "p1");
    parent.setField("items", child);

    Config config = nested()
        .withValue("docIdPrefix", ConfigValueFactory.fromAnyRef("solr_"))
        .withFallback(lowercase(true));
    Document doc = publishOne(config, parent);

    assertEquals("solr_p1", doc.getId());
    Document c = doc.getChildren().get(0);
    assertEquals("solr_c1", c.getId());
    assertEquals("A100", c.getString("sku"));
    assertFalse(c.has("SKU"));
    // the reserved run_id is not copied from Solr
    assertFalse(c.has(Document.RUNID_FIELD));
  }

  @Test
  public void testChildWithBlankIdIsSkippedWithItsChildren() throws Exception {
    SolrDocument grandchild = new SolrDocument();
    grandchild.setField(Document.ID_FIELD, "g1");

    SolrDocument badChild = new SolrDocument();
    badChild.setField(Document.ID_FIELD, "  ");
    badChild.addChildDocument(grandchild);

    SolrDocument noIdChild = new SolrDocument();
    noIdChild.setField("sku", "X");

    SolrDocument goodChild = new SolrDocument();
    goodChild.setField(Document.ID_FIELD, "c2");

    SolrDocument parent = new SolrDocument();
    parent.setField(Document.ID_FIELD, "p1");
    parent.setField("items", List.of(badChild, noIdChild, goodChild));

    Document doc = publishOne(nested(), parent);

    assertEquals(List.of("c2"), doc.getChildren().stream().map(Document::getId).toList());
  }

  @Test
  public void testChildrenNotReadWithoutIncludeChildren() throws Exception {
    // a [child] the user put in solrParams, such as [child fl=sku]: its children keep their string form, as before
    // readChildrenAsNested, even when they have no id
    SolrDocument child = new SolrDocument();
    child.setField("sku", "A100");

    SolrDocument anonymous = new SolrDocument();
    anonymous.setField(Document.ID_FIELD, "c2");

    SolrDocument parent = new SolrDocument();
    parent.setField(Document.ID_FIELD, "p1");
    parent.setField("_root_", "p1");
    parent.setField("items", List.of(child));
    parent.addChildDocument(anonymous);

    Document doc = publishOne(ConfigFactory.empty(), parent);

    assertEquals(List.of(child.toString()), doc.getStringList("items"));
    // without the flag, Solr's nesting fields are copied as any other field
    assertEquals("p1", doc.getString("_root_"));
    assertFalse(doc.hasChildren());
  }

  @Test
  public void testDocumentWithoutChildrenHasNone() throws Exception {
    SolrDocument solrDoc = new SolrDocument();
    solrDoc.setField(Document.ID_FIELD, "p1");
    solrDoc.setField("name", "n1");

    Document doc = publishOne(nested(), solrDoc);
    assertFalse(doc.hasChildren());
    assertEquals("n1", doc.getString("name"));
  }

  @Test
  public void testInvalidChildLimitIsRejected() {
    for (Object limit : List.of(0, -5, 2.5)) {
      Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf")
          .withValue("childLimit", ConfigValueFactory.fromAnyRef(limit));
      Exception e = assertThrows(IllegalArgumentException.class, () -> new SolrConnector(config, mock(SolrClient.class)));
      assertTrue(e.getMessage(), e.getMessage().contains("childLimit must be -1"));
    }
  }

  // runs the connector with these settings over execute.conf and returns the parameters of its first query
  private static SolrParams paramsSent(Config overrides) throws Exception {
    return paramsSentWith(overrides.withFallback(ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf")));
  }

  // runs the connector with exactly this config and returns the parameters of its first query
  private static SolrParams paramsSentWith(Config config) throws Exception {
    SolrClient mockClient = mock(SolrClient.class);
    List<SolrParams> sent = new ArrayList<>();
    when(mockClient.query(any(SolrQuery.class))).then(invocation -> {
      // copied, as the connector reuses one SolrQuery and moves its cursor
      sent.add(new ModifiableSolrParams((SolrParams) invocation.getArgument(0)));
      return new MockQueryResponse();
    });
    new SolrConnector(config, mockClient).execute(new PublisherImpl(config, new TestMessenger(), "run", "pipeline1"));
    return sent.get(0);
  }

  // a Solr document carrying each of Lucille's reserved field names, exactly and in upper case
  private static SolrDocument reservedFieldsDoc() {
    SolrDocument solrDoc = new SolrDocument();
    solrDoc.setField(Document.ID_FIELD, "doc1");
    solrDoc.setField("ID", "other");
    solrDoc.setField(Document.RUNID_FIELD, "oldRun");
    solrDoc.setField("RUN_ID", "otherRun");
    solrDoc.setField(Document.DROP_FIELD, "yes");
    solrDoc.setField(Document.DROP_FIELD.toUpperCase(Locale.ROOT), "yes");
    solrDoc.setField(Document.CHILDREN_FIELD, "child");
    solrDoc.setField(Document.SKIP_FIELD, "yes");
    solrDoc.setField("name", "n1");
    return solrDoc;
  }

  // readChildrenAsNested, with fl = * so the connector accepts it
  private static Config nested() {
    return ConfigFactory.empty()
        .withValue("readChildrenAsNested", ConfigValueFactory.fromAnyRef(true))
        .withValue("solrParams.fl", ConfigValueFactory.fromAnyRef(List.of("*")));
  }

  private static Config lowercase(boolean lowercaseFields) {
    return ConfigFactory.empty().withValue("lowercaseFields", ConfigValueFactory.fromAnyRef(lowercaseFields));
  }

  // runs the connector, with these settings over execute.conf, against a Solr that returns just this document
  private static Document publishOne(Config overrides, SolrDocument solrDoc) throws Exception {
    Config config = overrides.withFallback(ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf"));
    SolrClient mockClient = mock(SolrClient.class);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run", "pipeline1");

    when(mockClient.query(any(SolrQuery.class))).then(invocation -> {
      MockQueryResponse resp = new MockQueryResponse();
      resp.addToResults(solrDoc);
      return resp;
    });

    new SolrConnector(config, mockClient).execute(publisher);

    // the mock's cursor moves once, so its page is served, and the document published, twice
    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(2, docs.size());
    assertEquals(docs.get(0), docs.get(1));
    return docs.get(0);
  }

  @Test(expected = ConnectorException.class)
  public void testFailingExecute() throws SolrServerException, IOException, ConnectorException {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/execute.conf");
    SolrClient mockClient = mock(SolrClient.class);
    Publisher mockPublisher = mock(Publisher.class);
    when(mockClient.request(any(GenericSolrRequest.class))).thenThrow();
    Connector connector = new SolrConnector(config, mockClient);

    connector.execute(mockPublisher);
  }

  @Test
  public void testActions() throws ConnectorException, SolrServerException, IOException {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/config.conf");
    SolrClient mockClient = mock(SolrClient.class);
    when(mockClient.request(any(GenericSolrRequest.class))).thenReturn(new NamedList<>());
    Connector connector = new SolrConnector(config, mockClient);

    connector.preExecute("run");
    connector.postExecute("run");

    // We expect the request method to be called 5 times, since we supplied 2 pre actions and 3 post actions.
    verify(mockClient, times(5)).request(any(GenericSolrRequest.class));
  }

  @Test(expected = ConnectorException.class)
  public void testFailingActions() throws SolrServerException, IOException, ConnectorException {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/config.conf");
    SolrClient mockClient = mock(SolrClient.class);
    when(mockClient.request(any(GenericSolrRequest.class))).thenThrow();
    Connector connector = new SolrConnector(config, mockClient);

    connector.preExecute("run");
    connector.postExecute("run");
  }

  @Test
  public void testRunIdReplacement() throws SolrServerException, IOException, ConnectorException {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/runId.conf");
    SolrClient mockClient = mock(SolrClient.class);
    when(mockClient.request(any(GenericSolrRequest.class))).thenReturn(new NamedList<>());
    SolrConnector connector = new SolrConnector(config, mockClient);

    connector.preExecute("run1");
    assertEquals("<delete><query>runId:run1</query></delete>", connector.getLastExecutedPreActions().get(0));
    connector.preExecute("run2");
    assertEquals("<delete><query>runId:run2</query></delete>", connector.getLastExecutedPreActions().get(0));

    connector.postExecute("run1");
    assertEquals("<query>runId:run1</query>", connector.getLastExecutedPostActions().get(0));
    connector.postExecute("run2");
    assertEquals("<query>runId:run2</query>", connector.getLastExecutedPostActions().get(0));
  }

  @Test
  public void testRunIdReplacementJson() throws SolrServerException, IOException, ConnectorException {
    Config config = ConfigFactory.parseResourcesAnySyntax("SolrConnectorTest/runIdJson.conf");
    SolrClient mockClient = mock(SolrClient.class);
    when(mockClient.request(any(GenericSolrRequest.class))).thenReturn(new NamedList<>());
    SolrConnector connector = new SolrConnector(config, mockClient);

    connector.preExecute("run1");
    assertEquals("{\"delete\":{\"query\":\"runId:run1\"}}", connector.getLastExecutedPreActions().get(0));
    connector.preExecute("run2");
    assertEquals("{\"delete\":{\"query\":\"runId:run2\"}}", connector.getLastExecutedPreActions().get(0));

    connector.postExecute("run1");
    assertEquals("{\"delete\":{\"query\":\"runId:run1\"}}", connector.getLastExecutedPostActions().get(0));
    connector.postExecute("run2");
    assertEquals("{\"delete\":{\"query\":\"runId:run2\"}}", connector.getLastExecutedPostActions().get(0));
  }
}
