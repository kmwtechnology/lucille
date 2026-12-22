package com.kmwllc.lucille.core.filehandler;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.PublisherException;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.Test;

public class XmlFileHandlerTest {

  @Test
  public void testUnsupportedProcessFileOperation() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "utf-8",
        "xmlField", "xml"
    )));

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staff.xml";
    File file = new File(filePath);

    assertThrows(FileHandlerException.class, () -> xmlHandler.processFile(new FileInputStream(file), filePath));
  }

  private static List<Document> publishXml(Map<String, Object> xmlConfig, String xml) throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", xmlConfig));
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    FileHandler xmlHandler = FileHandler.create("xml", config);
    xmlHandler.processFileAndPublish(publisher, new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)), "inline.xml");
    return messenger.getDocsSentForProcessing();
  }

  @Test
  public void testBlankIdIsTreatedAsEmpty() throws Exception {
    String xml = "<Company><staff><id>1</id></staff><staff><id>   </id></staff><staff><id>3</id></staff></Company>";
    Map<String, Object> base = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml");

    // with skipEmptyId, an element whose id is only whitespace is skipped, as one with an empty id is
    Map<String, Object> skipping = new java.util.HashMap<>(base);
    skipping.put("skipEmptyId", true);
    List<Document> skipped = publishXml(skipping, xml);
    assertEquals(List.of("1", "3"), skipped.stream().map(Document::getId).toList());

    // without it, such an element gets a generated UUID instead of the whitespace as its id
    List<Document> generated = publishXml(base, xml);
    assertEquals(3, generated.size());
    assertEquals("1", generated.get(0).getId());
    assertEquals(UUID.randomUUID().toString().length(), generated.get(1).getId().length());
    assertEquals("3", generated.get(2).getId());
  }

  @Test
  public void testStaff() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "utf-8",
        "xmlField", "xml"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staff.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(2, docs.size());

    assertTrue(docs.get(0).has("xml"));
    assertEquals("<staff>\n" +
        "        <id>1001</id>\n" +
        "        <name>daniel</name>\n" +
        "        <role>software engineer</role>\n" +
        "        <salary currency=\"USD\">3000</salary>\n" +
        "        <bio>I am from San Diego</bio>\n" +
        "    </staff>", docs.get(0).getString("xml"));
  }

  @Test
  public void testStaffWithInfoIDExtraction() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/info/id",
        "encoding", "utf-8",
        "xmlField", "xml"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staffWithInfo.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals("1001", docs.get(0).getId());
    assertEquals("1002", docs.get(1).getId());
  }

  @Test
  public void testKoreanEncoding() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "ISO-2022-KR",
        "xmlField", "xml"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/korean.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(1, docs.size());

    assertTrue(docs.get(0).has("xml"));
    assertEquals("<staff>\n" +
        "        <id>1001</id>\n" +
        "        <name>대니엘</name>\n" +
        "        <role>컴퓨터 과학자</role>\n" +
        "        <salary currency=\"USD\">3000</salary>\n" +
        "        <bio>샌디에고</bio>\n" +
        "    </staff>", docs.get(0).getString("xml"));
  }

  @Test
  public void testJapaneseEncoding() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "ISO-2022-JP",
        "xmlField", "xml"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/japanese.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(1, docs.size());

    assertTrue(docs.get(0).has("xml"));
    assertEquals("<staff>\n" +
        "        <id>1001</id>\n" +
        "        <name>ニエル</name>\n" +
        "        <role>コンピュ</role>\n" +
        "        <bio>サンディエゴ</bio>\n" +
        "    </staff>", docs.get(0).getString("xml"));
  }

  @Test
  public void testChineseEncoding() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "utf-16",
        "xmlField", "xml_field"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/chinese.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(1, docs.size());

    assertTrue(docs.get(0).has("xml_field"));
    assertEquals("<staff>\n" +
        "        <id>1001</id>\n" +
        "        <name>丹尼尔</name>\n" +
        "        <role>电脑科学家</role>\n" +
        "        <salary currency=\"USD\">3000</salary>\n" +
        "        <bio>圣地亚哥</bio>\n" +
        "    </staff>", docs.get(0).getString("xml_field"));
  }

  @Test
  public void testEncodingError() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "wrongEncoding",
        "xmlField", "xml_field"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/chinese.xml";
    File file = new File(filePath);
    assertThrows(FileHandlerException.class, () -> xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath));
  }

  @Test
  public void testIdPathAttribute() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xpathIdPath", "@id",
        "encoding", "utf-8",
        "xmlField", "xml_field"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staffIDAttribute.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(3, docs.size());

    assertEquals("1001", docs.get(0).getId());
    assertEquals("1002", docs.get(1).getId());

    // Making sure the third document has a UUID for its ID.
    // (this method would throw an exception if it wasn't a UUID.)
    UUID.fromString(docs.get(2).getId());
  }

  @Test
  public void testIdQualifier() throws Exception {
    // Only the XML element with an id of 1001 should be included.
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xpathIdPath", "id[. = '1001']",
        "encoding", "utf-8",
        "xmlField", "xml_field",
        "skipEmptyId", true
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staff.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(1, docs.size());
    assertEquals("1001", docs.get(0).getId());
  }

  @Test
  public void testIdAttributeQualifier() throws Exception {
    // Only the XML element with an id attribute of 1001 should be included.
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xpathIdPath", "@id[. = '1001']",
        "encoding", "utf-8",
        "xmlField", "xml_field",
        "skipEmptyId", true
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staffIDAttribute.xml";
    File file = new File(filePath);
    xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath);

    List<Document> docs = messenger.getDocsSentForProcessing();

    assertEquals(1, docs.size());
    assertEquals("1001", docs.get(0).getId());
  }

  @Test
  public void testInvalidConfig() {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        // cannot specify both
        "xmlIdPath", "/Company/staff/id",
        "xpathIdPath", "@id[. = '1001']",
        "encoding", "utf-8",
        "xmlField", "xml_field",
        "skipEmptyId", true
    )));

    assertThrows(IllegalArgumentException.class, () -> FileHandler.create("xml", config));
  }

  /**
   * Test that a publish failure during XML processing propagates as a FileHandlerException
   * rather than being swallowed. Uses the same staff.xml fixture as testStaff().
   */
  @Test
  public void testPublishFailureAborts() throws Exception {
    Config config = ConfigFactory.parseMap(Map.of("xml", Map.of(
        "xmlRootPath", "/Company/staff",
        "xmlIdPath", "/Company/staff/id",
        "encoding", "utf-8",
        "xmlField", "xml"
    )));

    TestMessenger messenger = new TestMessenger();
    Publisher publisher = spy(new PublisherImpl(config, messenger, "run1", "pipeline1"));
    doCallRealMethod()
        .doThrow(new PublisherException("Simulated Kafka failure"))
        .when(publisher).publish(any(Document.class));

    FileHandler xmlHandler = FileHandler.create("xml", config);
    String filePath = "src/test/resources/FileHandlerTest/XmlFileHandlerTest/staff.xml";
    File file = new File(filePath);

    assertThrows(FileHandlerException.class, () ->
        xmlHandler.processFileAndPublish(publisher, new FileInputStream(file), filePath));

    // first document was published successfully before the failure on the second
    assertEquals(1, messenger.getDocsSentForProcessing().size());
  }

  // three records, the second of which is ~1MB
  private static InputStream xmlWithLargeRecord() {
    String xml = "<Records>"
        + "<record><id>1</id></record>"
        + "<record><id>2</id><data>" + "a".repeat(1024 * 1024) + "</data></record>"
        + "<record><id>3</id></record>"
        + "</Records>";
    return new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
  }

  private static Config recordConfig(String rootPath, Integer maxRecordBytes) {
    Map<String, Object> handlerConfig = new HashMap<>(Map.of(
        "xmlRootPath", rootPath,
        "xmlIdPath", rootPath + "/id"
    ));
    if (maxRecordBytes != null) {
      handlerConfig.put("maxRecordBytes", maxRecordBytes);
    }
    return ConfigFactory.parseMap(Map.of("xml", handlerConfig));
  }

  @Test
  public void testNoMaxRecordBytes() throws Exception {
    Config config = recordConfig("/Records/record", null);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler.create("xml", config).processFileAndPublish(publisher, xmlWithLargeRecord(), "test.xml");

    assertEquals(3, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testMaxRecordBytes() throws Exception {
    Config config = recordConfig("/Records/record", 64 * 1024);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    FileHandler xmlHandler = FileHandler.create("xml", config);

    FileHandlerException e = assertThrows(FileHandlerException.class,
        () -> xmlHandler.processFileAndPublish(publisher, xmlWithLargeRecord(), "test.xml"));
    assertTrue(e.getMessage().contains("maxRecordBytes"));
    assertTrue(e.getMessage().contains("test.xml"));

    // the record before the oversized one was still published
    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(1, docs.size());
    assertEquals("1", docs.get(0).getId());
  }

  @Test
  public void testMaxRecordBytesIgnoresContentBetweenRecords() throws Exception {
    // the record is under the limit. The sibling element after it is over the limit on its own, and is not part of a record
    String xml = "<Company><staff><id>1</id><data>" + "a".repeat(900) + "</data></staff>"
        + "<notes>" + "b".repeat(3000) + "</notes>"
        + "<staff><id>2</id></staff></Company>";
    Config config = recordConfig("/Company/staff", 1000);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler.create("xml", config).processFileAndPublish(publisher,
        new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)), "test.xml");

    assertEquals(2, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testMaxRecordBytesIgnoresContentBeforeAndAfterRecords() throws Exception {
    String xml = "<Company><notes>" + "c".repeat(3000) + "</notes>"
        + "<staff><id>1</id></staff>"
        + "<trailer>" + "d".repeat(3000) + "</trailer></Company>";
    Config config = recordConfig("/Company/staff", 1000);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler.create("xml", config).processFileAndPublish(publisher,
        new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)), "test.xml");

    assertEquals(1, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testMaxRecordBytesStillAppliesToRecordAfterSiblingContent() throws Exception {
    // the record is many times the reader's buffer, so the bytes read after its start are over the limit
    String xml = "<Company><notes>" + "c".repeat(3000) + "</notes>"
        + "<staff><id>1</id><data>" + "a".repeat(40000) + "</data></staff></Company>";
    Config config = recordConfig("/Company/staff", 10000);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    FileHandler xmlHandler = FileHandler.create("xml", config);

    FileHandlerException e = assertThrows(FileHandlerException.class, () -> xmlHandler.processFileAndPublish(publisher,
        new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)), "test.xml"));
    assertTrue(e.getMessage().contains("maxRecordBytes"));
    assertEquals(0, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testMaxRecordBytesIgnoresFileWithNoMatchingRecords() throws Exception {
    // there are no records, so nothing is over maxRecordBytes. The content outside records is not counted.
    Config config = recordConfig("/Records/missing", 64 * 1024);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");

    FileHandler.create("xml", config).processFileAndPublish(publisher, xmlWithLargeRecord(), "test.xml");

    assertEquals(0, messenger.getDocsSentForProcessing().size());
  }

  @Test
  public void testInvalidMaxRecordBytes() {
    Config config = recordConfig("/Records/record", 0);
    assertThrows(IllegalArgumentException.class, () -> FileHandler.create("xml", config));
  }

  @Test
  public void testDoctype() throws Exception {
    String xml = "<!DOCTYPE Company [<!ENTITY n \"1\"><!ENTITY unused \"x\">]>"
        + "<Company><staff><id>&n;</id></staff><staff><id>2</id></staff></Company>";
    Map<String, Object> base = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml");
    assertThrows(FileHandlerException.class, () -> publishXml(base, xml));

    Map<String, Object> allowed = new HashMap<>(base);
    allowed.put("allowDoctype", true);
    List<Document> docs = publishXml(allowed, xml);
    assertEquals(List.of("1", "2"), docs.stream().map(Document::getId).toList());
    // a record carries the declarations of the entities it uses, so it still parses on its own; others are unchanged
    assertEquals("<!DOCTYPE staff [<!ENTITY n \"1\">]><staff><id>&n;</id></staff>", docs.get(0).getString("xml"));
    assertEquals("<staff><id>2</id></staff>", docs.get(1).getString("xml"));

    // the xpath id is evaluated on the record, so it needs those declarations too
    Map<String, Object> xpath = Map.of("xmlRootPath", "/Company/staff", "xpathIdPath", "/staff/id", "xmlField", "xml",
        "allowDoctype", true);
    assertEquals(List.of("1", "2"), publishXml(xpath, xml).stream().map(Document::getId).toList());
  }

  @Test
  public void testAllowDoctypeNeverLoadsExternalEntities() throws Exception {
    File secret = File.createTempFile("xml-xxe", ".txt");
    secret.deleteOnExit();
    Files.writeString(secret.toPath(), "secret-contents");
    String xml = "<!DOCTYPE Company [<!ENTITY x SYSTEM \"" + secret.toURI() + "\">]>"
        + "<Company><staff><id>1</id><v>&x;</v></staff><staff><id>&x;</id></staff></Company>";
    Map<String, Object> config = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml",
        "allowDoctype", true);

    List<Document> docs = publishXml(config, xml);
    assertEquals(2, docs.size());
    assertEquals("1", docs.get(0).getId());
    // an external entity is skipped, not read, whether it appears in the content or in the id
    for (Document doc : docs) {
      assertFalse(doc.getId().contains("secret-contents"));
      assertFalse(doc.getString("xml").contains("secret-contents"));
    }
  }

  @Test
  public void testAllowDoctypeEntityLimits() throws Exception {
    Map<String, Object> config = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml",
        "allowDoctype", true);

    // more than the JDK's 64,000 entity expansions, each of them small, still parses
    String manyRefs = "<!DOCTYPE Company [<!ENTITY n \"x\">]><Company><staff><id>1</id><v>" + "&n;".repeat(70_000)
        + "</v></staff></Company>";
    assertEquals(List.of("1"), publishXml(config, manyRefs).stream().map(Document::getId).toList());

    // nested expansion (billion laughs) is still stopped by the JDK's node and size limits
    StringBuilder laughs = new StringBuilder("<!DOCTYPE Company [<!ENTITY l0 \"lollollollol\">");
    for (int i = 1; i <= 9; i++) {
      laughs.append("<!ENTITY l").append(i).append(" \"").append(("&l" + (i - 1) + ";").repeat(10)).append("\">");
    }
    laughs.append("]><Company><staff><id>1</id><v>&l9;</v></staff></Company>");
    assertThrows(FileHandlerException.class, () -> publishXml(config, laughs.toString()));
  }

  @Test
  public void testNonAsciiTextOverEightKilobytesIsNotCorrupted() throws Exception {
    // the reader takes the file in 8 KB pieces. The first record is padded so that its first 3-byte character starts at
    // byte 8191, straddling the piece boundary at byte 8192: the bytes before that boundary are a partial character
    String head = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Company><staff><id>0</id><name>";
    String padding = "x".repeat(8191 - head.getBytes(StandardCharsets.UTF_8).length);
    StringBuilder xml = new StringBuilder(head).append(padding).append("日本語 😀 0</name></staff>");
    for (int i = 1; i < 300; i++) {
      xml.append("<staff><id>").append(i).append("</id><name>Zoë café — 日本語 😀 ").append(i).append("</name></staff>");
    }
    xml.append("</Company>");
    assertTrue(xml.toString().getBytes(StandardCharsets.UTF_8).length > 16 * 1024);

    // the same check with the record ID taken from the parser's events and from an XPath evaluated on the record
    for (Map<String, Object> idSetting : List.<Map<String, Object>>of(
        Map.of("xmlIdPath", "/Company/staff/id"), Map.of("xpathIdPath", "id"))) {
      Map<String, Object> config = new HashMap<>(idSetting);
      config.put("xmlRootPath", "/Company/staff");
      config.put("xmlField", "xml");

      List<Document> docs = publishXml(config, xml.toString());
      assertEquals(300, docs.size());
      for (int i = 0; i < 300; i++) {
        assertEquals(String.valueOf(i), docs.get(i).getId());
        String name = i == 0 ? padding + "日本語 😀 0" : "Zoë café — 日本語 😀 " + i;
        assertTrue(docs.get(i).getString("xml").contains("<name>" + name + "</name>"));
      }
    }
  }

  @Test
  public void testRecordIsFoundByElementNotByNameSearch() throws Exception {
    // a wrapper whose name starts with the record's name is not a record
    Map<String, Object> items = Map.of("xmlRootPath", "/items/item", "xmlIdPath", "/items/item/id", "xmlField", "xml");
    List<Document> wrapped = publishXml(items, "<items><item><id>1</id></item></items>");
    assertEquals(List.of("1"), wrapped.stream().map(Document::getId).toList());
    assertEquals("<item><id>1</id></item>", wrapped.get(0).getString("xml"));

    // an element with the record's name inside the record does not end it
    Map<String, Object> list = Map.of("xmlRootPath", "/list/item", "xmlIdPath", "/list/item/id", "xmlField", "xml");
    List<Document> nested = publishXml(list, "<list><item><id>1</id><item><id>x</id></item></item></list>");
    assertEquals(List.of("1"), nested.stream().map(Document::getId).toList());
    assertEquals("<item><id>1</id><item><id>x</id></item></item>", nested.get(0).getString("xml"));

    // a self-closing record is a record of its own, and a closing tag with a space before '>' still ends one
    List<Document> selfClosing = publishXml(list, "<list><item/><item><id>2</id></item ></list>");
    assertEquals(2, selfClosing.size());
    assertEquals("<item/>", selfClosing.get(0).getString("xml"));
    assertEquals("<item><id>2</id></item >", selfClosing.get(1).getString("xml"));

    // a '>' inside an attribute value is part of the start tag
    List<Document> attribute = publishXml(list, "<list><item a=\"x>y\"><id>3</id></item></list>");
    assertEquals("<item a=\"x>y\"><id>3</id></item>", attribute.get(0).getString("xml"));
  }

  @Test
  public void testRecordsKeepTheirLineEndingsExactly() throws Exception {
    // CRLF and a lone CR both end a line; the record text is kept as it is in the file
    Map<String, Object> list = Map.of("xmlRootPath", "/list/item", "xmlIdPath", "/list/item/id", "xmlField", "xml");
    List<Document> docs = publishXml(list, "<list>\r\n<item><id>5</id>\r\n</item>\r<item><id>6</id></item>\r</list>");
    assertEquals(List.of("5", "6"), docs.stream().map(Document::getId).toList());
    assertEquals("<item><id>5</id>\r\n</item>", docs.get(0).getString("xml"));
    assertEquals("<item><id>6</id></item>", docs.get(1).getString("xml"));
  }

  @Test
  public void testUtf8ByteOrderMarkIsSkipped() throws Exception {
    Map<String, Object> list = Map.of("xmlRootPath", "/list/item", "xmlIdPath", "/list/item/id", "xmlField", "xml");
    List<Document> docs = publishXml(list, "\uFEFF<list><item><id>7</id></item></list>");
    assertEquals(List.of("7"), docs.stream().map(Document::getId).toList());
    assertEquals("<item><id>7</id></item>", docs.get(0).getString("xml"));
  }

  @Test
  public void testManyRecordsWithMixedLineEndingsAcrossReads() throws Exception {
    // thousands of records, each spanning lines, with a mix of line endings, so that they cross the 8 KB reads and the
    // handler drops old lines as it goes
    String[] endings = {"\n", "\r\n", "\r"};
    StringBuilder xml = new StringBuilder("<list>");
    List<String> expected = new java.util.ArrayList<>();
    for (int i = 0; i < 5000; i++) {
      String eol = endings[i % endings.length];
      String record = "<item>" + eol + "<id>" + i + "</id>" + eol + "<v>é" + "x".repeat(i % 5) + "</v>" + eol + "</item>";
      expected.add(record);
      xml.append(record).append(endings[(i + 1) % endings.length]);
    }
    xml.append("</list>");

    List<Document> docs = publishXml(Map.of("xmlRootPath", "/list/item", "xmlIdPath", "/list/item/id", "xmlField", "xml"),
        xml.toString());
    assertEquals(expected.size(), docs.size());
    for (int i = 0; i < expected.size(); i++) {
      assertEquals(String.valueOf(i), docs.get(i).getId());
      assertEquals(expected.get(i), docs.get(i).getString("xml"));
    }
  }

  @Test
  public void testXml11IsRejected() throws Exception {
    Map<String, Object> config = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml");

    // XML 1.1 also ends lines at U+0085 and U+2028, which the recorder does not count, so it is rejected rather than misread
    String xml11 = "<?xml version=\"1.1\"?><Company><staff><id>1</id></staff></Company>";
    FileHandlerException e = assertThrows(FileHandlerException.class, () -> publishXml(config, xml11));
    assertTrue(e.getMessage().contains("XML 1.1"));

    // an explicit XML 1.0 declaration is still read
    String xml10 = "<?xml version=\"1.0\"?><Company><staff><id>1</id></staff></Company>";
    assertEquals(List.of("1"), publishXml(config, xml10).stream().map(Document::getId).toList());
  }

  @Test
  public void testRecordFromEntityExpansionFails() throws Exception {
    Map<String, Object> config = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml",
        "allowDoctype", true);

    // the whole record is an entity: its start tag is in the entity's text, not the file
    String wholeRecord = "<!DOCTYPE Company [<!ENTITY rec \"<staff><id>1</id></staff>\">]><Company>&rec;</Company>";
    FileHandlerException e = assertThrows(FileHandlerException.class, () -> publishXml(config, wholeRecord));
    assertTrue(e.getMessage().contains("DOCTYPE"));

    // a record that ends inside an entity
    String endInEntity = "<!DOCTYPE Company [<!ENTITY close \"</staff>\">]><Company><staff><id>1</id>&close;</Company>";
    assertThrows(FileHandlerException.class, () -> publishXml(config, endInEntity));

    // a record from an entity after a normal record: the normal record is published, then the file fails
    String afterNormal = "<!DOCTYPE Company [<!ENTITY rec \"<staff><id>2</id></staff>\">]>"
        + "<Company><staff><id>0</id></staff>&rec;</Company>";
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(ConfigFactory.parseMap(Map.of("xml", config)), messenger, "run1", "pipeline1");
    FileHandler handler = FileHandler.create("xml", ConfigFactory.parseMap(Map.of("xml", config)));
    assertThrows(FileHandlerException.class, () -> handler.processFileAndPublish(publisher,
        new ByteArrayInputStream(afterNormal.getBytes(StandardCharsets.UTF_8)), "test.xml"));
    assertEquals(List.of("0"), messenger.getDocsSentForProcessing().stream().map(Document::getId).toList());
  }

  @Test
  public void testEntityInsideRecordStillWorks() throws Exception {
    // an entity that expands to elements inside a record is not a record, so the record is read as usual
    String xml = "<!DOCTYPE Company [<!ENTITY wrap \"<b>x</b>\">]>"
        + "<Company><staff><id>1</id><v>&wrap;</v></staff><staff><id>2</id></staff></Company>";
    Map<String, Object> config = Map.of("xmlRootPath", "/Company/staff", "xmlIdPath", "/Company/staff/id", "xmlField", "xml",
        "allowDoctype", true);
    assertEquals(List.of("1", "2"), publishXml(config, xml).stream().map(Document::getId).toList());
  }

  @Test
  public void testRecordsAreFoundAfterLotsOfContentOutsideThem() throws Exception {
    // many elements before, between and after the records, with CRLF line endings, so the content outside records is dropped
    // as the file is read; the records must still be cut exactly
    StringBuilder xml = new StringBuilder("<Company>\r\n");
    for (int i = 0; i < 2000; i++) {
      xml.append("<notes>").append("n".repeat(100)).append("</notes>\r\n");
    }
    for (int i = 1; i <= 3; i++) {
      xml.append("<staff>\r\n  <id>").append(i).append("</id>\r\n</staff>\r\n");
      for (int j = 0; j < 500; j++) {
        xml.append("<notes>x</notes>\n");
      }
    }
    xml.append("</Company>");

    Config config = recordConfig("/Company/staff", null);
    TestMessenger messenger = new TestMessenger();
    Publisher publisher = new PublisherImpl(config, messenger, "run1", "pipeline1");
    FileHandler.create("xml", config).processFileAndPublish(publisher,
        new ByteArrayInputStream(xml.toString().getBytes(StandardCharsets.UTF_8)), "test.xml");

    List<Document> docs = messenger.getDocsSentForProcessing();
    assertEquals(List.of("1", "2", "3"), docs.stream().map(Document::getId).toList());
    assertEquals("<staff>\r\n  <id>2</id>\r\n</staff>", docs.get(1).getString("xml"));
  }
}
