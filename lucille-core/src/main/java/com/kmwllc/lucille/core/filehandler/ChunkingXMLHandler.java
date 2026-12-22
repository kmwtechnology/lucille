package com.kmwllc.lucille.core.filehandler;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import java.io.StringReader;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathExpression;
import javax.xml.xpath.XPathExpressionException;
import javax.xml.xpath.XPathFactory;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.xml.sax.Attributes;
import org.xml.sax.ContentHandler;
import org.xml.sax.InputSource;
import org.xml.sax.Locator;
import org.xml.sax.SAXException;
import org.xml.sax.ext.DeclHandler;
import org.xml.sax.ext.LexicalHandler;

import java.io.IOException;
import java.util.Stack;

class ChunkingXMLHandler implements ContentHandler, DeclHandler, LexicalHandler {

  private static final Logger log = LoggerFactory.getLogger(ChunkingXMLHandler.class);

  private static final Pattern ENTITY_REF = Pattern.compile("&([\\p{L}_:][\\p{L}\\p{N}._:-]*);");

  private final Stack<String> currentPath = new Stack<String>();

  private final XPath xpath;
  private final DocumentBuilder builder;

  private String outputField;
  private Publisher publisher;
  private String documentRootPath;

  private XPathExpression docIdExpression;

  private String docIdPathStr;
  private boolean inDocIdPath = false;
  // only for using a idPathStr, not for xpath
  private StringBuilder docIdBuilder;

  private boolean skipEmptyId;

  // applies the handler's docIdPrefix; see BaseFileHandler.createDocId
  private UnaryOperator<String> docIdCreator = UnaryOperator.identity();
  private RecordingReader recorder;
  // the parser's position, for finding where each record starts and ends
  private Locator locator;

  // the file's internal general entities, name to replacement text; only collected when a DOCTYPE is allowed
  private final Map<String, String> entities = new LinkedHashMap<>();

  // how many entity expansions the parser is inside. Positions reported inside one are in the entity's text, not the file's
  private int entityDepth = 0;

  /**
   * Thrown for a file that cannot be read with exact record boundaries: an XML 1.1 document, or a record that the parser
   * produced by expanding an entity. XmlFileHandler reports it as a FileHandlerException.
   */
  static class UnsupportedXmlException extends SAXException {
    UnsupportedXmlException(String message) {
      super(message);
    }
  }

  public ChunkingXMLHandler() throws Exception {
    XPathFactory xpathFactory = XPathFactory.newInstance();
    this.xpath = xpathFactory.newXPath();
    this.builder = DocumentBuilderFactory.newInstance().newDocumentBuilder();
  }

  @Override
  public void setDocumentLocator(Locator locator) {
    this.locator = locator;
  }

  @Override
  public void startDocument() throws SAXException {
    // XML 1.1 also ends lines at U+0085 and U+2028, which the recorder does not count, so record positions would be wrong.
    // The version is read from the declaration, since the parser's Locator does not report it.
    if (recorder != null && recorder.declaresXmlVersion11()) {
      throw new UnsupportedXmlException("XML 1.1 documents are not supported.");
    }
  }

  @Override
  public void endDocument() throws SAXException {
  }

  @Override
  public void startPrefixMapping(String prefix, String uri) throws SAXException {
  }

  @Override
  public void endPrefixMapping(String prefix) throws SAXException {
  }

  @Override
  public void startElement(String uri, String localName, String qName, Attributes atts) throws SAXException {
    // push on the stack.
    currentPath.push(qName);

    String path = "/" + StringUtils.join(currentPath.toArray(), "/");

    if (documentRootPath.equals(path)) {
      rejectRecordFromEntity();
      if (docIdPathStr != null) {
        // this is the start of our page.
        docIdBuilder = new StringBuilder();
      }

      recorder.beginRecord(positionOfEvent());
    } else {
      discardContentBeforeEvent();
    }

    if (path.equals(docIdPathStr)) {
      inDocIdPath = true;
    }
  }

  @Override
  public void endElement(String uri, String localName, String qName) throws SAXException {
    // we just finished a path. see if it's the doc root that we're looking for.
    String path = "/" + StringUtils.join(currentPath.toArray(), "/");
    if (documentRootPath.equals(path)) {
      rejectRecordFromEntity();
      String xml = "Malformed";
      String id = null;

      try {
        xml = withEntityDeclarations(recorder.endRecord(positionOfEvent()), qName);

        // we have the full XML object. if using xpath, run it to get the ID
        if (docIdExpression != null) {
          // parse the decoded text, not bytes: xml is already a correct String, and getBytes() would use the platform
          // charset, which is not the file's encoding
          org.w3c.dom.Document xmlDoc = builder.parse(new InputSource(new StringReader(xml)));
          id = docIdExpression.evaluate(xmlDoc.getDocumentElement());
        }
      } catch (XPathExpressionException e) {
        log.warn("Error evaluating docID for xml {}. Document will have a UUID.", xml, e);
      } catch (IOException e) {
        log.error("IOException caught", e);
      }

      if (docIdPathStr != null) {
        id = docIdBuilder.toString();
      }

      // always publish a Document we successfully got *some* usable ID String for; a blank one counts as none
      if (Document.isValidId(id)) {
        Document doc = Document.create(docIdCreator.apply(id));
        doc.setField(outputField, xml);
        internalPublishDocument(doc);
      } else if (!skipEmptyId) {
        // if we didn't get the id from evaluating the docIDExpression / using docIdPathStr, use a random UUID
        id = UUID.randomUUID().toString();

        Document doc = Document.create(docIdCreator.apply(id));
        doc.setField(outputField, xml);
        internalPublishDocument(doc);
      } else {
        log.info("No DocID extracted for xml {}. Since skipEmptyId = true, no Document will be published.", xml);
      }
    }

    if (!documentRootPath.equals(path)) {
      discardContentBeforeEvent();
    }

    if (path.equals(docIdPathStr)) {
      inDocIdPath = false;
    }

    currentPath.pop();
  }

  // a record's start or end tag that the parser reports inside an entity expansion is in the entity's text, which is not in
  // the file, so the record has no place in the file to be cut from
  private void rejectRecordFromEntity() throws UnsupportedXmlException {
    if (entityDepth > 0) {
      throw new UnsupportedXmlException("A record at " + documentRootPath + " comes from an entity reference declared in the "
          + "DOCTYPE, which is not supported.");
    }
  }

  // outside a record, nothing before the current event is needed for any record, so the recorder can drop it. Positions
  // inside an entity expansion are not in the file, so nothing is dropped there.
  private void discardContentBeforeEvent() {
    if (entityDepth == 0) {
      recorder.discardContentBefore(positionOfEvent());
    }
  }

  // a record is cut from the raw bytes, so its entity references are unexpanded and its DOCTYPE is left behind; prefix the
  // declarations it uses (and the entities those use) so the record parses on its own
  private String withEntityDeclarations(String xml, String rootName) {
    if (entities.isEmpty() || xml.indexOf('&') < 0) {
      return xml;
    }

    Set<String> used = new LinkedHashSet<>();
    Deque<String> toScan = new ArrayDeque<>();
    toScan.push(xml);
    while (!toScan.isEmpty()) {
      Matcher matcher = ENTITY_REF.matcher(toScan.pop());
      while (matcher.find()) {
        String name = matcher.group(1);
        if (entities.containsKey(name) && used.add(name)) {
          toScan.push(entities.get(name));
        }
      }
    }
    if (used.isEmpty()) {
      return xml;
    }

    StringBuilder declarations = new StringBuilder("<!DOCTYPE ").append(rootName).append(" [");
    for (String name : used) {
      declarations.append("<!ENTITY ").append(name).append(" \"").append(toEntityValue(entities.get(name))).append("\">");
    }
    return declarations.append("]>").append(xml).toString();
  }

  // inverse of how a literal entity value becomes replacement text: character references and '%' are expanded there, and
  // the value is quoted; general entity references are left alone
  private static String toEntityValue(String replacementText) {
    return replacementText.replace("&#", "&#38;#").replace("%", "&#37;").replace("\"", "&#34;");
  }

  @Override
  public void internalEntityDecl(String name, String value) {
    // parameter entities ('%name') are already expanded in the values that use them; the first declaration wins
    if (!name.startsWith("%")) {
      entities.putIfAbsent(name, value);
    }
  }

  @Override
  public void externalEntityDecl(String name, String publicId, String systemId) {
  }

  @Override
  public void startEntity(String name) {
    entityDepth++;
  }

  @Override
  public void endEntity(String name) {
    entityDepth--;
  }

  @Override
  public void startDTD(String name, String publicId, String systemId) {
  }

  @Override
  public void endDTD() {
  }

  @Override
  public void startCDATA() {
  }

  @Override
  public void endCDATA() {
  }

  @Override
  public void comment(char[] ch, int start, int length) {
  }

  @Override
  public void elementDecl(String name, String model) {
  }

  @Override
  public void attributeDecl(String eName, String aName, String type, String mode, String value) {
  }

  private void internalPublishDocument(Document doc) throws SAXException {
    try {
      publisher.publish(doc);
    } catch (Exception e) {
      throw new SAXException("Failed to publish document: " + doc.getId(), e);
    }
  }

  // where the event just reported ends, as a position among the file's characters
  private long positionOfEvent() {
    return recorder.offsetOf(locator.getLineNumber(), locator.getColumnNumber());
  }

  @Override
  public void characters(char[] ch, int start, int length) throws SAXException {
    if (inDocIdPath) {
      docIdBuilder.append(Arrays.copyOfRange(ch, start, start + length));
    }
  }

  @Override
  public void ignorableWhitespace(char[] ch, int start, int length) throws SAXException {
  }

  @Override
  public void processingInstruction(String target, String data) throws SAXException {
  }

  @Override
  public void skippedEntity(String name) throws SAXException {
  }

  public void setDocumentRootPath(String documentRootPath) {
    this.documentRootPath = documentRootPath;
  }

  public void setXmlIdPath(String documentIDPath)  {
    this.docIdPathStr = documentIDPath;
  }

  public void setXpathIdPath(String xpathIdPath) throws XPathExpressionException {
    this.docIdExpression = xpath.compile(xpathIdPath);
  }

  /**
   * Sets how the id of each published Document is created from the id read from its record. XmlFileHandler passes its
   * createDocId, which applies docIdPrefix.
   */
  public void setDocIdCreator(UnaryOperator<String> docIdCreator) {
    this.docIdCreator = docIdCreator;
  }

  public void setRecorder(RecordingReader recorder) {
    this.recorder = recorder;
  }

  public void setPublisher(Publisher publisher) {
    this.publisher = publisher;
  }

  public void setOutputField(String outputField) {
    this.outputField = outputField;
  }

  public void setSkipEmptyId(boolean skipEmptyId) {
    this.skipEmptyId = skipEmptyId;
  }
}
