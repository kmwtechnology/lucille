package com.kmwllc.lucille.core.filehandler;

import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.XMLUtils;
import com.typesafe.config.Config;
import java.io.IOException;
import org.apache.commons.io.input.CloseShieldInputStream;
import org.apache.commons.io.input.CountingInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UnsupportedEncodingException;
import java.util.Iterator;
import javax.xml.XMLConstants;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParser;
import javax.xml.parsers.SAXParserFactory;
import javax.xml.xpath.XPathExpressionException;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.XMLReader;

/**
 * <p> Given an InputStream to a .xml file, publishes Documents containing the text of separate elements at a "root path"
 * in the Document. This FileHandler does not support the <code>processFile</code> method, <code>processFileAndPublish</code>
 * must be called. Supports attribute extraction and qualifiers via use of the <code>xpathIdPath</code>.
 *
 * <p> Config Parameters:
 * <ul>
 *   <li><code>xmlRootPath</code> (String): The path to the root of the XML Element(s) you want to publish Documents for. For example, in a file
 *   that contains "&lt;Company&gt;" and, inside it, multiple "&lt;Staff&gt;", each of which you want to publish a Document for, your
 *   path should be <code>/Company/Staff</code>. XML 1.1 documents are not supported and fail the file; use XML 1.0.</li>
 *   <li><code>xmlIdPath</code> (String): The <i>absolute</i> path to the XML element you want to use as the Document ID. For example, <code>/Company/Staff/id</code>.</li>
 *   <li><code>xpathIdPath</code> (String): An xpath expression, <i>relative</i> to <code>xmlRootPath</code>, specifying the XML element
 *   or attribute that will be used to create Document IDs. This path can be a qualifier - be sure to enable <code>skipEmptyId</code>, if so!</li>
 *   <li><code>encoding</code> (String, Optional): The encoding the xml files use. Defaults to utf-8. A leading byte order mark is removed.</li>
 *   <li><code>xmlField</code> (String, Optional): The field that holds each element's raw XML, including its own tags. Defaults to "xml".</li>
 *   <li><code>skipEmptyId</code> (Boolean, Optional): Whether you want to skip a document when your <code>xmlIdPath</code> or <code>xpathIdPath</code>
 *   evaluates to an empty or null String. You should enable if using an <code>xpathIdPath</code> that is a qualifier. Defaults to false.</li>
 *   <li><code>maxRecordBytes</code> (Integer, Optional): The maximum number of bytes the handler may hold in memory while
 *   reading a single record at <code>xmlRootPath</code>. If exceeded, processing of the file stops with an error; documents
 *   from earlier records will already have been published. The limit is approximate, since bytes read ahead by the parser
 *   are counted too. Only bytes read while a record is in progress count; content before, between and after records does
 *   not, so a file where <code>xmlRootPath</code> never matches is not limited. No limit by default.</li>
 *   <li><code>allowDoctype</code> (Boolean, Optional): Whether files may contain a DOCTYPE. Even when allowed, external DTDs
 *   and external entities are never loaded. A record that uses an entity declared in the DOCTYPE is published
 *   with a DOCTYPE declaring just those entities, so it parses on its own. A record whose start or end tag comes from an entity
 *   expansion (such as an entity that holds a whole record) fails the file, with records before it still published. Defaults to
 *   false, so a file with a DOCTYPE fails to parse.</li>
 * </ul>
 *
 * <b>Note:</b> You cannot specify both an <code>xmlIdPath</code> and an <code>xpathIdPath</code>. <code>xmlIdPath</code> runs
 * roughly twice as fast as <code>xpathIdPath</code>, but is less versatile.
 */
public class XmlFileHandler extends BaseFileHandler {

  public static final Spec SPEC = SpecBuilder.fileHandler()
      .requiredString("xmlRootPath")
      .optionalString("xmlIdPath", "xpathIdPath", "xmlField", "encoding")
      .optionalNumber("maxRecordBytes")
      .optionalBoolean("skipEmptyId", "allowDoctype").build();

  private static final Logger log = LoggerFactory.getLogger(XmlFileHandler.class);

  private final String xmlRootPath;
  private final String xmlIdPath;
  private final String xpathIdPath;
  private final String encoding;
  private final String outputField;
  private final boolean skipEmptyId;
  // 0 means no limit
  private final int maxRecordBytes;
  private final boolean allowDoctype;

  private SAXParserFactory spf = null;
  private SAXParser saxParser = null;
  private XMLReader xmlReader = null;

  public XmlFileHandler(Config config) {
    super(config);

    this.xmlRootPath = config.getString("xmlRootPath");
    this.xmlIdPath = ConfigUtils.getStringOrDefault(config, "xmlIdPath", null);
    this.xpathIdPath = ConfigUtils.getStringOrDefault(config, "xpathIdPath", null);
    this.encoding = ConfigUtils.getStringOrDefault(config, "encoding", "utf-8");
    this.outputField = ConfigUtils.getStringOrDefault(config, "xmlField", "xml");
    this.skipEmptyId = ConfigUtils.getOrDefault(config, "skipEmptyId", false);
    this.allowDoctype = ConfigUtils.getOrDefault(config, "allowDoctype", false);

    this.maxRecordBytes = ConfigUtils.getIntOrDefault(config, "maxRecordBytes", 0);
    if (config.hasPath("maxRecordBytes") && maxRecordBytes <= 0) {
      throw new IllegalArgumentException("maxRecordBytes must be positive, got " + maxRecordBytes);
    }

    if (config.hasPath("xmlIdPath") == config.hasPath("xpathIdPath")) {
      throw new IllegalArgumentException("Must specify exactly one of xmlIdPath and xpathIdPath.");
    }
  }

  @Override
  public boolean supportsProcessFile() {
    return false;
  }

  @Override
  public Iterator<Document> processFile(InputStream inputStream, String pathStr) throws FileHandlerException {
    throw new FileHandlerException("XmlFileHandler does not support processFile, only processFileAndPublish. (" + pathStr + ")");
  }

  @Override
  public void processFileAndPublish(Publisher publisher, InputStream inputStream, String pathStr) throws FileHandlerException {
    // closed however this ends, including when setting up the parser fails before parsing starts
    try {
      // set up Factory, parser, reader and handler
      ChunkingXMLHandler xmlHandler = setUpParserReaderAndHandlerIfNeeded(publisher, pathStr);

      // the parser closes its input at the end of the document; shielded, so that the stream is closed only below
      CountingInputStream bytes = new CountingInputStream(CloseShieldInputStream.wrap(inputStream));

      setEncodingAndParse(xmlHandler, bytes, pathStr);
    } finally {
      FileHandlerUtils.closeStream(inputStream, pathStr);
    }
  }

  private void setEncodingAndParse(ChunkingXMLHandler xmlHandler, CountingInputStream bytes, String path)
      throws FileHandlerException {
    // the readers are not closed here: they hold nothing but the stream, which processFileAndPublish closes
    try {
      RecordingReader recorder = new RecordingReader(new InputStreamReader(bytes, encoding), bytes, maxRecordBytes);
      xmlHandler.setRecorder(recorder);
      xmlReader.parse(new InputSource(recorder));
    } catch (UnsupportedEncodingException e) {
      throw new FileHandlerException(String.format("%s is not supported as an encoding. (%s)", encoding, path), e);
    } catch (SAXException | IOException e) {
      // the parser may wrap the IOException thrown by the RecordingReader
      if (ExceptionUtils.indexOfType(e, RecordingReader.BufferLimitExceededException.class) != -1) {
        throw new FileHandlerException(String.format("XML record exceeds maxRecordBytes of %d bytes. (%s)", maxRecordBytes, path), e);
      }
      ChunkingXMLHandler.UnsupportedXmlException unsupported =
          ExceptionUtils.throwableOfType(e, ChunkingXMLHandler.UnsupportedXmlException.class);
      if (unsupported != null) {
        throw new FileHandlerException(String.format("%s (%s)", unsupported.getMessage(), path), e);
      }
      throw new FileHandlerException(String.format("Unable to parse. (%s)", path), e);
    } catch (RuntimeException e) {
      // a failure in the recorder or the handler must fail this file, not escape the file handler unwrapped
      throw new FileHandlerException(String.format("Unable to parse. (%s)", path), e);
    }
  }

  private void setUpSAXParserIfNeeded(SAXParserFactory spf, String path) throws FileHandlerException {
    if (saxParser == null) {
      try {
        // secure processing's entity expansion limits only matter when a DTD can declare entities; without one it stays
        // off, so large files are not held to its size limits
        spf.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, allowDoctype);
        XMLUtils.secure(spf, allowDoctype);
        saxParser = spf.newSAXParser();
        if (allowDoctype) {
          // the 64,000 expansion count fails large files that use a declared entity once per record; the node and size limits
          // still stop billion laughs
          saxParser.setProperty("jdk.xml.entityExpansionLimit", "0");
        }
      } catch (ParserConfigurationException | SAXException e) {
        throw new FileHandlerException(String.format("SAX Parser Error. (%s)", path), e);
      }
    }
  }

  private void setUpParserFactoryIfNeeded() {
    if (spf == null) {
      spf = SAXParserFactory.newInstance();
      spf.setNamespaceAware(true);
    }
  }

  private ChunkingXMLHandler setUpParserReaderAndHandlerIfNeeded(Publisher publisher, String path) throws FileHandlerException {
    setUpParserFactoryIfNeeded();
    setUpSAXParserIfNeeded(spf, path);
    try {
      xmlReader = saxParser.getXMLReader();
    } catch (SAXException e) {
      throw new FileHandlerException(String.format("unable to get XML Reader. (%s)", path), e);
    }

    ChunkingXMLHandler xmlHandler;

    try {
      xmlHandler = new ChunkingXMLHandler();
      if (allowDoctype) {
        xmlReader.setProperty("http://xml.org/sax/properties/declaration-handler", xmlHandler);
        // reports where entity expansions start and end, so that a record produced by one can be failed
        xmlReader.setProperty("http://xml.org/sax/properties/lexical-handler", xmlHandler);
      }
    } catch (Exception e) {
      throw new FileHandlerException(String.format("Error setting up ChunkingXMLHandler. (%s)", path), e);
    }

    if (xmlIdPath != null) {
      xmlHandler.setXmlIdPath(xmlIdPath);
    }

    if (xpathIdPath != null) {
      try {
        xmlHandler.setXpathIdPath(xpathIdPath);
      } catch (XPathExpressionException e) {
        throw new FileHandlerException(String.format("XPath related error with your xpathIdPath. (%s)", path), e);
      }
    }

    xmlHandler.setOutputField(outputField);
    xmlHandler.setPublisher(publisher);
    xmlHandler.setDocumentRootPath(xmlRootPath);
    xmlHandler.setDocIdCreator(this::createDocId);
    xmlHandler.setSkipEmptyId(skipEmptyId);

    xmlReader.setContentHandler(xmlHandler);
    return xmlHandler;
  }
}
