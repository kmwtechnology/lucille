package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.XMLUtils;
import com.typesafe.config.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathExpression;
import javax.xml.xpath.XPathExpressionException;
import javax.xml.xpath.XPathFactory;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Extracts values out of XML document fields using XPath expressions.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>fieldMapping (Map&lt;String, List&lt;String&gt;&gt;) : A mapping of the XPath expression to the list of fields to place the evaluated expression in.</li>
 *   <li>source (String, Optional) : The name of the document field which contains the XML field: defaults to "xml".</li>
 *   <li>allowDoctype (Boolean, Optional) : Whether the XML may contain a DOCTYPE. Even when allowed, external DTDs and external
 *   entities are never loaded. Defaults to false, so XML with a DOCTYPE is not extracted from.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class ApplyXPath extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .optionalString("source")
      .optionalBoolean("allowDoctype")
      .requiredParent("fieldMapping", new TypeReference<Map<String, List<String>>>(){}).build();

  protected Map<String, Object> xpaths;
  private DocumentBuilder builder;
  private final DocumentBuilderFactory factory;
  private final XPath xpath;
  private final String xmlField;
  private final boolean allowDoctype;
  private final Map<XPathExpression, List<String>> expressionMapping;
  private static final Logger log = LoggerFactory.getLogger(ApplyXPath.class);

  /**
   * Creates an instance of the ApplyXPath Stage with a given configuration.
   *
   * @param config
   */
  public ApplyXPath(Config config) {
    super(config);

    xpaths = config.getConfig("fieldMapping").root().unwrapped();
    factory = DocumentBuilderFactory.newInstance();
    XPathFactory xpathFactory = XPathFactory.newInstance();
    xpath = xpathFactory.newXPath();
    xmlField = ConfigUtils.getStringOrDefault(config, "source", "xml");
    allowDoctype = ConfigUtils.getOrDefault(config, "allowDoctype", false);
    expressionMapping = new HashMap<>();
  }

  /**
   * @throws StageException if XPath expression cannot be compiled.
   */
  @Override
  public void start() throws StageException {
    try {

      XMLUtils.secure(factory, allowDoctype);
      builder = factory.newDocumentBuilder();

      for (String expressionString : xpaths.keySet()) {
        XPathExpression xPathExpression = xpath.compile(expressionString);
        List<String> fields = (List<String>) xpaths.get(expressionString);
        expressionMapping.put(xPathExpression, fields);
      }

    } catch (ParserConfigurationException | XPathExpressionException e) {
      throw new StageException("ApplyXPath initialization error", e);
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) {
    if (!doc.has(xmlField)) {
      // no xml on this document to process for this stage .. skipping
      return null;
    }

    String xml = doc.getString(xmlField);
    processXml(xml, doc);

    return null;
  }

  private void processXml(String xml, Document doc) {
    try (InputStream stream = new ByteArrayInputStream(xml.getBytes())) {

      org.w3c.dom.Document xmldoc = builder.parse(stream);

      for (XPathExpression expression : expressionMapping.keySet()) {
        NodeList result = (NodeList) expression.evaluate(xmldoc, XPathConstants.NODESET);
        for (String field : expressionMapping.get(expression)) {
          for (int i = 0; i < result.getLength(); i++) {
            doc.setOrAdd(field, result.item(i).getTextContent());
          }
        }
      }
    } catch (Exception e) {
      log.error("Error extracting xpath for doc {}.", doc.getId());
    }
  }
}
