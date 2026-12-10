package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.typesafe.config.Config;

/**
 * Selects elements from an HTML document and extracts the raw text from them into destination fields
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>filePathField (String, Optional) : field name which contains a path to an html document which will be processed.</li>
 *   <li>stringField (String, Optional): field name which contains a string of the html which will be processed.</li>
 *   <li>byteArrayField (String, Optional) : field name which contains a byte array of the html which will be processed.</li>
 *   <li>charset (String, Optional) : the encoding of the html document. If none is provided when filePathField is provided the charset is detected from
 *   the byte-order-mark (BOM) or meta tags and defaults to UTF-8 if none is found. If no charset is provided when byteArrayField is provided the charset defaults
 *   to UTF-8 immediately. Has no effect if stringField is provided.</li>
 *   <li>selectors (Map&lt;String, Map&lt;String, String&gt;&gt;) : defines a mapping from destination fields to selector maps. Selector maps have a `selector` field which takes
 *   a css selector and a `type` field which takes one of the following: 'text', 'attribute', 'html', or 'outerHtml'. When doing attribute extraction an additional `attribute` with
 *   the desired attribute must be specified. For example:
 *   <p>
 *     selectors: {
 *     <br>  destination1: {
 *     <br>    type: "attribute",
 *     <br>    selector: ".foo",
 *     <br>    attribute: "href"
 *     <br>  }
 *     <br> }
 *     </p></li>
 * </ul>
 * <p> <b>Note:</b> only one of fieldPathField, stringField, or byteArrayField can be specified. If a document does not have whichever field is specified in the config,
 * then it is not modified
 * <p> <b>Note:</b> @see <a href="https://docs.oracle.com/javase/8/docs/api/java/nio/charset/Charset.html"> Charsets </a> for information on supported charsets and conventions for
 * specifying them.
 * <p> <b>Note:</b> If a destination field already exists in the processed document it is overwritten. Otherwise, they are created. If a selector returns
 * multiple elements the destination field receives a list of processed elements. If a selector returns no elements for a document then the
 * destination field is not created.
 * @see <a href="https://jsoup.org/cookbook/extracting-data/selector-syntax"> CSS selectors </a> for information on supported selectors.
 */
@AutoService(Stage.class)
public class ApplyJsoup extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .optionalString("filePathField", "byteArrayField", "stringField", "charset")
      .requiredParent("selectors", new TypeReference<Map<String, Map<String, String>>>(){}).build();

  private final Map<String, Object> selectors;
  private final String charset;
  private final String activeField;
  private final InputType inputType;

  private enum InputType {
    STRING, BYTE, FILE
  }

  public ApplyJsoup(Config config) throws StageException {
    super(config);

    this.selectors = config.getConfig("selectors").root().unwrapped();
    this.charset = ConfigUtils.getStringOrDefault(config, "charset", null);

    boolean a = config.hasPath("filePathField");
    boolean b = config.hasPath("byteArrayField");
    boolean c = config.hasPath("stringField");

    if (!((a && !b && !c) || (!a && b && !c) || (!a && !b && c))) {
      throw new StageException("Stage must have one and only one of filePathField, stringField, or byteArrayField specified");
    }

    if (a) {
      activeField = config.getString("filePathField");
      inputType = InputType.FILE;
    } else if (b) {
      activeField = config.getString("byteArrayField");
      inputType = InputType.BYTE;
    } else {
      activeField = config.getString("stringField");
      inputType = InputType.STRING;
    }
  }

  @Override
  public void start() throws StageException {

    for (Map.Entry<String, Object> entry : selectors.entrySet()) {
      Object value = entry.getValue();
      if (!(value instanceof Map)) {
        throw new StageException("destination fields must be mapped to a selector map");
      }
      Map<String, String> map = (Map<String, String>) value;
      if (!map.containsKey("type")) {
        throw new StageException("selector map must contain a `type` field");
      }
      if (!map.containsKey("selector")) {
        throw new StageException("selector map must contain a `selector` field");
      }
      if (!Set.of("text", "attribute", "html", "outerHtml").contains(map.get("type"))) {
        throw new StageException("selector `type` for " + entry.getKey() + " must be one of text, attribute, html, outerHtml; was \""
            + map.get("type") + "\"");
      }
      if (map.get("type").equals("attribute") && !map.containsKey("attribute")) {
        throw new StageException("`attribute` field must be provided when doing attribute extraction");
      }
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    // check the first value, which is what gets parsed; hasNonNull passes for [null, ...]
    if (inputType == InputType.BYTE) {
      if (doc.getBytes(activeField) == null) {
        return null;
      }
    } else if (doc.getString(activeField) == null) {
      return null;
    }

    org.jsoup.nodes.Document jsoupDoc = null;
    switch (inputType) {
      case FILE: {
        try {
          jsoupDoc = Jsoup.parse(new File(doc.getString(activeField)), charset);
        } catch (IOException e) {
          // only the File creation can throw an IOException
          throw new StageException("File parse failed: " + e.getMessage());
        }
        break;
      }
      case BYTE: {
        jsoupDoc =
            Jsoup.parse(new String(doc.getBytes(activeField), charset != null ? Charset.forName(charset) : StandardCharsets.UTF_8));
        break;
      }
      case STRING: {
        jsoupDoc = Jsoup.parse(doc.getString(activeField));
        break;
      }
    }

    for (Map.Entry<String, Object> entry : selectors.entrySet()) {
      Map<String, String> value = (Map<String, String>) entry.getValue();
      Elements selected = jsoupDoc.select(value.get("selector"));
      List<String> extractedText = new ArrayList<>();

      switch (value.get("type")) {
        case "text": {
          extractedText = selected.eachText();
          break;
        }
        case "attribute": {
          extractedText = selected.eachAttr(value.get("attribute"));
          break;
        }
        case "html": {
          for (Element e : selected) {
            extractedText.add(e.html());
          }
          break;
        }
        case "outerHtml": {
          for (Element e : selected) {
            extractedText.add(e.outerHtml());
          }
          break;
        }
        default:
          break;
      }

      doc.update(entry.getKey(), UpdateMode.OVERWRITE, extractedText.toArray(new String[0]));
    }

    return null;
  }
}
