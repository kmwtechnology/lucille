package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;

import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Copies values from a source field to a destination field based on the field mapping. You can turn on the ability to copy fields
 * as nested json by setting the useNestedPaths parameter to true or keep it false to treat the field names as literal field names.
 *
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>fieldMapping (Map&lt;String, Object&gt;) : A mapping of source field names to destination field names where the destination
 *      field names can be a string or list.</li>
 *   <li>updateMode (String, Optional) : Determines how writing will be handling if the destination field is already populated. Can be
 *   'overwrite', 'append' or 'skip'. Defaults to 'overwrite'. Cannot be set with useNestedPaths.</li>
 *   <li>useNestedPaths (Boolean, Optional) : Sets whether or not to treat the given field name as nested json or a literal field name.
 *   It true, the field name will be split on '.' and each part will be treated as a level of nesting. Cannot be set with updateMode.
 *   Defaults to false. </li>
 * </ul>
 */
@AutoService(Stage.class)
public class CopyFields extends Stage {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredParent("fieldMapping", new TypeReference<Map<String, Object>>() {})
      .optionalString("updateMode")
      .optionalBoolean("useNestedPaths").build();

  private final Map<String, Object> fieldMapping;
  private final UpdateMode updateMode;
  private final boolean useNestedPaths;

  private final List<Pair<List<Document.Segment>,List<Document.Segment>>> nestedFieldPairs = new ArrayList<>();
  private final List<Pair<String,String>> nonNestedFieldPairs = new ArrayList<>();

  public CopyFields(Config config) {
    super(config);
    this.fieldMapping = config.getConfig("fieldMapping").root().unwrapped();
    this.updateMode = UpdateMode.fromConfig(config);
    this.useNestedPaths = ConfigUtils.getOrDefault(config, "useNestedPaths", false);
    if (useNestedPaths && config.hasPath("updateMode")) {
      log.info("Cannot set both useNestedPaths and updateMode in Copy Fields at the same time. Ignoring updateMode, fields will be overwritten.");
    }
  }

  @Override
  public void start() throws StageException {
    if (fieldMapping.isEmpty()) {
      throw new StageException("fieldMapping must have at least one source-dest pair for Copy Fields");
    }

    // create field pairs, and deal with nested vs non-nested here so we don't have to check the type for every doc
    if (useNestedPaths) {
      for (Entry<String, Object> entry : fieldMapping.entrySet()) {
        List<Document.Segment> source = Document.Segment.parse(entry.getKey());
        if (entry.getValue() instanceof String destSpec) {
          List<Document.Segment> dest = Document.Segment.parse(destSpec);
          nestedFieldPairs.add(Pair.of(source, dest));
        } else if (entry.getValue() instanceof List) {
          for (String val : (List<String>) entry.getValue()) {
            List<Document.Segment> dest = Document.Segment.parse(val);
            nestedFieldPairs.add(Pair.of(source, dest));
          }
        } else {
          throw new StageException("fieldMapping must be a mapping of String to List or String to String for Copy Fields");
        }
      }
    } else {
      for (Entry<String, Object> entry : fieldMapping.entrySet()) {
        if (entry.getValue() instanceof String dest) {
          nonNestedFieldPairs.add(Pair.of(entry.getKey(), dest));
        } else if (entry.getValue() instanceof List) {
          for (String val : (List<String>) entry.getValue()) {
            nonNestedFieldPairs.add(Pair.of(entry.getKey(), val));
          }
        } else {
          throw new StageException("fieldMapping must be a mapping of String to List or String to String for Copy Fields");
        }
      }
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    if (useNestedPaths) {
      for (Pair<List<Document.Segment>,List<Document.Segment>> fieldPair : nestedFieldPairs) {
        JsonNode sourceVal = doc.getNestedJson(fieldPair.getKey());
        if (sourceVal == null) {
          continue;
        }
        try {
          // copy, or a later in-place edit to either field would show up in the other
          doc.setNestedJson(fieldPair.getValue(), sourceVal.deepCopy());
        } catch (IllegalArgumentException ex) {
          log.error("Failed to set field {} on doc {}.\n {}",
              Document.Segment.stringify(fieldPair.getValue()), doc.getId(), ex.getMessage());
        }
      }
    } else {
      for (Pair<String, String> fieldPair : nonNestedFieldPairs) {
        if (!doc.has(fieldPair.getKey())) {
          continue;
        }
        // copy as JSON so numbers, booleans and objects keep their types, and deep-copy so the fields stay independent
        JsonNode[] values = doc.getJsonList(fieldPair.getKey()).stream().map(JsonNode::deepCopy).toArray(JsonNode[]::new);
        doc.update(fieldPair.getValue(), updateMode, values);
      }
    }
    return null;
  }
}