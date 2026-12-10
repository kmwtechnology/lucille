package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.util.StageUtils;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Removes leading and trailing whitespace from every value in a given list of fields.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>fields (List&lt;String&gt;) : The list of fields to trim whitespace from.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class TrimWhitespace extends Stage {

  public static final Spec SPEC = SpecBuilder.stage().requiredList("fields", new TypeReference<List<String>>(){}).build();

  private final List<String> fields;

  public TrimWhitespace(Config config) {
    super(config);
    this.fields = config.getStringList("fields");
  }

  @Override
  public void start() throws StageException {
    if (fields.isEmpty()) {
      throw new StageException("Must supply at least one field to trim whitespace from.");
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    for (String field : fields) {
      List<String> values = StageUtils.getNonNullStrings(doc, field);
      if (values.isEmpty()) {
        continue;
      }

      List<String> trimmed = new ArrayList<>();
      for (String value : values) {
        trimmed.add(value.trim());
      }

      doc.update(field, UpdateMode.OVERWRITE, trimmed.toArray(new String[0]));
    }

    return null;
  }
}
