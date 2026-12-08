package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;


import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import org.apache.commons.text.StringSubstitutor;

/**
 * Replaces wildcards in a given format String with the value for the given field. To declare a wildcard,
 * surround the name of the field with '{}'. EX: "{city}, {state}, {country}" -&gt; "Boston, MA, USA".
 * <br> <b>NOTE:</b> If a given field is multivalued, this Stage will substitute the first value for every wildcard.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>dest (String) : Destination field. This Stage only supports supplying a single destination field.</li>
 *   <li>formatString (String) : The format String, which will have field values substituted into its placeholders.</li>
 *   <li>defaultInputs (Map&lt;String, String&gt;, Optional) : Mapping of input fields to a default value. You do not have to supply a
 *   default for every input field. If a default is not provided, the default behavior will be to leave the wildcard for the field in
 *   place. Defaults to an empty Map.</li>
 *   <li>updateMode (String, Optional) : Determines how writing will be handling if the destination field is already populated. Can be
 *   'overwrite', 'append' or 'skip'. Defaults to 'overwrite'.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class Concatenate extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredString("dest", "formatString")
      .optionalString("updateMode")
      .optionalParent("defaultInputs", new TypeReference<Map<String, String>>(){}).build();

  private final String destField;
  private final String formatStr;
  private final Map<String, Object> defaultInputs;
  private final UpdateMode updateMode;

  private final List<String> fields;

  public Concatenate(Config config) {
    super(config);

    this.destField = config.getString("dest");
    this.formatStr = config.getString("formatString");
    this.defaultInputs = config.hasPath("defaultInputs") ?
        config.getConfig("defaultInputs").root().unwrapped() : new HashMap<>();
    // defaultInputs = set.stream().collect(Collectors.toMap(Entry::getKey, Entry::getValue));
    this.updateMode = UpdateMode.fromConfig(config);
    this.fields = new ArrayList<>();
  }

  @Override
  public void start() throws StageException {
    Scanner scan = new Scanner(formatStr);
    for (String s; (s = scan.findWithinHorizon("(?<=\\{).*?(?=})", 0)) != null; ) {
      fields.add(s);
    }
  }

  // NOTE : If a given field is multivalued, this Stage will only operate on the first value
  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    Map<String, String> replacements = new HashMap<>();
    for (String source : fields) {
      // null for a missing field, a JSON null, or an empty array
      String value = doc.getString(source);
      if (value == null) {
        if (defaultInputs.containsKey(source)) {
          value = (String) defaultInputs.get(source);
        } else {
          continue;
        }
      }

      // For each source field, add the field name and first value to our replacement map
      replacements.put(source, value);
    }

    // TODO : Consider making Document a Map
    // Substitute all of the {field} formatters in the string with the field value. Values are inserted as-is, without
    // expanding any {x} inside them, and '$' is not an escape, so "${price}" gives "$9.99" rather than "{price}".
    StringSubstitutor sub = new StringSubstitutor(replacements, "{", "}", '\0');
    sub.setDisableSubstitutionInValues(true);
    doc.update(destField, updateMode, sub.replace(formatStr));

    return null;
  }
}
