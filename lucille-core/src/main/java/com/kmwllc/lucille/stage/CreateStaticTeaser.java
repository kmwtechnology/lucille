package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.StageUtils;
import com.typesafe.config.Config;

import java.util.Iterator;
import java.util.List;

/**
 * Create teasers of a given length from the given source fields. If the character limit is reached in
 * the middle of a word, the teaser is cut back to the end of the previous word.
 * <br> <b>NOTE:</b> If a given field is multivalued, this Stage will only operate on the first value.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>source (List&lt;String&gt;) : list of source field names.</li>
 *   <li>dest (List&lt;String&gt;) : list of destination field names. You can either supply the same number of source and destination
 *   fields for a 1-1 mapping of results or supply one destination field for all the source fields to be mapped into.</li>
 *   <li>maxLength (Integer) : The maximum number of characters to include in the extracted teaser.</li>
 *   <li>updateMode (String, Optional) : Determines how writing will be handling if the destination field is already populated. Can be
 *   'overwrite', 'append' or 'skip'. Defaults to 'overwrite'.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class CreateStaticTeaser extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredList("source", new TypeReference<List<String>>(){})
      .requiredList("dest", new TypeReference<List<String>>(){})
      .requiredNumber("maxLength")
      .optionalString("updateMode").build();

  private final List<String> sourceFields;
  private final List<String> destFields;
  private final int maxLength;
  private final UpdateMode updateMode;

  public CreateStaticTeaser(Config config) {
    super(config);

    this.sourceFields = config.getStringList("source");
    this.destFields = config.getStringList("dest");
    this.maxLength = config.getInt("maxLength");
    this.updateMode = UpdateMode.fromConfig(config);
  }

  @Override
  public void start() throws StageException {
    StageUtils.validateFieldNumNotZero(sourceFields, "Create Static Teaser");
    StageUtils.validateFieldNumNotZero(destFields, "Create Static Teaser");
    StageUtils.validateFieldNumsSeveralToOne(sourceFields, destFields, "Create Static Teaser");
    if (maxLength < 1) {
      throw new StageException("Max length is less than 1 for Static Teaser Stage");
    }
  }

  // NOTE : If a given field is multivalued, this Stage will only operate on the first value
  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    for (int i = 0; i < sourceFields.size(); i++) {
      String source = sourceFields.get(i);
      String dest = destFields.size() == 1 ? destFields.get(0) : destFields.get(i);

      String fullText = doc.getString(source);
      if (fullText == null) {
        continue;
      }

      // If this field value fits within the max length, put the whole String in the destination field
      if (fullText.length() <= maxLength) {
        doc.update(dest, updateMode, fullText.trim());
        continue;
      }

      // start at the first character past the limit: if it is a delimiter, the text before it ends on a whole word
      int pointer = maxLength;
      String delims = " .?!,";
      // While we are in the middle of a word, move the pointer back
      while (pointer > 0 && !delims.contains("" + fullText.charAt(pointer))) {
        pointer--;
      }

      // If this is a continuous String of word characters, truncate it to the maxLength
      if (pointer == 0) {
        doc.update(dest, updateMode, fullText.substring(0, maxLength));
      } else {
        doc.update(dest, updateMode, fullText.substring(0, pointer).trim());
      }
    }

    return null;
  }
}
