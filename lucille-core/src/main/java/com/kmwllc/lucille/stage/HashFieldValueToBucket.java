package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import java.util.Iterator;
import java.util.List;

import org.apache.commons.lang3.StringUtils;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.typesafe.config.Config;

/**
 * This stage will use the java object hash code modulus the number of buckets as specified in the buckets parameter, 
 * the resulting label will be placed in the dest field.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>source (String, Required) : Field whose value (first value if multi-valued) is hashed; use "id" to hash the document id.
 *   Documents without the field, or with a null value, are left unchanged.</li>
 *   <li>dest (String, Required) : Field that will contain the hash bucket label.</li>
 *   <li>buckets (List of String, Required) : list of buckets for the hash function.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class HashFieldValueToBucket extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredString("source", "dest")
      .requiredList("buckets", new TypeReference<List<String>>(){}).build();

  private final String source;
  private final List<String> buckets;
  private final String destField;
  private final int numBuckets;

  public HashFieldValueToBucket(Config config) throws StageException {
    super(config);
    this.source = config.getString("source");
    this.buckets = config.getStringList("buckets");
    this.destField = config.getString("dest");
    this.numBuckets = buckets.size();
    if (buckets.isEmpty()) {
      throw new StageException("There must be at least one bucket defined in the buckets parameter.");
    }
    if (StringUtils.isEmpty(source)) {
      throw new StageException("source must not be null or empty");
    }
    if (StringUtils.isEmpty(destField)) {
      throw new StageException("dest field name must not be null or empty");
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    // "id" is the document id; any other field is read as a string (first value of a multi-valued field)
    String value = Document.ID_FIELD.equals(source) ? doc.getId() : doc.getString(source);
    if (value == null) {
      return null;
    }
    int hashIndex = Math.abs(value.hashCode() % numBuckets);
    doc.setField(destField, buckets.get(hashIndex));
    return null;
  }

}