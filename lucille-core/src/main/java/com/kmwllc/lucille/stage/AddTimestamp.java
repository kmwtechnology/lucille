package com.kmwllc.lucille.stage;

import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;

/**
 * Adds a timestamp into a given field.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>dest (String) : The field to place the timestamp into.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class AddTimestamp extends Stage {

  public static final Spec SPEC = SpecBuilder.stage().requiredString("dest").build();

  private final String dest;

  public AddTimestamp(Config config) {
    super(config);
    this.dest = config.getString("dest");
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    Instant now = Instant.now();
    String dateStr = DateTimeFormatter.ISO_INSTANT.format(now);
    doc.setField(dest, dateStr);

    return null;
  }
}
