package com.kmwllc.lucille.stage;

import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.Iterator;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Adds random Dates to documents given parameters.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>dest (String, Optional) : Field name of field where data is placed. Defaults to "data".</li>
 *   <li>rangeStartDate (String, Optional) : Date string in ISO format (2024-12-18) representing the start of the range for
 *   generating random dates. Defaults to the start of Epoch time, 1970-1-1.</li>
 *   <li>rangeEndDate (String, Optional) : Date string in ISO format (2024-12-18) representing the end of the range for
 *   generating random dates. Defaults to today's date/time.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class AddRandomDate extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .optionalString("dest", "rangeStartDate", "rangeEndDate").build();

  private final String fieldName;
  private final String rangeStartDateString;
  private final String rangeEndDateString;

  private Date rangeStartDate;
  private Date rangeEndDate;

  public AddRandomDate(Config config) {
    super(config);

    this.fieldName = ConfigUtils.getOrDefault(config, "dest", "data");
    this.rangeStartDateString = ConfigUtils.getOrDefault(config, "rangeStartDate", "");
    this.rangeEndDateString = ConfigUtils.getOrDefault(config, "rangeEndDate", "");
  }

  @Override
  public void start() throws StageException {
    rangeStartDate = rangeStartDateString.isEmpty() ? Date.from(Instant.ofEpochMilli(0)) : localDateToDate(LocalDate.parse(rangeStartDateString));
    rangeEndDate = rangeEndDateString.isEmpty() ? Date.from(Instant.now()) : localDateToDate(LocalDate.parse(rangeEndDateString));

    // the end is exclusive, so equal dates leave nothing to pick and would fail every document
    if (!rangeStartDate.before(rangeEndDate)) {
      throw new StageException("The provided rangeStartDate must be before the rangeEndDate.");
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    Date randomDate = Date.from(
        Instant.ofEpochMilli(ThreadLocalRandom.current().nextLong(
        rangeStartDate.getTime(), rangeEndDate.getTime()
    )));

    doc.setField(fieldName, randomDate.toInstant());

    return null;
  }

  private Date localDateToDate(LocalDate ld) {
    return Date.from(
        ld.atStartOfDay().toInstant(ZoneOffset.UTC)
    );
  }
}
