package com.kmwllc.lucille.stage;

import com.cybozu.labs.langdetect.Detector;
import com.cybozu.labs.langdetect.DetectorFactory;
import com.cybozu.labs.langdetect.Language;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.FileUtils;
import com.kmwllc.lucille.util.StageUtils;
import com.typesafe.config.Config;

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Iterator;
import java.util.List;

/**
 * Detects the language of the text in each supplied source field and outputs the language abbreviation associated with the text to
 * the languageField.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>source (List&lt;String&gt;) : List of source field names.</li>
 *   <li>languageField (String) : The field you want detected languages to be placed into.</li>
 *   <li>languageConfidenceField (String, Optional) : The field you want the confidence value to be placed into. Defaults to "languageConfidence"</li>
 *   <li>minLength (Integer, Optional) : The minimum combined length of the source values. A document with less text is left
 *   unchanged. Defaults to 50.</li>
 *   <li>maxLength (Integer, Optional) : The maximum number of characters used for detection, taken from the start of the
 *   combined source values; the rest is not read. Defaults to 10,000.</li>
 *   <li>minProbability (Double, Optional) : The min probability for a language result to be considered valid. Results below this
 *   threshold will be ignored. Defaults to 0.95.</li>
 *   <li>updateMode (String, Optional) : The methodology by which you want document fields to be updated. See {@link UpdateMode}.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class DetectLanguage extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredList("source", new TypeReference<List<String>>(){})
      .requiredString("languageField")
      .optionalString("languageConfidenceField", "updateMode")
      .optionalNumber("minLength", "maxLength", "minProbability").build();

  private final static String profileResourcesLoc = "profiles";

  private final static String[] profiles = {"af", "ar", "bg", "bn", "cs", "da", "de", "el", "en", "es", "et", "fa",
      "fi", "fr", "gu", "he", "hi", "hr", "hu", "id", "it", "ja", "kn", "ko", "lt", "lv", "mk", "ml", "mr", "ne", "nl",
      "no", "pa", "pl", "pt", "ro", "ru", "sk", "sl", "so", "sq", "sv", "sw", "ta", "te", "th", "tl", "tr", "uk", "ur",
      "vi", "zh-cn", "zh-tw"};

  private final List<String> sourceFields;
  private final String languageField;
  private final String languageConfidenceField;
  private final int minLength;
  private final int maxLength;
  private final double minProbability;
  private final UpdateMode updateMode;

  private Detector detector;

  /**
   * Creates the DetectLanguage stage from the given config.
   * @param config Configuration for the DetectLanguage stage.
   */
  public DetectLanguage(Config config) {
    super(config);

    this.sourceFields = config.getStringList("source");
    this.languageField = config.getString("languageField");
    this.languageConfidenceField = ConfigUtils.getStringOrDefault(config, "languageConfidenceField", "languageConfidence");
    this.minLength = ConfigUtils.getIntOrDefault(config, "minLength", 50);
    this.maxLength = ConfigUtils.getIntOrDefault(config, "maxLength", 10_000);
    this.minProbability = ConfigUtils.getDoubleOrDefault(config, "minProbability", .95);
    this.updateMode = UpdateMode.fromConfig(config);
  }

  private static synchronized void copyResources(File profDir, String profilesPath) throws StageException {
    // If the profiles directory does not exist, try to create it.
    if (!profDir.exists()) {
      if (!profDir.mkdirs()) {
        throw new StageException("Unable to create profiles directory for storing Language Detection profiles.");
      }

      // Copy the profiles from the classpath resources to the local file system.
      try {
        for (String profile : profiles) {
          InputStream profileStream = DetectLanguage.class.getClassLoader()
              .getResourceAsStream(profileResourcesLoc + "/" + profile);
          File profFile = new File(profilesPath + "/" + profile);
          Files.copy(
              profileStream,
              profFile.toPath(),
              StandardCopyOption.REPLACE_EXISTING);
          profileStream.close();
        }
      } catch (Exception e) {
        throw new StageException("Unable to copy profiles from resources to local file system.", e);
      }
    }
  }

  @Override
  public void start() throws StageException {
    StageUtils.validateFieldNumNotZero(sourceFields, "Detect Language");

    if (!DetectorFactory.getLangList().isEmpty()) {
      return;
    }

    String profilesPath = FileUtils.getLucilleHomeDirectory() + "/DetectLanguage/profiles";
    File profileDir = new File(profilesPath);

    copyResources(profileDir, profilesPath);

    // Load the profiles
    try {
      DetectorFactory.loadProfile(profileDir);
    } catch (Exception e) {
      throw new StageException("Unable to load language profiles", e);
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    try {
      detector = DetectorFactory.create();
      detector.setMaxTextLength(maxLength);
    } catch (Exception e) {
      throw new StageException("Unable to create new Language Detector", e);
    }

    // Only the first maxLength characters are copied into the builder. seen counts the full length of every value
    // read, so minLength is checked against the same total as before values were truncated.
    int limit = Math.max(0, maxLength);
    long seen = 0;
    StringBuilder builder = new StringBuilder();
    for (String source : sourceFields) {

      if (!doc.has(source)) {
        continue;
      }

      for (String value : doc.getStringList(source)) {
        // String.valueOf keeps the existing handling of null values, which StringBuilder.append(String) writes as "null"
        String text = String.valueOf(value);
        if (builder.length() < limit) {
          builder.append(text, 0, Math.min(text.length(), limit - builder.length()));
        }
        seen += text.length();

        if (seen > maxLength) {
          break;
        }
      }
    }

    if (seen < minLength) {
      return null;
    }

    try {
      detector.append(builder.toString());
      Language result = detector.getProbabilities().get(0);

      if (result.prob >= minProbability) {
        doc.update(languageField, updateMode, result.lang);
        doc.update(languageConfidenceField, updateMode, Math.floor(result.prob * 100) / 100);

      }
    } catch (Exception e) {
      throw new StageException("Unable to detect language", e);
    }

    return null;
  }
}
