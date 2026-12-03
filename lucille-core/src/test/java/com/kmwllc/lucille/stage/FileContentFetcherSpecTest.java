package com.kmwllc.lucille.stage;

import static org.junit.Assert.assertThrows;

import com.kmwllc.lucille.core.spec.Spec;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.util.Map;
import org.junit.Test;

public class FileContentFetcherSpecTest {

  // the spec only checks the name, so the class does not have to exist for these tests
  private static final String FETCHER = "com.example.CustomFetcher";

  @Test
  public void testStagesThatUseFileContentFetcherAcceptFetcherClass() {
    Config applyFileHandlers = ConfigFactory.parseMap(
        Map.of("fileHandlers", Map.of("csv", Map.of()), "fetcherClass", FETCHER));
    Spec.of(ApplyFileHandlers.class).validate(applyFileHandlers, "ApplyFileHandlers");

    Config fetchFileContent = ConfigFactory.parseMap(Map.of("fetcherClass", FETCHER));
    Spec.of(FetchFileContent.class).validate(fetchFileContent, "FetchFileContent");

    Config extractEntities = ConfigFactory.parseMap(Map.of(
        "dictionaries", java.util.List.of("dict.csv"),
        "source", java.util.List.of("title"),
        "dest", java.util.List.of("entities"),
        "fetcherClass", FETCHER));
    Spec.of(ExtractEntities.class).validate(extractEntities, "ExtractEntities");

    Config dictionaryLookup = ConfigFactory.parseMap(Map.of(
        "source", java.util.List.of("title"),
        "dest", java.util.List.of("matches"),
        "dictionaryPath", "dict.csv",
        "fetcherClass", FETCHER));
    Spec.of(DictionaryLookup.class).validate(dictionaryLookup, "DictionaryLookup");
  }

  @Test
  public void testUndeclaredPropertyIsStillRejected() {
    // accepting fetcherClass does not turn off the check for other properties
    Config config = ConfigFactory.parseMap(Map.of("fetcherClass", FETCHER, "notAProperty", "x"));
    assertThrows(IllegalArgumentException.class, () -> Spec.of(FetchFileContent.class).validate(config, "FetchFileContent"));
  }
}
