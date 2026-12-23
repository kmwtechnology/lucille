package com.kmwllc.lucille.server;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import com.kmwllc.lucille.core.Indexer;
import com.kmwllc.lucille.indexer.IndexerFactory;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

/**
 * Packaging sanity check for the lucille-server bundle.
 *
 * <p>lucille-server puts lucille-core, the Admin API and the Solr, OpenSearch and Elasticsearch plugins on a single
 * classpath. Bundling them together can break in ways that no single module's build would catch:
 * <ul>
 *   <li>Each plugin ships its own {@code META-INF/services/com.kmwllc.lucille.core.Indexer}; if these are not merged
 *       correctly, some indexer types silently disappear.</li>
 *   <li>Conflicting transitive dependencies (for example Jetty, between Dropwizard and SolrJ) can make classes fail to
 *       load at runtime.</li>
 * </ul>
 *
 * <p>Indexers are constructed in bypass mode, so no external service is contacted.
 */
public class PackagingTest {

  // indexer.type -> the fully-qualified class it must resolve to on the combined classpath.
  private static final Map<String, String> EXPECTED_TYPES = Map.of(
      "Solr", "com.kmwllc.lucille.solr.indexer.SolrIndexer",
      "OpenSearch", "com.kmwllc.lucille.opensearch.indexer.OpenSearchIndexer",
      "Elasticsearch", "com.kmwllc.lucille.elasticsearch.indexer.ElasticsearchIndexer",
      "Nop", "com.kmwllc.lucille.indexer.NopIndexer");

  @Test
  public void testEveryIndexerTypeResolvesOnCombinedClasspath() throws Exception {
    for (Map.Entry<String, String> entry : EXPECTED_TYPES.entrySet()) {
      Map<String, Object> settings = new HashMap<>();
      settings.put("indexer.type", entry.getKey());
      settings.put("indexer.sendEnabled", false);
      // Minimal backend config so Spec validation passes for the search backends.
      settings.put("indexer.solr.url", "http://localhost:8983/solr");
      settings.put("indexer.opensearch.url", "http://localhost:9200");
      settings.put("indexer.opensearch.index", "test");
      settings.put("indexer.elasticsearch.url", "http://localhost:9200");
      settings.put("indexer.elasticsearch.index", "test");

      Config config = ConfigFactory.parseMap(settings);
      Indexer indexer = IndexerFactory.fromConfig(config, new TestMessenger(), true, "packaging-test");
      assertEquals(entry.getValue(), indexer.getClass().getName());
    }
  }

  // Dropwizard needs jakarta.annotation.Priority; an older opensearch-java transitive would supply the javax package only.
  @Test
  public void testApiClassesLoadAlongsidePlugins() throws Exception {
    assertNotNull(Class.forName("com.kmwllc.lucille.api.APIApplication"));
    assertNotNull(Class.forName("jakarta.annotation.Priority"));
  }
}
