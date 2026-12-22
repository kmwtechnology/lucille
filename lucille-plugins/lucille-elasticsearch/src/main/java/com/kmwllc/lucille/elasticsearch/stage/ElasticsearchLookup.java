package com.kmwllc.lucille.elasticsearch.stage;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.GetResponse;
import co.elastic.clients.transport.endpoints.BooleanResponse;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.elasticsearch.util.ElasticsearchUtils;
import com.kmwllc.lucille.util.StageUtils;
import com.typesafe.config.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.stream.StreamSupport;

/**
 * looks up an existing document in Elasticsearch by its ID and copies specified source fields from the Elasticsearch document into
 * the current Lucille document, writing into destination fields according to a chosen update mode.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>elasticsearch.url (String or List&lt;String&gt;, required) : the Elasticsearch endpoint URL, or a list of endpoint URLs for the same cluster.</li>
 *   <li>elasticsearch.index (String, required) : the name of the index to query.</li>
 *   <li>elasticsearch.acceptInvalidCert (Boolean, optional) : allow self‑signed or invalid SSL certificates.</li>
 *   <li>elasticsearch.useCompression (Boolean, optional) : whether to use compression in the underlying Elasticsearch HTTP client. Defaults to false.</li>
 *   <li>elasticsearch.connectTimeoutMs, elasticsearch.socketTimeoutMs, elasticsearch.connectionTimeToLiveMs (Long, optional) :
 *   connection timeouts and pooled-connection lifetime; see {@link com.kmwllc.lucille.util.HttpClientConfigUtils}.</li>
 *   <li>source (List&lt;String&gt;) : list of field names to fetch from Elasticsearch.</li>
 *   <li>dest (List&lt;String&gt;) : corresponding list of field names into which to write values. Must be the same length as source.
 *   Values keep their JSON types; an array is written as a multi-valued field, and null values are not written.</li>
 *   <li>updateMode (String, optional) : how to merge fetched values into the document. Defaults to OVERWRITE if not specified.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class ElasticsearchLookup extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredParent("elasticsearch", ElasticsearchUtils.ELASTICSEARCH_PARENT_SPEC)
      .requiredList("source", new TypeReference<List<String>>(){})
      .requiredList("dest", new TypeReference<List<String>>(){})
      .optionalString("updateMode").build();

  private static final Logger log = LoggerFactory.getLogger(ElasticsearchLookup.class);

  private ElasticsearchClient client;
  private final String index;

  private final List<String> sourceFields;
  private final List<String> destFields;
  private final UpdateMode updateMode;

  public ElasticsearchLookup(Config config) throws StageException {
    super(config);

    this.index = ElasticsearchUtils.getElasticsearchIndex(config);

    this.sourceFields = config.getStringList("source");
    this.destFields = config.getStringList("dest");
    this.updateMode = UpdateMode.fromConfig(config);
  }

  @Override
  public void start() throws StageException {
    StageUtils.validateFieldNumsEqual(sourceFields, destFields, "Elasticsearch Lookup");
    try {
      client = ElasticsearchUtils.getElasticsearchOfficialClient(config);
    } catch (Exception e) {
      throw new StageException("Couldn't create ElasticsearchClient", e);
    }
    if (client == null) {
      throw new StageException("Client was not created.");
    }
    BooleanResponse response;
    try {
      response = client.ping();
    } catch (Exception e) {
      throw new StageException("Couldn't ping elasticsearch", e);
    }
    if (response == null || !response.value()) {
      throw new StageException("Non true response when pinging Elasticsearch: " + response);
    }
  }

  @Override
  public void stop() throws StageException {
    if (client != null && client._transport() != null) {
      try {
        client._transport().close();
      } catch (Exception e) {
        log.error("Error closing ElasticsearchClient", e);
      }
    }
    client = null;
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    try {
      GetResponse<ObjectNode> response = client.get(g -> g
              .index(index)
              .id(doc.getId()),
          ObjectNode.class);

      if (response.found()) {
        ObjectNode json = response.source();
        for (int i = 0; i < sourceFields.size(); i++) {
          JsonNode node = json.get(sourceFields.get(i));
          if (node == null || node.isNull()) {
            continue;
          }
          // write the JSON itself so types are kept; an array becomes a multi-valued field
          JsonNode[] values = node.isArray()
              ? StreamSupport.stream(node.spliterator(), false).filter(v -> !v.isNull()).toArray(JsonNode[]::new)
              : new JsonNode[] {node};
          doc.update(destFields.get(i), updateMode, values);
        }
      }
      return null;
    } catch (IOException e) {
      throw new StageException(String.format("Error looking up fields in elasticsearch for doc id: %s", doc.getId()), e);
    }
  }
}
