package com.kmwllc.lucille.solr.connector;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.connector.AbstractConnector;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.ConnectorException;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.solr.util.SolrUtils;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigValue;
import com.typesafe.config.ConfigValueType;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.RequestWriter;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.params.CursorMarkParams;
import org.apache.solr.common.util.NamedList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Issues requests to Solr and optionally publishes query results as Documents. Requests should be formatted as JSON strings
 * and may include the <code>{runId}</code> wildcard, which is substituted with the current runId at execution time. To send XML instead of JSON,
 * set useXML to true. As Solr performs more validation on JSON commands than XML, it is recommended you use JSON requests.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>solr (Map, Required) : Connection parameters for Solr; see SolrUtils.SOLR_PARENT_SPEC.</li>
 *   <li>preActions (List&lt;String&gt;, Optional) : Requests to issue before execution; supports the <code>{runId}</code> wildcard.</li>
 *   <li>postActions (List&lt;String&gt;, Optional) : Requests to issue after execution; supports the <code>{runId}</code> wildcard.</li>
 *   <li>solrParams (Map&lt;String, Object&gt;, Optional) : Query parameters to use when a pipeline is configured.</li>
 *   <li>useXml (Boolean, Optional) : Send XML requests instead of JSON. Defaults to false.</li>
 *   <li>idField (String, Optional) : Field to use for document IDs when publishing. Defaults to "id".</li>
 *   <li>lowercaseFields (Boolean, Optional) : Lower-case field names when publishing. Fields whose names differ only in
 *   case then overwrite each other. Defaults to false.</li>
 * </ul>
 * <p> <b>Limitations:</b> Child / nested (block-join) documents are not read. Each Solr result is published as a
 * single flat Document; a parent's children are not returned.
 */
@AutoService(Connector.class)
public class SolrConnector extends AbstractConnector {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final SolrClient client;
  private final GenericSolrRequest request;
  private List<String> replacedPreActions;
  private List<String> replacedPostActions;

  private final List<String> postActions;
  private final List<String> preActions;

  private final Map<String, List<String>> solrParams;
  private final String idField;
  private final String actionFormat;
  private final boolean lowercaseFields;

  public static final Spec SPEC = SpecBuilder.connector()
      .requiredParent("solr", SolrUtils.SOLR_PARENT_SPEC)
      .optionalParent("solrParams", new TypeReference<Map<String, Object>>(){})
      .optionalList("preActions", new TypeReference<List<String>>(){})
      .optionalList("postActions", new TypeReference<List<String>>(){})
      .optionalBoolean("useXml", "lowercaseFields")
      .optionalString("idField").build();

  public SolrConnector(Config config) {
    this(config, SolrUtils.getSolrClient(config));
  }

  public SolrConnector(Config config, SolrClient client) {
    super(config);

    this.client = client;
    this.preActions = ConfigUtils.getOrDefault(config, "preActions", new ArrayList<>());
    this.postActions = ConfigUtils.getOrDefault(config, "postActions", new ArrayList<>());
    this.actionFormat = config.hasPath("useXml") && config.getBoolean("useXml") ? "text/xml" : "text/json";

    this.request = new GenericSolrRequest(SolrRequest.METHOD.POST, "/update");
    this.solrParams = new HashMap<>();

    // These parameters should only be set when a pipeline is also supplied
    Set<Map.Entry<String, ConfigValue>> paramSet =
        config.hasPath("pipeline") && config.hasPath("solrParams") ? config.getConfig("solrParams").entrySet() : new HashSet<>();
    this.idField = ConfigUtils.getOrDefault(config, "idField", Document.ID_FIELD);
    this.lowercaseFields = ConfigUtils.getOrDefault(config, "lowercaseFields", false);
    this.replacedPreActions = new ArrayList<>();
    this.replacedPostActions = new ArrayList<>();

    for (Map.Entry<String, ConfigValue> e : paramSet) {
      Object rawValues = e.getValue().unwrapped();
      if (e.getValue().valueType().equals(ConfigValueType.LIST)) {
        this.solrParams.put(e.getKey(), (List<String>) rawValues);
      } else if (e.getValue().valueType().equals(ConfigValueType.STRING)) {
        this.solrParams.put(e.getKey(), Collections.singletonList((String) rawValues));
      } else if (e.getValue().valueType().equals(ConfigValueType.NUMBER)) {
        this.solrParams.put(e.getKey(), Collections.singletonList(String.valueOf(rawValues)));
      }
    }
  }

  @Override
  public void preExecute(String runId) throws ConnectorException {
    replacedPreActions =
        preActions.stream().map(x -> x.replaceAll("\\{runId\\}", runId)).collect(Collectors.toList());
    executeActions(replacedPreActions);
  }

  @Override
  public void execute(Publisher publisher) throws ConnectorException {
    // FUTURE : Query output mode: Feeding documents or iterating facet buckets and send those
    if (getPipelineName() == null) {
      return;
    }

    SolrQuery q = new SolrQuery();
    for (Map.Entry<String, List<String>> e : solrParams.entrySet()) {
      String[] vals = e.getValue().toArray(new String[0]);
      q.add(e.getKey(), vals);
    }
    q.add("sort", idField + " asc");
    q.set(CursorMarkParams.CURSOR_MARK_PARAM, CursorMarkParams.CURSOR_MARK_START);

    QueryResponse resp;
    try {
      resp = client.query(q);
    } catch (Exception e) {
      throw new ConnectorException("Unable to query Solr.", e);
    }

    long numRead = 0;
    long numSkipped = 0;
    while (true) {
      for (SolrDocument solrDoc : resp.getResults()) {
        numRead++;
        // the unique key may be numeric, or another non-string type
        Object rawId = solrDoc.getFirstValue(idField);
        String sourceId = rawId == null ? null : String.valueOf(rawId);
        if (!Document.isValidId(sourceId)) {
          // without an id the document cannot be told apart from others like it, so skip it and carry on with the next
          numSkipped++;
          log.error("Skipping Solr document {}: its id field \"{}\" is null or blank.", numRead, idField);
          continue;
        }
        String id = createDocId(sourceId);
        Document doc = Document.create(id);

        for (String fieldName : solrDoc.getFieldNames()) {
          // TODO : we might want an option to preserve the id under its original field name
          // TODO : Add configurable field exclude list (not necessarily here)
          // read the field by its own name; only the name it is given on the Document may be lower-cased.
          // Locale.ROOT, so that "ID" becomes "id" in every locale (in Turkish it would become "ıd")
          String docFieldName = lowercaseFields ? fieldName.toLowerCase(Locale.ROOT) : fieldName;
          // reserved names (such as id, or the run_id Lucille indexes) cannot be set on a Document. The check is on the
          // name the field would be given, so "ID" is skipped only when it would become "id"
          if (fieldName.equals(idField) || Document.RESERVED_FIELDS.contains(docFieldName)) {
            continue;
          }

          doc.update(docFieldName, UpdateMode.DEFAULT, toDocumentValues(solrDoc.getFieldValues(fieldName)));
        }

        try {
          publisher.publish(doc);
        } catch (Exception e) {
          throw new ConnectorException("Unable to publish document", e);
        }
      }

      if (q.get(CursorMarkParams.CURSOR_MARK_PARAM).equals(resp.getNextCursorMark())) {
        break;
      }

      q.set(CursorMarkParams.CURSOR_MARK_PARAM, resp.getNextCursorMark());
      try {
        resp = client.query(q);
      } catch (Exception e) {
        throw new ConnectorException("Unable to query Solr", e);
      }
    }

    if (numSkipped > 0) {
      log.warn("Skipped {} of {} Solr documents because their id was null or blank.", numSkipped, numRead);
    }
  }

  @Override
  public void postExecute(String runId) throws ConnectorException {
    replacedPostActions =
        postActions.stream().map(x -> x.replaceAll("\\{runId\\}", runId)).collect(Collectors.toList());
    executeActions(replacedPostActions);
  }

  @Override
  public void close() throws ConnectorException {
    try {
      client.close();
    } catch (Exception e) {
      throw new ConnectorException("Unable to close the Solr Client", e);
    }
  }

  public List<String> getLastExecutedPreActions() {
    return replacedPreActions;
  }

  public List<String> getLastExecutedPostActions() {
    return replacedPostActions;
  }

  // values a Document cannot hold, such as an enum field's EnumFieldValue, keep their string form
  private static Object[] toDocumentValues(Collection<Object> values) {
    return values.stream()
        .map(v -> Document.isSupportedValue(v) ? v : String.valueOf(v))
        .toArray();
  }

  private void executeActions(List<String> actions) throws ConnectorException {
    for (String action : actions) {
      RequestWriter.ContentWriter contentWriter = new RequestWriter.StringPayloadContentWriter(action, actionFormat);
      request.setContentWriter(contentWriter);

      try {
        NamedList<Object> resp = client.request(request);
        log.info("Action \"{}\" complete, response: {}", action, resp.asShallowMap().get("responseHeader"));
      } catch (Exception e) {
        throw new ConnectorException("Failed to perform action: " + action, e);
      }
    }
  }
}
