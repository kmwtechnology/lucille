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
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
 *   <li>readChildrenAsNested (Boolean, Optional) : Read nested (block-join) child documents into Lucille children; see below.
 *   Defaults to false.</li>
 *   <li>parentFilter (String, Optional) : With readChildrenAsNested, the filter query that selects parent documents. Defaults
 *   to <code>-_nest_path_:*</code>, which needs a schema with the <code>_nest_path_</code> field.</li>
 *   <li>childLimit (Integer, Optional) : With readChildrenAsNested, the most children returned for each parent. Defaults to
 *   -1, no limit. (Solr's own default is 10.)</li>
 * </ul>
 * <p><b>Nested documents:</b> when readChildrenAsNested is true, the query is restricted to parent documents with
 * parentFilter, and <code>[child]</code> is added to <code>fl</code> (after <code>*</code> when no fl is set). Each
 * parent's children are read into Lucille children, recursively, so grandchildren are kept. Children are not also
 * published as top-level Documents. Solr's <code>_root_</code>, <code>_nest_path_</code> and
 * <code>_nest_parent_</code> fields are not copied onto Documents.
 * <ul>
 *   <li>A set fl must contain <code>*</code>, or the connector will not start. Solr applies the top-level fl to
 *   children too: from a narrower fl it drops the child labels (e.g. "items"), so no children come back. To use a
 *   narrower fl, give your own <code>[child]</code> in fl; fl must then name the child labels and every child field
 *   wanted, including idField.</li>
 *   <li>Child labels are not kept. Solr groups children under field names (e.g. "items", "notes"); Lucille holds all of
 *   a parent's children in one unnamed list, so the field name each child came from is lost.</li>
 *   <li>Children get the same treatment as parents: idField, docIdPrefix, lowercaseFields and reserved names apply. A
 *   child whose id is null or blank is skipped, with its own children; its parent is still published.</li>
 *   <li>If fl already contains <code>[child]</code>, it is left as given, so it may set its own childFilter, fl or
 *   limit; childLimit is then ignored. Its fl, if set, must contain idField or <code>*</code>, or the connector will
 *   not start. Schemas without <code>_nest_path_</code> need both parentFilter and a
 *   <code>[child parentFilter=...]</code> in fl.</li>
 *   <li>On a schema with <code>_nest_path_</code>, Solr returns only labelled children. Anonymous children, such as
 *   the SolrIndexer writes, have no <code>_nest_path_</code>: they are not returned under their parent, and the default
 *   parentFilter lets them through as top-level Documents. A parentFilter that only parents match keeps them out, but
 *   they are still not read as children.</li>
 *   <li>When written back to Solr with the SolrIndexer, children are sent as anonymous child documents and only one
 *   level deep; grandchildren are not sent. So a collection with <code>_nest_path_</code> that the SolrIndexer
 *   wrote children to cannot have those children read back.</li>
 * </ul>
 * <p>When readChildrenAsNested is false, child documents returned by a <code>[child]</code> in solrParams are not read
 * as children: each is kept as its string form under its label, and anonymous children are dropped.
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
  private final boolean readChildrenAsNested;
  private final String parentFilter;
  private final int childLimit;

  // fields Solr uses to track nesting, not copied onto Documents when readChildrenAsNested is set
  private static final Set<String> NEST_FIELDS = Set.of("_root_", "_nest_path_", "_nest_parent_");
  private static final String DEFAULT_PARENT_FILTER = "-_nest_path_:*";
  private static final Pattern CHILD_TRANSFORMER = Pattern.compile("\\[child([^\\]]*)\\]");
  // fl inside [child ...]: quoted, or up to the next space
  private static final Pattern CHILD_FL = Pattern.compile("\\bfl=(?:'([^']*)'|\"([^\"]*)\"|(\\S+))");
  private static final Pattern FL_SEPARATOR = Pattern.compile("[,\\s]+");

  public static final Spec SPEC = SpecBuilder.connector()
      .requiredParent("solr", SolrUtils.SOLR_PARENT_SPEC)
      .optionalParent("solrParams", new TypeReference<Map<String, Object>>(){})
      .optionalList("preActions", new TypeReference<List<String>>(){})
      .optionalList("postActions", new TypeReference<List<String>>(){})
      .optionalBoolean("useXml", "lowercaseFields", "readChildrenAsNested")
      .optionalNumber("childLimit")
      .optionalString("idField", "parentFilter").build();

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
    this.readChildrenAsNested = ConfigUtils.getOrDefault(config, "readChildrenAsNested", false);
    this.parentFilter = ConfigUtils.getOrDefault(config, "parentFilter", DEFAULT_PARENT_FILTER);
    this.childLimit = config.hasPath("childLimit") ? toChildLimit(config.getNumber("childLimit")) : -1;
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

    if (readChildrenAsNested) {
      checkFlForChildren(solrParams.get("fl"));
    }
  }

  // Solr returns no children for a fl without * (it drops the labels they sit under), and children with no id for a
  // [child fl=...] without the id field; both would publish parents with no children, so fail here instead
  private void checkFlForChildren(List<String> fl) {
    if (fl == null || fl.isEmpty()) {
      return;
    }
    List<String> childTransformers = new ArrayList<>();
    for (String entry : fl) {
      Matcher m = CHILD_TRANSFORMER.matcher(entry);
      while (m.find()) {
        childTransformers.add(m.group(1));
      }
    }

    if (childTransformers.isEmpty()) {
      if (fl.stream().flatMap(FL_SEPARATOR::splitAsStream).noneMatch("*"::equals)) {
        throw new IllegalArgumentException("With readChildrenAsNested, solrParams.fl must contain \"*\", or Solr returns "
            + "no children. To use a narrower fl, give your own [child] in it and name the child labels and child fields. fl: "
            + fl);
      }
      return;
    }

    for (String params : childTransformers) {
      Matcher m = CHILD_FL.matcher(params);
      if (!m.find()) {
        continue;
      }
      String childFl = m.group(1) != null ? m.group(1) : m.group(2) != null ? m.group(2) : m.group(3);
      if (FL_SEPARATOR.splitAsStream(childFl).noneMatch(f -> f.equals("*") || f.equals(idField))) {
        throw new IllegalArgumentException("With readChildrenAsNested, the fl of [child" + params + "] must contain \""
            + idField + "\" or \"*\", or every child is skipped for having no id.");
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
    if (readChildrenAsNested) {
      addChildParams(q);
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
    SkipCounter childSkips = new SkipCounter();
    while (true) {
      for (SolrDocument solrDoc : resp.getResults()) {
        numRead++;
        String sourceId = sourceId(solrDoc);
        if (!Document.isValidId(sourceId)) {
          // without an id the document cannot be told apart from others like it, so skip it and carry on with the next
          numSkipped++;
          log.error("Skipping Solr document {}: its id field \"{}\" is null or blank.", numRead, idField);
          continue;
        }
        Document doc = toDocument(solrDoc, sourceId, childSkips);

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
    if (childSkips.count > 0) {
      log.warn("Skipped {} Solr child documents, with their own children, because their id was null or blank.",
          childSkips.count);
    }
  }

  // restricts the query to parents and asks for their children, keeping any [child] the user gave in fl
  private void addChildParams(SolrQuery q) {
    q.addFilterQuery(parentFilter);
    String[] fl = q.getParams("fl");
    if (fl != null && Arrays.stream(fl).anyMatch(f -> f.contains("[child"))) {
      return;
    }
    if (fl == null || fl.length == 0) {
      q.add("fl", "*");
    }
    q.add("fl", "[child limit=" + childLimit + "]");
  }

  // -1 (no limit) or a whole number of at least 1; 0 would silently drop every child
  private static int toChildLimit(Number value) {
    if (value.doubleValue() != value.intValue() || (value.intValue() != -1 && value.intValue() < 1)) {
      throw new IllegalArgumentException("childLimit must be -1 (no limit) or a whole number of at least 1, but was " + value);
    }
    return value.intValue();
  }

  // the unique key may be numeric, or another non-string type
  private String sourceId(SolrDocument solrDoc) {
    Object rawId = solrDoc.getFirstValue(idField);
    return rawId == null ? null : String.valueOf(rawId);
  }

  // builds the Document for a Solr document with a valid id, with its children (and theirs) attached
  private Document toDocument(SolrDocument solrDoc, String sourceId, SkipCounter childSkips) {
    Document doc = Document.create(createDocId(sourceId));
    List<SolrDocument> children = new ArrayList<>();

    for (String fieldName : solrDoc.getFieldNames()) {
      // TODO : we might want an option to preserve the id under its original field name
      // TODO : Add configurable field exclude list (not necessarily here)
      // read the field by its own name; only the name it is given on the Document may be lower-cased.
      // Locale.ROOT, so that "ID" becomes "id" in every locale (in Turkish it would become "ıd")
      String docFieldName = lowercaseFields ? fieldName.toLowerCase(Locale.ROOT) : fieldName;
      // reserved names (such as id, or the run_id Lucille indexes) cannot be set on a Document. The check is on the
      // name the field would be given, so "ID" is skipped only when it would become "id"
      if (fieldName.equals(idField) || Document.RESERVED_FIELDS.contains(docFieldName)
          || (readChildrenAsNested && NEST_FIELDS.contains(fieldName))) {
        continue;
      }

      // labelled children ([child] on a nested schema) arrive as SolrDocument values of the field they are nested
      // under. They become children; the label is not kept
      List<Object> values = new ArrayList<>();
      for (Object value : solrDoc.getFieldValues(fieldName)) {
        if (readChildrenAsNested && value instanceof SolrDocument child) {
          children.add(child);
        } else {
          values.add(value);
        }
      }
      if (!values.isEmpty()) {
        doc.update(docFieldName, UpdateMode.DEFAULT, toDocumentValues(values));
      }
    }

    // anonymous children (no _nest_path_ in the schema)
    if (readChildrenAsNested && solrDoc.hasChildDocuments()) {
      children.addAll(solrDoc.getChildDocuments());
    }

    for (SolrDocument solrChild : children) {
      String childSourceId = sourceId(solrChild);
      if (!Document.isValidId(childSourceId)) {
        childSkips.count++;
        log.error("Skipping a child document of Document {}: its id field \"{}\" is null or blank.",
            doc.getId(), idField);
        continue;
      }
      // the child is built in full before it is added, as addChild may keep the child's own data
      doc.addChild(toDocument(solrChild, childSourceId, childSkips));
    }

    return doc;
  }

  private static class SkipCounter {
    long count;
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
