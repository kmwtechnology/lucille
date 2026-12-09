---
title: Solr Connector
weight: 3
date: 2025-06-09
description: A Connector that queries Solr and publishes each result document into a Lucille pipeline. Supports pre/post actions for setup and cleanup.
---

[Source Code](https://github.com/kmwtechnology/lucille/blob/main/lucille-plugins/lucille-solr/src/main/java/com/kmwllc/lucille/solr/connector/SolrConnector.java)

`com.kmwllc.lucille.solr.connector.SolrConnector`

The connector is in the `lucille-solr` plugin, which must be on the classpath (it is included in `lucille-all` and the `kmwtechnology/lucille-all` image).

**Maven dependency:**
```xml
<dependency>
  <groupId>com.kmwllc</groupId>
  <artifactId>lucille-solr</artifactId>
  <version>${lucille.version}</version>
</dependency>
```

The `SolrConnector` sends optional update requests to Solr before and after a run (`preActions` and `postActions`). When the connector has a `pipeline`, it also queries Solr and publishes each result as a Lucille Document. It is useful for cross-index enrichment pipelines, for example reading documents from one Solr collection, enriching them, and indexing them into a different collection or backend. Without a `pipeline`, no query is run and only the actions are sent.

Internally, the connector uses cursor-based pagination (`cursorMark`) to iterate through large result sets without loading the full result into memory. Results are sorted by `idField` ascending (required for cursor pagination).

## Basic Configuration

```hocon
connectors: [
  {
    name: "solr-source"
    class: "com.kmwllc.lucille.solr.connector.SolrConnector"
    pipeline: "my-pipeline"

    solr {
      url: ["http://localhost:8983/solr"]
      useCloudClient: true
      defaultCollection: "source-collection"
    }

    solrParams {
      q: "*:*"
      fl: "id,title,body,author"
      fq: "status:active"
      rows: 100
    }

    idField: "id"
  }
]
```

## Configuration Parameters

| Parameter | Type | Required | Description |
|---|---|---|---|
| `solr` | Object | Yes | Solr connection parameters (see below). |
| `solrParams` | Map\<String, Object\> | No | Solr query parameters, used when `pipeline` is set and ignored otherwise. If omitted, the query carries only the connector's own `sort` and `cursorMark`. String, number, and list-of-string values are passed to the query; a list containing non-strings fails when the query is built, and other value types (such as booleans) are ignored. |
| `idField` | String | No | Solr field whose value becomes the Lucille Document ID, and the cursor sort field, so it must be the collection's `uniqueKey` field. When there is no `pipeline` it is not used. Default: `id`. |
| `preActions` | List\<String\> | No | Solr update requests to send before the query (see below). |
| `postActions` | List\<String\> | No | Solr update requests to send after the query (see below). |
| `useXml` | Boolean | No | If `true`, sends action requests as XML instead of JSON. Default: `false`. |
| `lowercaseFields` | Boolean | No | If `true`, lowercases each field name before setting it on the Document (see [Document Fields](#document-fields)). Default: `false`. |
| `readChildrenAsNested` | Boolean | No | If `true`, reads nested (block-join) child documents into Lucille children (see [Nested Documents](#nested-documents)). A set `solrParams.fl` must then contain `*`, unless it has its own `[child]`. Default: `false`. |
| `parentFilter` | String | No | With `readChildrenAsNested`, the filter query that selects parent documents. Default: `-_nest_path_:*`, which needs a schema with the `_nest_path_` field. |
| `childLimit` | Integer | No | With `readChildrenAsNested`, the most children returned for each parent. Default: `-1` (no limit). Solr's own default is 10. |

### `solr` Connection Parameters

| Parameter | Type | Required | Description |
|---|---|---|---|
| `url` | String or List\<String\> | No | Solr URL(s). Required unless `useCloudClient` is `true` and `zkHosts` is set; omitting it otherwise fails at startup. With `useCloudClient: false`, give a single URL; it is the client's base URL. With `useCloudClient: true`, used only when `zkHosts` is not set. |
| `useCloudClient` | Boolean | No | Use `CloudHttp2SolrClient` (SolrCloud). Default: `false`. |
| `defaultCollection` | String | No | Collection (or, on a single node, core) that the query and all actions are sent to. Set it unless `url` names the core. |
| `zkHosts` | List\<String\> | No | ZooKeeper hosts for the SolrCloud client. When set, used instead of `url` to connect. |
| `zkChroot` | String | No | ZooKeeper chroot path (e.g., `/solr`). Only used with `zkHosts`. |
| `userName` | String | No | Basic auth username. Must be set together with `password`; if only one is set, an error is logged and no authentication is used. |
| `password` | String | No | Basic auth password. |
| `acceptInvalidCert` | Boolean | No | If `true`, the client trusts any TLS certificate and skips the host name check. For test setups only. A client certificate in `javax.net.ssl.keyStore` is then not sent; to use one, trust the Solr certificate through `javax.net.ssl.trustStore` instead. Default: `false`. |
| `javax.net.ssl.keyStore` | String | No | Sets the JVM system property of the same name when the client is created, unless it is already set. |
| `javax.net.ssl.keyStorePassword` | String | No | Same as `javax.net.ssl.keyStore`. |
| `javax.net.ssl.trustStore` | String | No | Same as `javax.net.ssl.keyStore`. |
| `javax.net.ssl.trustStorePassword` | String | No | Same as `javax.net.ssl.keyStore`. |

## Document Fields

Each Solr result becomes a Document whose ID is `docIdPrefix` (if set) followed by the value of `idField`. Every other returned field is copied with its type, under its Solr name. A result whose `idField` value is missing or blank is skipped and logged, and the number of skipped results is logged at the end. The `idField` field is not copied, and neither are fields named after Lucille's reserved fields (`id`, `run_id`, `___children`, `___dropped`, `___skipped`). These names are case-sensitive, so a field such as `ID` or `RUN_ID` is copied as an ordinary field. Nested child documents are read only as described in [Nested Documents](#nested-documents).

With `lowercaseFields: true`, each field name is lowercased before it is set on the Document, and the reserved-field check applies to the lowercased name. A field such as `ID` then becomes `id` and is not copied. Fields whose names differ only in case end up with the same name, and the last one overwrites the others.

Solr returns `_version_` with every document. Remove it with a `DeleteFields` stage before indexing the documents into Solr, or Solr rejects each one with a 409 version conflict. With `readChildrenAsNested`, children carry `_version_` too; `DeleteFields` removes it only from the parent, and that is enough, as Solr checks the version only on the parent of a nested block.

## Nested Documents

With `readChildrenAsNested: true`, each parent's nested child documents are read into Lucille children, so a parent comes out of Solr with its children attached instead of losing them. The connector changes the query in two ways:

- It adds `parentFilter` as a filter query, so only parents are returned at the top level. Without it, children also match the query and would be published as separate Documents.
- It adds `[child limit={childLimit}]` to `fl` (after `*` when `fl` is not set), so Solr returns each parent's children with it.

If you set `fl`, it must contain `*`, or the connector will not start (see `fl` below).

```hocon
connectors: [
  {
    name: "solr-source"
    class: "com.kmwllc.lucille.solr.connector.SolrConnector"
    pipeline: "my-pipeline"
    solr {
      url: ["http://localhost:8983/solr"]
      defaultCollection: "orders"
    }
    readChildrenAsNested: true
    solrParams {
      q: "*:*"
    }
  }
]
```

An order indexed with two line items under `items` is published as one Document, `order1`, with children `item1` and `item2`. Grandchildren are read too, as children of their child.

Children are read like parents: `idField`, `docIdPrefix`, `lowercaseFields` and the reserved-field rules all apply. A child whose `idField` value is missing or blank is skipped and logged, along with its own children; its parent is still published. With `readChildrenAsNested`, Solr's `_root_`, `_nest_path_` and `_nest_parent_` fields are not copied; without it, any that Solr returns are copied like other fields.

Things to know:

- **Child labels are not kept.** Solr groups children under field names (for example `items` and `notes`). A Lucille Document holds all its children in one unnamed list, so the name each child came from is lost.
- **`fl` must contain `*`.** Solr applies the top-level `fl` to children as well as parents. A narrower `fl`, such as `id,title`, drops the field names the children sit under, so no children come back. The connector therefore will not start with a set `fl` that lacks `*`, unless `fl` has your own `[child]` (next item).
- **Your own `[child]` is kept.** If `fl` already contains `[child ...]`, it is left as given, so it can set its own `childFilter`, `fl` or `limit`; `childLimit` is then ignored. Its `fl`, if set, must contain `idField` or `*`, or the connector will not start, since every child would be skipped for having no ID. With your own `[child]`, the top-level `fl` may be narrower than `*`, but it must name the child field names and every child field you want, including `idField`. For example, `fl: ["id,customer,items,sku", "[child fl=id,sku]"]` returns parents with `id` and `customer`, and children under `items` with `id` and `sku`.
- **Without `readChildrenAsNested`,** children are not read, even if `fl` has a `[child]`. A child that Solr returns under a field name is copied as its string form, like any other value Lucille cannot hold, and anonymous children are dropped.
- **Schemas without `_nest_path_`** need a `parentFilter` that only parents match (for example `doc_type:order`), and a `[child parentFilter=doc_type:order]` in `fl`.
- **Anonymous children on a nested schema cannot be read.** On a schema with `_nest_path_`, Solr returns only children indexed under a field name. Children indexed without one, as the Solr Indexer writes them, are not returned with their parent, and the default `parentFilter` lets them through as separate top-level Documents.
- **Reading back what Lucille wrote.** The Solr Indexer sends a Document's children as anonymous child documents, one level deep. So Solr → Lucille → Solr works, but the children cannot then be read back from that second collection with this connector if its schema has `_nest_path_`, and grandchildren are not sent at all.

## Query Parameters (`solrParams`)

The `solrParams` block accepts any standard Solr query parameters:

```hocon
solrParams {
  q: "status:active AND type:article"
  fl: "id,title,body,published_date"
  fq: ["category:news", "language:en"]
  rows: 500
}
```

Common parameters:
- `q`: query string
- `fl`: field list (fields to return; omit for all fields)
- `fq`: filter query (can be a single string or a list for multiple filters)
- `rows`: page size for cursor pagination (if omitted, Solr's default is used)

Do not set `sort` or `cursorMark`: `cursorMark` is overwritten, and a `sort` value is sent in addition to the connector's own, which can break cursor pagination.

The connector always adds `sort={idField} asc` (required for cursor pagination) and manages `cursorMark` internally.

## Pre and Post Actions

`preActions` and `postActions` are lists of Solr update requests sent before and after the main query, respectively. They support the `{runId}` placeholder, which is replaced with the current run's UUID at execution time.

The request format is controlled by `useXml`:
- `useXml: false` (default): requests are JSON strings
- `useXml: true`: requests are XML strings

**Example: Add a marker document before reading, delete it after**

```hocon
connectors: [
  {
    name: "solr-source"
    class: "com.kmwllc.lucille.solr.connector.SolrConnector"
    pipeline: "process-pipeline"

    solr {
      url: ["http://localhost:8983/solr"]
      useCloudClient: true
      defaultCollection: "my-collection"
    }

    idField: "id"

    # JSON update: add a marker document carrying the run ID before reading
    preActions: [
      "{\"add\":{\"doc\":{\"id\":\"marker\",\"run_id\":\"{runId}\"}}}"
    ]

    # JSON update: delete documents carrying the run ID after the run
    postActions: [
      "{\"delete\":{\"query\":\"run_id:{runId}\"}}"
    ]

    solrParams {
      q: "status:active"
      fl: "id,title,body"
    }
  }
]
```

`preActions` are sent in the connector's `preExecute` step and `postActions` in `postExecute`. `postActions` run only if `preActions` and the main query both succeed. If an action request fails, the run fails.

## Cursor-Based Pagination

The connector iterates through results using Solr's `cursorMark` mechanism, which avoids deep pagination performance issues. This requires:

1. Documents to be sorted by the collection's `uniqueKey` field, so `idField` must be that field.
2. The `idField` to hold a single value in each document.

For large collections, tune `rows` in `solrParams` to balance memory use and round-trip count.
