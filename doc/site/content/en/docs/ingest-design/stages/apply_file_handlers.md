---
title: ApplyFileHandlers
weight: 100
date: 2025-06-09
description: Applies FileHandlers to a file referenced by a document, generating child documents for each extracted record.
---

`com.kmwllc.lucille.stage.ApplyFileHandlers`

Applies FileHandlers to the file referenced by `filePathField`, generating a child document for each record the handler extracts (for example, each CSV row or JSON object). The handler is chosen by the extension of the path in `filePathField`, which must match a key in `fileHandlers` (without regard to case). Documents without `filePathField`, or whose extension has no handler, are passed through unchanged. Only the first value of `filePathField` is used.

The file is read from the bytes in `fileContentField` when the document has that field; otherwise it is fetched from the path, which can be a local path, a `classpath:` path, or a cloud storage URI. If the file cannot be fetched or processed, the document fails. Records the handler can't read are skipped and logged, as when the FileConnector reads the file; if the handler can't read the rest of the file, the document fails, after the children read before that point have been sent on.

The stage keeps the file's stream open while the children are read. When the next document is processed, or when the stage stops, that stream is closed, even if the handler has not finished reading the file. A stage that is stopped before a document's children are all read therefore does not leak the file's stream.

| Parameter | Type | Required | Description |
|---|---|---|---|
| `fileHandlers` | Object | Yes | FileHandler configuration, keyed by file extension. Same structure as the `fileHandlers` block in the [FileConnector]({{< relref "docs/ingest-design/connectors/file_connector#file-handlers" >}}). At least one handler must be declared. `csv`, `json` and `jsonl` use Lucille's built-in handlers unless a `class` is given; other extensions require a `class`. Configuring only one of `json` or `jsonl` handles both. The built-in `xml` handler, and any handler that can only publish, is not supported by this stage, which fails to start if one is configured. |
| `filePathField` | String | No | Field containing the file path or URI. Default: `file_path`. |
| `fileContentField` | String | No | Field containing the file contents as bytes. If present on a document, it is used instead of fetching the file. Default: `file_content`. |
| `s3` | Object | No | S3 credentials for fetching files from S3: `accessKeyId`, `secretAccessKey`, `region`, `anonymous`, `maxResultsPerPage`. See [Cloud Storage Configuration]({{< relref "docs/ingest-design/connectors/file_connector#cloud-storage-configuration" >}}). |
| `azure` | Object | No | Azure credentials for fetching files from Azure: `connectionString`, `accountName`, `accountKey`, `maxResultsPerPage`. See [Cloud Storage Configuration]({{< relref "docs/ingest-design/connectors/file_connector#cloud-storage-configuration" >}}). |
| `gcp` | Object | No | Google Cloud credentials for fetching files from GCS: `serviceKeyPath` (required within `gcp`), `maxResultsPerPage`. See [Cloud Storage Configuration]({{< relref "docs/ingest-design/connectors/file_connector#cloud-storage-configuration" >}}). |
| `storageClients` | Object | No | Custom StorageClients, keyed by URI scheme, for fetching files from other storage systems, or in place of a built-in client. See [Custom Storage Clients]({{< relref "docs/ingest-design/connectors/file_connector#custom-storage-clients" >}}). |
| `fetcherClass` | String | No | Class name of a custom `FileContentFetcher` used to read the files at `filePathField`. It must have a public constructor that takes a `Config`. Default: Lucille's built-in fetcher. |
