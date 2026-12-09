# Lucille

A production-grade Search ETL framework for getting data into search engines and vector databases.

[![Java CI with Maven](https://github.com/kmwtechnology/lucille/actions/workflows/maven.yml/badge.svg?branch=main)](https://github.com/kmwtechnology/lucille/actions/workflows/maven.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Maven Central](https://img.shields.io/maven-central/v/com.kmwllc/lucille-core)](https://central.sonatype.com/artifact/com.kmwllc/lucille-core)

**[📖 Documentation](https://kmwtechnology.github.io/lucille/docs/)**

## What It Is

Lucille is a production-grade, open-source Java framework for enterprise search ETL: it reads data from source systems, enriches it through a configurable pipeline, and delivers search-ready documents to Apache Solr, Elasticsearch, OpenSearch or any other destination you write an indexer for. A pipeline is one configuration file, which you can validate before anything runs, that combines a connector (files on local disk, S3, Azure or Google Cloud Storage, databases, Kafka and more), any of over 60 stages (text extraction, OCR, entity recognition, chunking, embeddings, scripting) and an indexer for your search engine. Every one of these is an extension point: connectors, stages, indexers and file handlers are Java classes built on a documented API, so your own components plug in alongside the built-in ones. The same pipeline runs in a single JVM on a laptop or across Kafka-connected workers as your data grows.

Lucille takes care of the parts of search ingestion that are hard to get right. On the processing side, it runs expensive enrichment in parallel across large datasets, applies backpressure between components, and isolates and reports failures per document, whether they occur in a stage, in the indexer or in a worker. On the search engine side, it handles routing, versioning, deletes, parent-child documents and per-document results from bulk requests, and it maximizes indexing throughput with batches sized by document count or bytes, several bulk requests in flight at once while writes to the same document stay in order, and retries with backoff when the engine pushes back. In a batch run it tracks every document, including children created mid-pipeline, to a final state, so the run ends with an exact count of what succeeded, failed or was dropped.

Lucille is backed by about 2,000 automated tests and nightly smoke tests, and KMW Technology has developed it since 2021 and hardened it on client production deployments.

See [Why Lucille](https://kmwtechnology.github.io/lucille/docs/getting-started/why-lucille/) for more.

## Quick Start

Prerequisites: Java 21+ (JDK) and Maven 3.6.3+.

```bash
git clone https://github.com/kmwtechnology/lucille.git
cd lucille
mvn clean install
```

Then follow [Installation](https://kmwtechnology.github.io/lucille/docs/getting-started/installation/) and [Your First Pipeline](https://kmwtechnology.github.io/lucille/docs/getting-started/your-first-pipeline/).

## Where to Go Next

- [Architecture](https://kmwtechnology.github.io/lucille/docs/architecture/): core concepts and how the pieces fit together.
- [Ingest Designer Guide](https://kmwtechnology.github.io/lucille/docs/ingest-design/): configs, connectors, stages, indexers, and cookbooks.
- [Component Developer Guide](https://kmwtechnology.github.io/lucille/docs/developer-guide/): building your own components.
- [Operations Guide](https://kmwtechnology.github.io/lucille/docs/operations/): deployment, Docker Compose and Kubernetes, tuning, and troubleshooting.
- [FAQ](https://kmwtechnology.github.io/lucille/docs/faq/) and [Releases](https://kmwtechnology.github.io/lucille/docs/releases/).

## Contributing

See the [Contributor Guide](https://kmwtechnology.github.io/lucille/docs/contributing/).

## License and Maintainers

Lucille is licensed under the [Apache License 2.0](LICENSE).

Lucille is developed and maintained by [KMW Technology](https://kmwllc.com/). For questions, please [contact us](https://kmwllc.com/index.php/contact-us/).
