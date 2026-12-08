---
title: Community Contributions
weight: 8
date: 2026-12-03
description: >
  Connectors, stages and indexers contributed by the community and maintained by their authors, not by the Lucille team.
---

Community contributions are components that were contributed to Lucille by people outside the core team. They live in the `lucille-contrib` module of the Lucille repository.

{{% alert title="Not maintained by the Lucille team" color="warning" %}}
KMW reviews each contribution before it is merged, and it is built and tested with every Lucille build. But KMW has not committed to maintaining it long term. Fixes and new features depend on its contributor and the community. A contribution may lag behind changes to Lucille, and it may be removed in a later release if nobody maintains it.
{{% /alert %}}

## How contributions differ from plugins

| | Plugins (`lucille-plugins`) | Community contributions (`lucille-contrib`) |
|---|---|---|
| Maintained by | The Lucille team | The contributor and the community |
| Published to Maven Central | Yes | Yes |
| Version managed by `lucille-bom` | Yes | No. Set the version yourself. |
| Included in `lucille-all` and its Docker image | Most plugins | No |
| Documented in | The main [Connectors]({{< relref "docs/ingest-design/connectors" >}}), [Stages]({{< relref "docs/ingest-design/stages" >}}) and [Indexers]({{< relref "docs/ingest-design/indexers" >}}) references | This section only |

## Using a contribution

Each contribution is its own Maven artifact. Because `lucille-bom` doesn't manage contrib versions, set the version to match your Lucille version:

```xml
<dependency>
  <groupId>com.kmwllc</groupId>
  <artifactId>lucille-<contribution></artifactId>
  <version>${lucille.version}</version>
</dependency>
```

Contributions aren't in the `lucille-all` Docker image. To use one in a container, extend the `lucille` image and copy the contribution's jar and its non-core dependencies into `/lucille/lib`, the same way you add a plugin to the core image.

## Available contributions

There are no community contributions yet.
