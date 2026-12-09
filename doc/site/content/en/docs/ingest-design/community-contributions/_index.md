---
title: Community Contributions
weight: 8
date: 2026-12-03
description: >
  Connectors, stages and indexers contributed by the community. The Lucille team reviews and tests them, but doesn't commit to maintaining them long term.
---

Community contributions are components that were contributed to Lucille by people outside the core team. They live in the `lucille-contrib` module of the Lucille repository.

{{% alert title="No long-term maintenance commitment" color="warning" %}}
The Lucille team reviews each contribution before it is merged, and every Lucille build runs the tests its contributor provides. The team also makes mechanical updates to keep contributions compiling against `lucille-core` as it changes. But the team doesn't commit to maintaining a contribution long term: bug fixes and new features come from its contributor, as pull requests that the Lucille team reviews. Behaviour that its tests don't cover may stop working without anyone noticing. If a contribution needs more than a mechanical fix and its contributor doesn't provide one, the Lucille team may remove it in a later release.
{{% /alert %}}

## How contributions differ from plugins

| | Plugins (`lucille-plugins`) | Community contributions (`lucille-contrib`) |
|---|---|---|
| Maintained by | The Lucille team | Its contributor, through pull requests the Lucille team reviews |
| Tested by | The Lucille team's tests | The contributor's tests, run in every Lucille build |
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
