---
title: "Project Structure and Build"
weight: 10
date: 2025-06-09
description: >
  The multi-module Maven project structure, how the build works, and how to use custom components with Lucille.
---

## Overview

Lucille is a multi-module Maven project. The module hierarchy is:

```
lucille (root aggregator)
├── lucille-parent          # parent POM: dependency versions, plugin config, build profiles
├── lucille-bom             # Bill of Materials: version-aligned dependency declarations
├── lucille-core            # the framework itself: Runner, Worker, Indexer, Pipeline, Document, Stages, Connectors
├── lucille-plugins/        # optional modules with heavy or specialized dependencies
│                           #   (tika, pinecone, weaviate, jlama, parquet, ocr, video, entity-extraction, api)
├── lucille-contrib/        # community-contributed modules that KMW does not commit to maintaining
└── lucille-examples/       # runnable example projects demonstrating common ingestion patterns (not published to Maven Central)
```

---

## The Modules

### lucille-parent

The parent POM that all other modules inherit from. It defines:

- **Java version** (21)
- **Dependency versions** for all third-party libraries (Jackson, Kafka, Solr, OpenSearch, Elasticsearch, AWS SDK, etc.) as properties
- **Dependency management** section that pins versions so child modules don't need to specify versions
- **Plugin configuration** for compilation, testing, Javadoc generation, source JARs, and GPG signing
- **Build profiles** (e.g., the `deploy` profile for publishing to Maven Central with GPG signing)
- **Distribution management** pointing to Sonatype OSSRH for releases

**When should you be concerned with lucille-parent?** When you need to:
- Update a third-party dependency version (change the property in lucille-parent)
- Add a new dependency that multiple modules will use (add it to `dependencyManagement`)
- Change build plugin configuration (compiler settings, test runner, etc.)
- Prepare a release (the version number lives here)

Most day-to-day development (writing stages, connectors, tests) does not require touching lucille-parent.

### lucille-bom

The Bill of Materials POM. It declares all Lucille modules (lucille-core, lucille-pinecone, lucille-tika, etc.) with their versions aligned to `${project.version}`. External projects that depend on Lucille import the BOM in their `dependencyManagement` section, which lets them declare Lucille dependencies without specifying versions:

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>com.kmwllc</groupId>
      <artifactId>lucille-bom</artifactId>
      <version>1.0.0-alpha</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>

<dependencies>
  <dependency>
    <groupId>com.kmwllc</groupId>
    <artifactId>lucille-core</artifactId>
    <!-- version inherited from BOM -->
  </dependency>
  <dependency>
    <groupId>com.kmwllc</groupId>
    <artifactId>lucille-tika</artifactId>
    <!-- version inherited from BOM -->
  </dependency>
</dependencies>
```

The BOM ensures that all Lucille modules in a project are at the same version, preventing subtle incompatibilities.

### lucille-core

The framework itself. Contains:

- The core architecture: `Runner`, `Worker`, `Indexer`, `Publisher`, `Pipeline`, `Document`
- The messenger abstractions: `LocalMessenger`, `TestMessenger`, `KafkaWorkerMessenger`, etc.
- Built-in Stages (field manipulation, regex, date parsing, text operations, database enrichment, HTTP enrichment, scripting, etc.)
- Built-in Connectors (FileConnector, DatabaseConnector, KafkaConnector, RssConnector, etc.)
- Built-in Indexers (CsvIndexer, NopIndexer). The Solr, OpenSearch and Elasticsearch indexers are in the `lucille-solr`, `lucille-opensearch` and `lucille-elasticsearch` plugins.
- The SPEC validation system
- Test mode, a supported dry-run mode for pipeline development and tests (`Runner.runInTestMode`, `TestMessenger`)

This is the only module required for a minimal Lucille deployment. If your pipeline doesn't need Tika, Pinecone, OCR, etc., you only need lucille-core.

### lucille-logging

Lucille's runtime logging backend, packaged as a separate, opt-in module. lucille-core depends only on `slf4j-api` (the logging facade). It does **not** bundle a logging implementation or configuration. This keeps a project that embeds lucille-core as a library free to supply its own SLF4J backend, rather than having Log4j2 and Lucille's logging config forced on it.

lucille-logging provides:

- The Log4j2 backend bindings (`log4j-slf4j2-impl`, `log4j-core`, etc.)
- The default logging configuration, shipped as `lucille-log4j2.xml` on the classpath (deliberately **not** named `log4j2.xml`, so it is not auto-discovered and never leaks into an embedder's app)

Lucille's runnable artifacts — the Docker images and the examples — depend on lucille-logging and select its configuration explicitly with `-Dlog4j2.configurationFile` (see the [logging docs]({{< relref "docs/operations/logging" >}})). Projects embedding lucille-core either depend on lucille-logging to get Lucille's defaults, or bring their own backend.

### lucille-plugins

An aggregator POM containing optional modules. Each plugin:

- Has its own `pom.xml` with `lucille-core` as a `provided` dependency
- Brings in one or more heavy third-party libraries (Tika, Tesseract, JLama, Pinecone SDK, etc.)
- Produces its own JAR artifact
- Is published independently to Maven Central

The `provided` scope on lucille-core means the plugin compiles against core but does not bundle it — at runtime, core is expected to already be on the classpath. This prevents version conflicts when multiple plugins are used together.

**When to create a new plugin module:**
- The component depends on a large library (>10MB, or with many transitive dependencies)
- The dependency is licensed in a way that not all users would accept
- The component is specialized enough that most users won't need it
- Including it in core would bloat the core JAR or cause transitive dependency conflicts

**Wiring up a new plugin module:**

A new plugin needs to be registered in these places:

- **`lucille-plugins/pom.xml`**: add the module to `<modules>`
- **`lucille-bom/pom.xml`**: add a `<dependency>` entry so consumers who import the BOM can declare the plugin without a version.
- **`lucille-all/pom.xml`**: add it if the plugin should ship in the batteries-included `lucille-all` image. Skip it for plugins that should stay opt-in.

### lucille-contrib

An aggregator POM for community contributions: modules written by people outside the core team that KMW has reviewed and merged, but has not committed to maintaining long term. A contrib module is built the same way as a plugin. It has `lucille-core` as a `provided` dependency, produces its own JAR, is published to Maven Central, and is built and tested with every Lucille build, using the tests its contributor provides.

**Plugins vs. contrib:** The difference is who maintains the module, not how it is built.

| | `lucille-plugins` | `lucille-contrib` |
|---|---|---|
| Maintained by | KMW, long term | Its contributor, through pull requests KMW reviews |
| Tested by | KMW's tests | The contributor's tests |
| In `lucille-bom` | Yes | No |
| In `lucille-all` | Usually | No |
| Documented in | The main [Ingest Designer Guide]({{< relref "docs/ingest-design" >}}) references and plugin lists | [Community Contributions]({{< relref "docs/ingest-design/community-contributions" >}}) only |
| If it breaks | KMW fixes it | A failing test fails the build, so it gets fixed. Breakage the tests don't catch is left to the contributor. If the contributor stops fixing it, KMW may remove it |

**Maintaining a contrib module:** KMW makes mechanical updates to contrib modules, such as adapting them to API changes, to keep them compiling and their tests passing as `lucille-core` changes. Larger fixes and new features are up to the contributor. Contributors don't get direct write access to their modules: every change is a pull request against the Lucille repository, reviewed and merged by the Lucille team. Because the build only runs the contributor's tests, a contribution needs tests that cover its behaviour. If a contrib module needs more than a mechanical fix and its contributor stops providing fixes, the Lucille team may remove it in a later release.

Keeping contrib modules out of the BOM, `lucille-all` and the main references means they don't imply a maintenance commitment, and they stay separate from the rest of the docs and code.

**Choosing where a contribution goes:** The Lucille team decides for each contribution, during review. A contribution goes in `lucille-plugins` only if KMW will maintain it long term. Otherwise it goes in `lucille-contrib`. A contrib module can move to `lucille-plugins` later if KMW takes over its maintenance.

**Wiring up a new contrib module:**

- **`lucille-contrib/pom.xml`**: add the module to `<modules>`, and use `lucille-contrib` as the module's parent. It defines the same `shaded-plugin-jar.phase` property and `shaded-plugin-jars` profile as `lucille-plugins`, so a plugin-style `pom.xml` works unchanged.
- **Docs**: add a page under `docs/ingest-design/community-contributions/` and list it on that section's index page. Don't add it to the main connector, stage or indexer catalogues, the plugin lists, or `application-example.conf`.
- Don't add it to `lucille-bom/pom.xml` or `lucille-all/pom.xml`.

### lucille-examples

Runnable example projects that demonstrate common ingestion patterns. Each example:

- Has its own `pom.xml` importing the `lucille-bom`
- Depends on `lucille-core` and whichever plugins it needs
- Includes a `conf/` directory with HOCON config files
- Often includes a `scripts/` directory with shell scripts for running
- Uses `maven-dependency-plugin` to copy runtime dependencies to `target/lib/`

Examples are **not published to Maven Central** (`<maven.deploy.skip>true</maven.deploy.skip>`). They exist purely as reference implementations and starting points for new projects.

---

## Version Management

The project version is specified in `lucille-parent/pom.xml`:

```xml
<version>0.9.0-SNAPSHOT</version>
```

All other modules inherit this version via their `<parent>` declaration. The version appears explicitly in each module's parent reference (Maven requires this), but the single source of truth is lucille-parent.

**SNAPSHOT vs. release:** During development, the version ends with `-SNAPSHOT`. When a release is cut, the version is updated to remove `-SNAPSHOT` (e.g., `0.9.0`), the release is built and published, and then the version is bumped to the next SNAPSHOT (e.g., `0.10.0-SNAPSHOT`).

**Updating the version:** Because Maven requires the version to be explicit in each module's `<parent>` block, updating the version requires changing it in every `pom.xml` in the project. This is typically done with the Maven versions plugin:

```bash
mvn versions:set -DnewVersion=0.9.0
```

---

## How the Build Works

### Building the entire project

From the root directory:

```bash
mvn clean install
```

This builds all modules in dependency order: lucille-parent → lucille-bom → lucille-core → lucille-plugins (each plugin) → lucille-contrib (each contrib module) → lucille-examples (each example). Each module produces a JAR artifact installed to the local Maven repository.

### Building a single module

```bash
mvn clean install -pl lucille-core
```

Or for a plugin:

```bash
mvn clean install -pl lucille-plugins/lucille-tika
```

### What artifacts are produced

- **lucille-core:** `target/lucille.jar` — a thin JAR containing only Lucille's own classes (named `lucille.jar` via `finalName` in the POM). Runtime dependencies are copied to `target/lib/`; the lucille JAR itself is not. `target/lib/` has no logging backend: that comes from `lucille-logging` (`lucille-logging/target/lucille-logging.jar` plus `lucille-logging/target/lib/`).
- **lucille-all:** `target/lib/` holds lucille-core, lucille-logging, every plugin, and all their runtime dependencies. This is the simplest classpath for command-line runs, and what the `kmwtechnology/lucille-all` Docker image contains.
- **lucille-server:** `target/lib/` holds lucille-core, lucille-logging, the Admin API (and the Admin UI when built with `-Padmin-ui`), the Solr, OpenSearch and Elasticsearch plugins, and all their runtime dependencies. This is what the `kmwtechnology/lucille-server` Docker image contains. Resolving the jars in one module keeps one version of each library, which copying each plugin's own `target/lib` would not.
- **Each plugin:** a thin JAR, and optionally a **shaded (fat) JAR** that bundles the plugin's own dependencies into a single artifact. Plugins have no `target/lib/`. Every plugin module (including lucille-solr, lucille-opensearch, lucille-elasticsearch and lucille-api) can produce a shaded JAR. Shading does not relocate packages, so it does not isolate a plugin's dependencies from core's or other plugins'. The shaded JAR (`target/<plugin>-plugin.jar`) is built only when the `shaded-plugin-jars` profile is active, e.g. `mvn clean install -Pshaded-plugin-jars`; a default build produces only the plugin's thin JAR, which keeps `mvn verify` fast since tests do not use the shaded JARs. The lucille-api shaded JAR never contains the admin UI; the UI is a separate `lucille-admin-ui` jar that the API serves at `/admin` when it is on the classpath. It is only built when the `admin-ui` profile is active (`-Padmin-ui`).
- **Each example:** a thin JAR plus `target/lib/` containing all runtime dependencies (via `maven-dependency-plugin` copy-dependencies).

### Thin JAR vs. Shaded JAR

| Module | JAR Type | Why |
|---|---|---|
| `lucille-core` | Thin JAR + `target/lib/` | Core is always on the classpath alongside its dependencies. No need to shade. |
| Plugins (tika, pinecone, etc.) | Thin JAR; shaded (fat) JAR with `-Pshaded-plugin-jars` | A shaded plugin JAR can be dropped onto the classpath without collecting its transitive dependencies. Packages are not relocated, so it can still clash with other versions of the same libraries on the classpath. |
| Examples | Thin JAR + `target/lib/` | Examples are runnable projects, not libraries. Dependencies are copied for easy classpath setup. |

**When running Lucille from the command line**, the classpath typically looks like:

```bash
java -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml \
  -Dconfig.file=config.conf \
  -cp 'lucille-all/target/lib/*' \
  com.kmwllc.lucille.core.Runner
```

Or from an example directory, where the example's dependencies are in `target/lib/`:

```bash
java -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml -Dconfig.file=conf/my-config.conf -cp 'target/lib/*' com.kmwllc.lucille.core.Runner
```

### Running an example

After building, from an example's directory:

```bash
java -Dlog4j2.configurationFile=classpath:lucille-log4j2.xml -Dconfig.file=conf/file-to-file-example.conf -cp 'target/lib/*' com.kmwllc.lucille.core.Runner
```

---

## Using Custom Connectors and Stages with Lucille

### Writing a custom component in your own project

If you write your own Connector or Stage in a separate Maven project, you need to:

1. **Depend on lucille-core** (and any plugins you need):

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>com.kmwllc</groupId>
      <artifactId>lucille-bom</artifactId>
      <version>1.0.0-alpha</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>

<dependencies>
  <dependency>
    <groupId>com.kmwllc</groupId>
    <artifactId>lucille-core</artifactId>
  </dependency>
</dependencies>
```

2. **Implement your Stage or Connector** following the standard patterns (SPEC declaration, constructor calling `super(config)`, etc.)

3. **Build your project** to produce a JAR.

4. **Include your JAR on the classpath** when running Lucille. The simplest approach is to copy your JAR into the `target/lib/` directory alongside Lucille's JARs.

5. **Reference your class in the config** using its fully qualified class name:

```hocon
stages: [
  {
    class: "com.mycompany.lucille.stages.MyCustomStage"
    myParam: "value"
  }
]
```

Lucille instantiates Stages, Connectors, and Indexers reflectively using the `class` property in the config. As long as the class is on the classpath and follows the expected constructor signature, it will work when referenced by its fully qualified name. Registration is optional: annotating a Stage or Connector with `@AutoService` also lets a config use its simple class name (see [Developing Stages]({{< relref "docs/developer-guide/developing-stages#registering-a-stage" >}})).

### The classpath is the plugin mechanism

Lucille's "plugin system" is simply the JVM classpath. To add a capability:

1. Write a class that implements the appropriate interface or extends the appropriate base class.
2. Put the compiled class (in a JAR) on the classpath.
3. Reference it by fully qualified class name in the config.

This is why the built-in plugins are structured as separate JARs rather than using a framework-specific plugin API. A plugin JAR is just a JAR with classes that happen to extend Lucille's base classes. Your custom code works exactly the same way.

---

## Project Layout Conventions

### Source code layout

Each module follows standard Maven conventions:

```
lucille-core/
├── src/
│   ├── main/
│   │   ├── java/com/kmwllc/lucille/
│   │   │   ├── core/          # Runner, Worker, Indexer, Publisher, Pipeline, Document, Stage
│   │   │   ├── connector/     # built-in Connectors
│   │   │   ├── indexer/       # IndexerFactory and related utilities
│   │   │   ├── message/       # Messenger interfaces and implementations
│   │   │   ├── stage/         # built-in Stages
│   │   │   └── util/          # utilities (ConfigUtils, LogUtils, etc.)
│   │   └── resources/                    # bundled runtime resources (no logging config — see lucille-logging)
│   └── test/
│       ├── java/com/kmwllc/lucille/     # test classes
│       └── resources/                    # test config files
└── pom.xml
```

### Where to put new code

- **A new general-purpose Stage** → `lucille-core/src/main/java/com/kmwllc/lucille/stage/`
- **A new Connector** → `lucille-core/src/main/java/com/kmwllc/lucille/connector/`
- **A Stage or Connector with heavy dependencies** → new module under `lucille-plugins/`
- **A new example** → new module under `lucille-examples/`
- **Test configs** → `src/test/resources/` in the relevant module

### Test JARs

lucille-core produces a test JAR (`lucille-core-{version}-tests.jar`) that is available to other modules for testing. The examples module depends on this test JAR, which provides test utilities and base classes for writing integration tests against the framework.

---

## Publishing to Maven Central

Lucille is published to Maven Central via Sonatype OSSRH. The `deploy` profile in lucille-parent activates GPG signing and source/Javadoc JAR generation:

```bash
mvn clean deploy -Ddeploy
```

This publishes lucille-core, lucille-bom, and all plugin modules. Examples are excluded from publishing (`maven.deploy.skip=true`).

---

## Summary

| Module | Purpose | Published? |
|---|---|---|
| lucille-parent | Version management, dependency versions, build config | Yes |
| lucille-bom | Version-aligned dependency declarations for consumers | Yes |
| lucille-core | The framework (all core components) | Yes |
| lucille-logging | Runtime logging backend + default config (opt-in) | Yes |
| lucille-plugins/* | Optional modules with heavy dependencies | Yes (each) |
| lucille-examples/* | Runnable reference implementations | No |

The key things a developer needs to know:

1. **lucille-core is the only required dependency.** Everything else is optional.
2. **Plugins use `provided` scope for core.** They compile against it but don't bundle it.
3. **The classpath is the plugin mechanism.** Put your JAR on the classpath, reference the class by name in config.
4. **Version is in lucille-parent.** All modules inherit it.
5. **Examples show the patterns.** Start from an example when building a new ingest project.
6. **The BOM simplifies dependency management.** Import it and you don't need to specify Lucille module versions.
7. **A new module must be registered in several places.** Add it to the plugins `<modules>` and the BOM (and to `lucille-all` if it ships there).
