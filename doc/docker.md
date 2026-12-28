# Using the Lucille Docker Base Image

The Lucille base Docker image provides a ready-to-run Lucille environment. Downstream consumers supply their own configuration files and optionally customize JVM and Runner settings via environment variables.

## Which Image?

Lucille publishes these images for different needs:

| Image | Contents | Use when |
|---|---|---|
| `kmwtechnology/lucille` | `lucille-core` only. Built from `Dockerfile` (the default `core` stage). | You want a minimal image and will either stick to core components or extend the image with the specific plugin jars you need. |
| `kmwtechnology/lucille-all` | `lucille-core` **plus every component plugin** (Solr, OpenSearch, Elasticsearch, Pinecone, Weaviate, Parquet, Tika, OCR, Jlama, entity-extraction, video), **plus the Admin API and UI**. Built from the same `Dockerfile` with `--target all`. | You want everything available out of the box and are willing to accept a larger image. Lowest barrier to entry. Run with `LUCILLE_ROLE=api` to use the Admin UI with every component (see [Running the Admin API and UI](#running-the-admin-api-and-ui-lucille-server-and-lucille-all)). |
| `kmwtechnology/lucille-server` | `lucille-core`, the Admin API and UI, and the Solr, OpenSearch and Elasticsearch plugins. Built from the same `Dockerfile` with `--target server`. | You want to drive and monitor Lucille over the REST Admin API or the UI, and index to Solr, OpenSearch or Elasticsearch, without the size of `lucille-all`. Starts the API by default; set `LUCILLE_ROLE=runner` to run a config file (see [Running the Admin API and UI](#running-the-admin-api-and-ui-lucille-server-and-lucille-all)). |

`lucille-all` is a large image. The published images (`lucille`, `lucille-all` and `lucille-server`) run natively on both amd64 and arm64 (Apple Silicon), so `docker pull` picks the right one. On arm64, Jlama runs without native acceleration, because Jlama publishes no Linux arm64 native library.

If you build `lucille-all` yourself, Maven picks Jlama's native library for the machine it runs on. To build a linux/arm64 image on Apple Silicon, run this first:

```bash
mvn install -DskipTests -Plinux-arm64 -Djavacpp.platform=linux-arm64 -Djavafx.platform=linux-aarch64
```

These flags resolve the linux/arm64 natives rather than the host's, so `-DskipTests` is required: the video and OCR tests would otherwise fail with `UnsatisfiedLinkError`.

If you only need one or two components, the smaller `lucille` (core) image plus just those plugin jars is much leaner. See [Adding a Plugin to the Core Image](#adding-a-plugin-to-the-core-image) below.

The rest of this document describes the `lucille` image. The `lucille-server` and `lucille-all` images take the same environment variables and entrypoint, so everything below applies to them as well. The only difference is that `lucille-server` starts the Admin API by default (`LUCILLE_ROLE=api`) rather than running a pipeline.

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `LUCILLE_CONF` | **Yes**, except with `LUCILLE_ROLE=api` (the `lucille-server` default) | *(none)* | Path to the Lucille config file inside the container |
| `LUCILLE_ROLE` | No | `runner` (`api` in `lucille-server`) | Component to run: `runner`, `worker`, `indexer`, `worker-indexer`, or `api` (`lucille-server` and `lucille-all` only) |
| `DROPWIZARD_CONF` | With `LUCILLE_ROLE=api` | `/lucille/conf/api.yml` in `lucille-server` and `lucille-all` | Admin API config file |
| `LUCILLE_API_PASSWORD` | With `LUCILLE_ROLE=api` and the default `api.yml` | *(none)* | Password for the Admin API and UI |
| `JAVA_OPTS` | No | *(empty)* | JVM flags (heap size, GC tuning, etc.) |
| `LUCILLE_OPTS` | No | *(empty)* | Lucille Runner CLI flags (e.g. `-distributed`, `-external`) |

## Building the Images

The images are built from the single multi-stage `Dockerfile`. From the Lucille project root, after running `mvn clean install` (add `-Padmin-ui` to include the Admin UI in `lucille-server` and `lucille-all`; it needs network access for Node):

```bash
# Core image (minimal) — the default stage, so no --target needed
docker build -t lucille:latest .

# Admin API and UI plus the Solr, OpenSearch and Elasticsearch plugins — explicit opt-in
docker build --target server -t lucille-server:latest .

# All-plugins image (batteries included) — explicit opt-in
docker build --target all -t lucille-all:latest .
```

For an amd64 `lucille-all`, build with:

```bash
mvn clean install -DskipTests -Djavacpp.platform=linux-x86_64
```

For arm64, use the command under [Which Image?](#which-image) instead. Without the platform flag, the video and OCR plugins bring native libraries for every OS and architecture, which the image cannot load. `-DskipTests` is required whenever the chosen platform is not the build machine's: the video and OCR tests load those natives and fail with `UnsatisfiedLinkError`. The release workflow builds the published images the same way.

## Usage

### Option A: Custom Dockerfile (Recommended for Production)

Create your own `Dockerfile` using Lucille as a base image. This produces a self-contained, reproducible image suitable for CI/CD and orchestration platforms.

```dockerfile
FROM lucille:latest

# Copy in your config and any additional resources
COPY my-config.conf /lucille/conf/my-config.conf
COPY data/ /lucille/data/

# Set the config file path and JVM options
ENV LUCILLE_CONF=/lucille/conf/my-config.conf
ENV JAVA_OPTS="-Xms512m -Xmx512m"
```

Build and run:

```bash
docker build -t my-lucille-job .
docker run my-lucille-job
```

### Option B: Volume Mount (Recommended for Development)

Use the base image directly, mounting your config and data directories from the host:

```bash
docker run \
  --env LUCILLE_CONF=/lucille/conf/my-config.conf \
  --env JAVA_OPTS="-Xms512m -Xmx512m" \
  -v /path/on/host/conf:/lucille/conf \
  -v /path/on/host/data:/lucille/data \
  lucille:latest
```

### Running the Admin API and UI (lucille-server and lucille-all)

Both images include the Admin API, so the UI can use every component in the image. Build with `mvn clean install -Padmin-ui` (needs network access for Node) so the UI jar is included; without `-Padmin-ui` the API still runs, but `/admin` isn't served.

`lucille-server` starts the API by default:

```bash
docker run --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 lucille-server:latest
```

`lucille-all` runs the API when `LUCILLE_ROLE=api` is set:

```bash
docker run --env LUCILLE_ROLE=api --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 lucille-all:latest
```

To run a pipeline from a config file with `lucille-server`, set `LUCILLE_ROLE=runner` (or `worker`, `indexer`, `worker-indexer`) and `LUCILLE_CONF`.

The UI is at `http://localhost:8080/admin`. For HTTPS, see [What changes when you run HTTPS](https://github.com/kmwtechnology/lucille/blob/main/lucille-plugins/lucille-api/README.md#what-changes-when-you-run-https). Configs are POSTed to the API instead of passed in `LUCILLE_CONF`, and file paths and hosts in them are resolved inside the container. `localhost` there is the container itself, so reach a service running on your machine via `host.docker.internal` (Docker Desktop), or run both containers on a shared Docker network and use the container name.

## Adding a Plugin to the Core Image

There are multiple ways to do this. Below will explain how to use what exists in DockerHub and Maven Central without needing to build lucille yourself.

The published `kmwtechnology/lucille` image contains only `lucille-core`. If your pipeline uses a plugin component, add that plugin on top of the image.

Pull the published `lucille` image from Docker Hub as your base, and get the plugin jar (and its dependencies) from Maven Central, where every Lucille module is published. 
The image supplies `lucille-core` on the classpath (`/lucille/lib`), so you only need to add the plugin and its *non-core* dependencies. This keeps your image lean instead of shipping the whole `lucille-all` bundle.

### 1. Gather the plugin jars from Maven Central

Declare `lucille-core` as `provided`, the image already has it, so you don't want to copy it in. Then add the plugin you need, and let `copy-dependencies` collect the plugin and its transitive dependencies:

```xml
<dependencies>
  <dependency>
    <groupId>com.kmwllc</groupId>
    <artifactId>lucille-core</artifactId>
    <version>VERSION</version>  <!-- match the image tag -->
    <scope>provided</scope>
  </dependency>
  <dependency>
    <groupId>com.kmwllc</groupId>
    <artifactId>lucille-solr</artifactId>
    <version>VERSION</version>
  </dependency>
</dependencies>
```

```bash
mvn dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=plugin-lib
# plugin-lib/ now holds lucille-solr and the SolrJ client stack, but not lucille-core
```

### 2. Extend the published image

```dockerfile
# Use the same version tag you compiled the plugin jars against.
FROM kmwtechnology/lucille:VERSION.0

# Everything on /lucille/lib is on the classpath; lucille-core is already there.
COPY plugin-lib/ /lucille/lib/

COPY my-config.conf /lucille/conf/my-config.conf
ENV LUCILLE_CONF=/lucille/conf/my-config.conf
```

```bash
docker build -t my-lucille-solr .
```

> Match the plugin version to the image tag. A plugin built against a different `lucille-core` version than the image ships is not supported.

### Alternative: a single shaded plugin jar (from a source build)

If you are already building Lucille from source and would rather add one file than a directory, build the shaded `*-plugin.jar`. It bundles the plugin and its dependencies into a single artifact and deliberately excludes `lucille-core` (the image already provides it):

```bash
# from the Lucille repo root
mvn clean package -pl lucille-plugins/lucille-solr -am -Pshaded-plugin-jars
# produces lucille-plugins/lucille-solr/target/lucille-solr-plugin.jar
```

```dockerfile
FROM kmwtechnology/lucille:VERSION.0
COPY lucille-solr-plugin.jar /lucille/lib/
COPY my-config.conf /lucille/conf/my-config.conf
ENV LUCILLE_CONF=/lucille/conf/my-config.conf
```

> If you need Solr, OpenSearch or Elasticsearch, use `lucille-server`. If you need several other plugins, or would rather not manage any of this, use the `lucille-all` image instead — it already contains every component plugin.

## Configuring JVM Arguments

Control JVM behavior through the `JAVA_OPTS` environment variable:

```bash
# Example: Adjust heap size
docker run --env JAVA_OPTS="-Xms512m -Xmx512m" ...

# Example: Remote debugging
docker run -p 5005:5005 --env JAVA_OPTS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005" ...
```

## Configuring Lucille Runner Options

Pass Runner CLI flags through the `LUCILLE_OPTS` environment variable:

```bash
# Run in local mode (default when LUCILLE_OPTS is empty)
docker run --env LUCILLE_CONF=/lucille/conf/my-config.conf lucille:latest

# Run in distributed mode: only connectors run here; Workers and Indexers are
# deployed separately and communicate via Kafka
docker run --env LUCILLE_CONF=/lucille/conf/my-config.conf --env LUCILLE_OPTS="-distributed" lucille:latest

# Run in external mode: Workers and Indexer are threads in this JVM, but
# inter-component communication goes through Kafka
docker run --env LUCILLE_CONF=/lucille/conf/my-config.conf --env LUCILLE_OPTS="-external" lucille:latest
```

## Logging

By default, Lucille writes log output to STDOUT, which is captured by Docker. View logs with:

```bash
docker logs <container-id>
```

To persist logs to the host filesystem, mount a volume to the `/log` directory:

```bash
docker run -v /path/on/host/logs:/log ...
```

## Example: Complete Production Setup

```dockerfile
FROM lucille:VERSION.0

COPY conf/production.conf /lucille/conf/production.conf
COPY conf/application.conf /lucille/conf/application.conf
COPY certs/ /lucille/certs/

ENV LUCILLE_CONF=/lucille/conf/production.conf
ENV JAVA_OPTS="-Xms512m"
ENV LUCILLE_OPTS=""
```

```bash
docker build -t my-lucille-prod:VERSION.0 .
docker run --memory=4g my-lucille-prod:VERSION.0
```
