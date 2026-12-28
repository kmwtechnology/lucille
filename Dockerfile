# Single multi-stage Dockerfile for the Lucille images:
#
#   lucille       (core only)        -> docker build -t lucille:latest .              (default; builds the `core` stage)
#   lucille-server (API + search)    -> docker build --target server -t lucille-server:latest .
#   lucille-all   (all plugins)      -> docker build --target all -t lucille-all:latest .
#
# Run `mvn clean install` first so each stage's target/lib exists. The `core` stage is intentionally
# the LAST stage in this file so that a plain `docker build .` (no --target) produces the minimal core
# image; building the larger all-plugins image is an explicit opt-in via `--target all`.
# For an amd64 lucille-all, build with `mvn clean install -DskipTests -Djavacpp.platform=linux-x86_64`. arm64 needs more
# flags; see the `all` stage below.
# Without the platform flag, the video and OCR plugins bring JavaCPP natives for every OS and architecture
# (~180 MB of jars the image can't load). -DskipTests is required whenever the chosen platform is not the build
# machine's: the video and OCR tests load those natives and fail with UnsatisfiedLinkError.

# ---------------------------------------------------------------------------------------------------
# Shared base: everything the images have in common (JRE, working dir, config dir, user, env,
# entrypoint). The only thing the image stages add is which set of jars lands on /lucille/lib.
# ---------------------------------------------------------------------------------------------------
FROM eclipse-temurin:21-jre AS base

LABEL maintainer="kmwtechnology"

# Create a standard working directory
WORKDIR /lucille

# remove pebble due to CVE with go. unused. Clear the apt lists in the same layer or they ship in the image.
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/* && rm -f /usr/bin/pebble /bin/pebble

# Default config directory — downstream consumers mount or COPY configs here
RUN mkdir -p /lucille/conf

# non-root user
RUN groupadd -r lucille \
 && useradd -r -g lucille -d /lucille -s /usr/sbin/nologin lucille \
 && chown -R lucille:lucille /lucille

# Editable default logging configuration. lucille-core carries no log4j2 config; the backend and
# a non-auto-discovered fallback (lucille-log4j2.xml) come from lucille-logging. We ship an editable copy here
# at /lucille/conf/log4j2.xml and point log4j2 at it via the entrypoint, so operators can tune logging by
# editing a file rather than unpacking a jar.
COPY lucille-logging/src/main/resources/lucille-log4j2.xml /lucille/conf/log4j2.xml

# Environment variables with sensible defaults
# LUCILLE_CONF: path to the Lucille config file (required)
# LUCILLE_ROLE: which Lucille component to run: runner, worker, indexer or worker-indexer. Defaults to runner (which is the component to use for local runs); the server stage defaults to api
# LUCILLE_PIPELINE: pipeline name to process; use only (required) when LUCILLE_ROLE is worker, indexer or worker-indexer
# JAVA_OPTS: JVM flags such as heap size and GC settings
# LUCILLE_OPTS: Runner CLI flags, used only when LUCILLE_ROLE=runner (e.g. -distributed, -external)
# LUCILLE_LOG4J_CONF: path to the log4j2 configuration file; defaults to the editable /lucille/conf/log4j2.xml
ENV LUCILLE_CONF=""
ENV LUCILLE_ROLE="runner"
ENV LUCILLE_PIPELINE=""
ENV LUCILLE_OPTS=""
ENV JAVA_OPTS=""
ENV LUCILLE_LOG4J_CONF="/lucille/conf/log4j2.xml"

# Copy the entrypoint script
COPY docker-entrypoint.sh /lucille/docker-entrypoint.sh
RUN chmod +x /lucille/docker-entrypoint.sh

USER lucille

ENTRYPOINT ["/lucille/docker-entrypoint.sh"]

# ---------------------------------------------------------------------------------------------------
# all: lucille-core + every component plugin (Solr, OpenSearch, Elasticsearch, Pinecone, Weaviate,
# Parquet, Tika, OCR, Jlama, entity-extraction, video) + PostgreSQL, MySQL, MariaDB and SQL Server
# JDBC drivers.
#
# Note: this image is large (lucille-video and lucille-ocr bundle native FFmpeg and Tesseract libraries, for the
# platform -Djavacpp.platform names or for every platform when it is unset) and is
# tied to one CPU architecture, because lucille-jlama resolves its native library to the architecture
# this image is BUILT on. Build it on (or cross-build it for) the architecture you will run it on, or
# the Jlama stage will fail to load its native code. For linux/arm64 (e.g. on Apple Silicon), build with
# -DskipTests -Plinux-arm64 -Djavacpp.platform=linux-arm64 -Djavafx.platform=linux-aarch64; those flags resolve
# the linux/arm64 natives rather than the host's, so the video and OCR tests must be skipped. jlama has no linux
# arm64 native library, so Jlama runs without it there. release-to-docker.yml builds each architecture this way.
#
# lucille-all's copy-dependencies build places lucille-core, every plugin jar, and all of their
# transitive runtime dependencies into target/lib. Keeping each jar separate (rather than shading)
# keeps each plugin's META-INF/services/com.kmwllc.lucille.core.Indexer file present and readable from the classpath.
#
# This image also carries the Admin API (and the Admin UI when built with -Padmin-ui), so every component above is
# available in the UI. Run it with LUCILLE_ROLE=api instead of a Lucille config:
#   docker run --env LUCILLE_ROLE=api --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 lucille-all
# The UI is at http://localhost:8080/admin. DROPWIZARD_CONF defaults to the bundled /lucille/conf/api.yml (auth on,
# password read from LUCILLE_API_PASSWORD); mount your own and point DROPWIZARD_CONF at it to change it.
# Paths in configs POSTed to the API are resolved inside the container, and "localhost" there is the container itself:
# reach services on the host via host.docker.internal, or put the containers on a shared Docker network.
# ---------------------------------------------------------------------------------------------------
FROM base AS all
LABEL description="Lucille Search ETL batteries-included image (lucille-core + all component plugins + Admin API/UI)"
COPY --chown=lucille:lucille lucille-plugins/lucille-api/conf/api.yml /lucille/conf/api.yml
ENV DROPWIZARD_CONF="/lucille/conf/api.yml"
# Only used with LUCILLE_ROLE=api
EXPOSE 8080
# JavaCPP's linux-arm64 FFmpeg links these system libraries (VA-API, DRM, XCB, PulseAudio); its linux-x86_64 build
# doesn't. Without them the video plugin fails with "no jniavutil in java.library.path".
ARG TARGETARCH
USER root
RUN if [ "$TARGETARCH" = "arm64" ]; then \
      apt-get update \
      && apt-get install -y --no-install-recommends libva2 libva-drm2 libdrm2 libxcb1 libxcb-shm0 libpulse0 \
      && rm -rf /var/lib/apt/lists/*; \
    fi
USER lucille
COPY lucille-all/target/lib/ /lucille/lib/

# ---------------------------------------------------------------------------------------------------
# server: lucille-core, the Admin API (and the Admin UI when built with -Padmin-ui), and the Solr, OpenSearch and
# Elasticsearch plugins. A smaller alternative to `all`, without the other plugins or the JDBC drivers.
#
# lucille-server's copy-dependencies build places every jar and its transitive runtime dependencies into target/lib, so
# Maven resolves one version of each library (Dropwizard and SolrJ would otherwise bring different Jetty versions).
#
# Unlike the other images, this one starts the Admin API by default (LUCILLE_ROLE=api):
#   docker run --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 lucille-server
# The UI is at http://localhost:8080/admin. DROPWIZARD_CONF defaults to the bundled /lucille/conf/api.yml (auth on,
# password read from LUCILLE_API_PASSWORD); mount your own and point DROPWIZARD_CONF at it to change it.
# To run a pipeline from a config file instead, set LUCILLE_ROLE=runner (or worker, indexer, worker-indexer) and
# LUCILLE_CONF.
# ---------------------------------------------------------------------------------------------------
FROM base AS server
LABEL description="Lucille Search ETL server image (lucille-core + Admin API/UI + Solr, OpenSearch and Elasticsearch)"
COPY --chown=lucille:lucille lucille-plugins/lucille-api/conf/api.yml /lucille/conf/api.yml
ENV DROPWIZARD_CONF="/lucille/conf/api.yml"
ENV LUCILLE_ROLE="api"
EXPOSE 8080
COPY lucille-server/target/lib/ /lucille/lib/

# ---------------------------------------------------------------------------------------------------
# core: lucille-core and lucille-logging only. The minimal image, and the default build target (last stage in this file).
# Unlike the all-plugins lib, lucille-core's target/lib holds only core's dependencies, so the core
# jar (lucille.jar, which carries the Runner main class) is copied in separately.
# ---------------------------------------------------------------------------------------------------
FROM base AS core
LABEL description="Lucille Search ETL base image (lucille-core only)"
COPY lucille-core/target/lucille.jar /lucille/lib/
COPY lucille-core/target/lib/ /lucille/lib/
COPY lucille-logging/target/lucille-logging.jar /lucille/lib/
COPY lucille-logging/target/lib/ /lucille/lib/
