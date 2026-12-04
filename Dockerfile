# Single multi-stage Dockerfile for both Lucille images:
#
#   lucille       (core only)        -> docker build -t lucille:latest .              (default; builds the `core` stage)
#   lucille-all   (all plugins)      -> docker build --target all -t lucille-all:latest .
#
# Run `mvn clean install` first so each stage's target/lib exists. The `core` stage is intentionally
# the LAST stage in this file so that a plain `docker build .` (no --target) produces the minimal core
# image; building the larger all-plugins image is an explicit opt-in via `--target all`.

# ---------------------------------------------------------------------------------------------------
# Shared base: everything the two images have in common (JRE, working dir, config dir, user, env,
# entrypoint). The only thing the image stages add is which set of jars lands on /lucille/lib.
# ---------------------------------------------------------------------------------------------------
FROM eclipse-temurin:21-jre AS base

LABEL maintainer="kmwtechnology"

# Create a standard working directory
WORKDIR /lucille

# remove pebble due to CVE with go. unused.
RUN apt-get update && apt-get upgrade -y && rm -f /usr/bin/pebble /bin/pebble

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
# LUCILLE_ROLE: which Lucille component to run: runner, worker, indexer or worker-indexer. Defaults to runner (which is the component to use for local runs)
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
# Parquet, Tika, OCR, Jlama, entity-extraction, video), plus the PostgreSQL, MySQL, MariaDB and SQL Server
# JDBC drivers.
#
# Note: this image is large (lucille-video bundles native ffmpeg/OpenCV for every platform) and is
# tied to one CPU architecture, because lucille-jlama resolves its native library to the architecture
# this image is BUILT on. Build it on (or cross-build it for) the architecture you will run it on, or
# the Jlama stage will fail to load its native code.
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
COPY lucille-all/target/lib/ /lucille/lib/

# JDBC drivers: the newest release of each at build time
USER root
RUN set -eu; \
    repo=https://repo1.maven.org/maven2; \
    fetch() { \
      path=$1; artifact=${path##*/}; \
      version=$(curl -fsSL "$repo/$path/maven-metadata.xml" \
        | sed -n 's:.*<version>\(.*\)</version>.*:\1:p' | grep -E "$2" | sort -V | tail -n 1); \
      [ -n "$version" ]; \
      jar="$artifact-$version.jar"; \
      curl -fsSL -o "/lucille/lib/$jar" "$repo/$path/$version/$jar"; \
      echo "$(curl -fsSL "$repo/$path/$version/$jar.sha1" | cut -c1-40)  /lucille/lib/$jar" | sha1sum -c -; \
    }; \
    fetch org/postgresql/postgresql '^[0-9]+\.[0-9]+\.[0-9]+$'; \
    fetch com/mysql/mysql-connector-j '^[0-9]+\.[0-9]+\.[0-9]+$'; \
    fetch org/mariadb/jdbc/mariadb-java-client '^[0-9]+\.[0-9]+\.[0-9]+$'; \
    fetch com/microsoft/sqlserver/mssql-jdbc '^[0-9]+\.[0-9]+\.[0-9]+\.jre11$'
USER lucille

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
