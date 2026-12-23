---
title: REST API
weight: 9
date: 2025-06-09
description: >
  HTTP REST API for managing Lucille configs and triggering runs without the CLI.
---

The `lucille-api` plugin adds an HTTP REST API built on [Dropwizard](https://www.dropwizard.io/) that allows managing configs and triggering runs over HTTP rather than via the CLI. It includes a Swagger UI and password authentication, which is on by default (see [Authentication](#authentication)).

**Current limitation:** The REST API launches all runs in local mode (in-memory queues, Workers and Indexer as threads within the API server's JVM). It cannot currently trigger a distributed Kafka-based ingest. If you need distributed mode, use the CLI Runner with `-distributed`.

**Maven dependency:**
```xml
<dependency>
  <groupId>com.kmwllc</groupId>
  <artifactId>lucille-api</artifactId>
  <version>${lucille.version}</version>
</dependency>
```

---

## Starting the API Server

The API uses a Dropwizard YAML configuration file. An example config is provided at [`lucille-plugins/lucille-api/conf/api.yml`](https://github.com/kmwtechnology/lucille/blob/main/lucille-plugins/lucille-api/conf/api.yml). It turns authentication on, so set `LUCILLE_API_PASSWORD` before you start the server, or it refuses to start (see [Authentication](#authentication)).

With Docker:

```bash
docker run --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 kmwtechnology/lucille-server:VERSION.0
```

From source, build the shaded API JAR, then run it from the `lucille-api` module:

```bash
mvn clean install -DskipTests -Pshaded-plugin-jars
cd lucille-plugins/lucille-api
export LUCILLE_API_PASSWORD=<password>
java -jar target/lucille-api-plugin.jar server conf/api.yml
```

The server listens on port `8080` by default, over plain HTTP. For HTTPS, see [What changes when you run HTTPS](https://github.com/kmwtechnology/lucille/blob/main/lucille-plugins/lucille-api/README.md#what-changes-when-you-run-https). Swagger UI is available at `http://localhost:8080/swagger`.

### Logging

The API logs through Log4j2 with Lucille's default configuration, the same as the CLI and the `lucille` Docker image: console output plus files under `./log/`, relative to the directory the API was started in. Pipelines started through the API log the same way. To use your own configuration, pass `-Dlog4j2.configurationFile=/path/to/log4j2.xml`; in the `lucille-server` and `lucille-all` Docker images, edit `/lucille/conf/log4j2.xml` or set `LUCILLE_LOG4J_CONF`. See [Logging Setup]({{< relref "docs/operations/logging" >}}).

### Using a Plugin

The `lucille-api-plugin.jar` bundles `lucille-core`, `lucille-logging` and Dropwizard, but no other plugins.
Lucille discovers indexer types from the classpath, so making a plugin indexer available to the API is just a matter of putting the plugin JAR on the classpath.
`java -jar` ignores any other JARs on the classpath, so use `-cp` with the main class and append the plugin's shaded JAR. Here is an example for OpenSearch:

Build the plugin's shaded JAR first with the `shaded-plugin-jars` profile, e.g.:

```bash
mvn -pl lucille-plugins/lucille-opensearch,lucille-plugins/lucille-api -am -Pshaded-plugin-jars package -DskipTests
```

```bash
export LUCILLE_API_PASSWORD=<password>
java \
  -cp 'lucille-plugins/lucille-api/target/lucille-api-plugin.jar:lucille-plugins/lucille-opensearch/target/lucille-opensearch-plugin.jar' \
  com.kmwllc.lucille.api.APIApplication server lucille-plugins/lucille-api/conf/api.yml
```

### Using Every Plugin

To have every plugin available, use the classpath `lucille-all` assembles, which includes the API (and the Admin UI when built with `-Padmin-ui`):

```bash
mvn clean install -DskipTests -Padmin-ui
java -cp 'lucille-all/target/lib/*' \
  com.kmwllc.lucille.api.APIApplication server lucille-plugins/lucille-api/conf/api.yml
```

The `lucille-all` Docker image runs the API the same way when started with `LUCILLE_ROLE=api`. The `lucille-server` image starts the API by default, with the Solr, OpenSearch and Elasticsearch plugins. See [UI]({{< relref "docs/operations/deployment/ui#choosing-which-components-are-available" >}}).
---

## Admin UI (optional)

The `lucille-api` plugin has an optional React admin UI for browsing configs, starting runs, and
watching run and system status in a browser. It ships as a separate jar, `lucille-admin-ui.jar`, and
is served at `/admin` whenever that jar is on the API's classpath. The API jar itself never contains
the UI, and a standard build does not need a Node toolchain.

- **Without the UI**: run the API as shown above. `/admin` is not served.
- **With the UI**: build with `-Padmin-ui` to also build the UI jar, and put it on the classpath next to the API jar.

```bash
mvn clean install -Pshaded-plugin-jars -Padmin-ui
java -cp 'lucille-plugins/lucille-api/target/lucille-api-plugin.jar:lucille-plugins/lucille-api/lucille-admin-ui/target/lucille-admin-ui.jar' \
  com.kmwllc.lucille.api.APIApplication server lucille-plugins/lucille-api/conf/api.yml
```

The released `lucille-server` Docker image includes both jars, so the UI is available out of the box. The `lucille-all` image also includes them, along with every plugin, when started with `LUCILLE_ROLE=api`.
Maven users can add the `com.kmwllc:lucille-admin-ui` dependency (version managed by `lucille-bom`) alongside `lucille-api`.
To work on the UI, run the API on its own and start the UI with `npm run dev`.

For setting the admin password, signing in, and running with Docker, see [UI]({{< relref "docs/operations/deployment/ui" >}}).

---

## Authentication

The shipped `conf/api.yml` enables authentication and reads the password from the `LUCILLE_API_PASSWORD` environment variable:

```yaml
auth:
  type: "basicAndBearer"
  enabled: true
  password: ${LUCILLE_API_PASSWORD:-}
```

If `LUCILLE_API_PASSWORD` is unset or blank, the API refuses to start with `auth.password must be set and not blank when auth.enabled is true.`

While auth is enabled, every `/v1` endpoint except `/v1/livez`, `/v1/readyz`, `/v1/login` and `/v1/auth-info` requires credentials. The Swagger UI (`/swagger`) and the Admin UI page (`/admin`) load without them. A request can authenticate with either scheme:

- **HTTP Basic:** `Authorization: Basic <base64(user:password)>`, e.g. `curl -u admin:<password> ...`. Only the password is checked; any non-empty username works.
- **Bearer token:** `POST /v1/login` with `{"password": "<password>"}` returns `{"token": "<jwt>"}`. Send it as `Authorization: Bearer <jwt>`. Tokens expire after 4 hours and are invalidated when the API restarts. This is the flow the Admin UI uses.

```bash
curl -X POST http://localhost:8080/v1/login -H "Content-Type: application/json" -d '{"password": "<password>"}'
```

Over plain HTTP the password and tokens travel unencrypted, and the API logs a warning at startup. Configure an HTTPS connector (see the example `conf/https_api.yml`) or terminate TLS in front of the API.

To turn authentication off for local experimentation, set `enabled: false` under `auth` in a copy of `conf/api.yml`. `GET /v1/auth-info` reports which mode the API is in.

### Admin port

Dropwizard also serves an admin servlet on port 8081. It exposes metrics, thread dumps, health checks and tasks such as `gc`, and it has no authentication. 
The settings above do not cover it. The API binds it to `127.0.0.1` when `server.adminConnectors` has no `bindHost`, and the shipped `conf/api.yml` and `conf/https_api.yml` set `bindHost: 127.0.0.1` explicitly. 
To reach it from another host, set `bindHost` (for example `0.0.0.0`) on the admin connector on a network you trust. 
This requires `server.type: default`. With `type: simple` the admin servlet shares the application port and cannot be bound separately. 
Nothing in the API or the Admin UI uses this port, and `GET /v1/systemstats/metrics` serves metrics on the authenticated port.

---

## Endpoints

All endpoints are under the `/v1` prefix. Endpoints marked **auth** require credentials while authentication is enabled.

### Config Management

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/config?name=<name>` | **auth.** Create a config with the given [name](#config-names). Submit the config as JSON (`Content-Type: application/json`) or HOCON (`application/hocon`). Returns its `configId` (a UUID), `name` and `createdAt`. Up to 10,000 configs can be stored. |
| `GET` | `/v1/config` | **auth.** List all stored configs as an array, newest first. |
| `GET` | `/v1/config/{configId}` | **auth.** Retrieve a specific config by ID. |
| `DELETE` | `/v1/config/{configId}` | **auth.** Delete a specific config by ID. |

Both `GET` endpoints return each config with its ID, name and creation time:

```json
{
  "configId": "fca83cb6-c2c2-4cbf-93ef-41c08d5d4b58",
  "name": "nightly-crawl",
  "createdAt": "2026-12-16T18:04:11.123456Z",
  "config": {"connectors": [], "pipelines": [], "indexer": {}}
}
```

#### Config Names

Every config has a name, which identifies it in the Admin UI and can't be changed. A name must:

- be 1 to 100 characters long, not counting leading and trailing spaces, which are removed
- start with a letter or digit, and contain only letters, digits, spaces, `-`, `_` and `.`
- be unique among the stored configs, ignoring case. The name of a deleted config can be used again.

URL-encode the name in the request, for example `?name=nightly%20crawl`. Runs record the name as `configName`, and keep it if the config is deleted.

**Note:** Uploaded configs cannot resolve / use environment variables or `include` other files.

### Run Management

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/run` | **auth.** Start a run. Request body: `{"configId": "<uuid>"}`. Returns `RunDetails`. |
| `GET` | `/v1/run` | **auth.** List all runs and their status. |
| `GET` | `/v1/run/{runId}` | **auth.** Get details for a specific run. Details for the last 10,000 runs are stored. |

`startTime` and `endTime` are ISO-8601 strings, and `endTime` is `null` until the run has finished.

### Authentication

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/login` | Exchange the password for a bearer token. Request body: `{"password": "<password>"}`. Returns `{"token": "<jwt>"}`; 401 if the password is wrong. |
| `GET` | `/v1/auth-info` | Whether authentication is enabled: `{"authEnabled": true}`. |

### Health and Observability

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/livez` | Liveness check — returns 200 if the service is running. |
| `GET` | `/v1/readyz` | Readiness check — returns 200 if the service is ready. |
| `GET` | `/v1/systemstats/metrics` | **auth.** Dropwizard Codahale metrics registry as JSON. |

### Errors

Every error response is JSON in one shape, the same one Dropwizard uses for unknown paths and malformed request bodies:

```json
{"code": 404, "message": "No run with the given ID was found."}
```

`code` equals the HTTP status. `details` is added only when there is something to report. Clients can read `message` for any non-2xx response.

| Endpoint | Status | Meaning |
|---|---|---|
| `POST /v1/config` | 400 | The name is missing or invalid, or the config does not parse, uses an `include` or environment variable, or fails validation. |
| | 409 | A config with that name already exists, or the config store is full (10,000 configs). |
| `GET`, `DELETE /v1/config/{configId}` | 404 | No config has that ID. |
| `POST /v1/run` | 400 | The request body or `configId` is missing. |
| | 404 | No config has that `configId`. |
| | 409 | The config is locked by a run in progress (with `preventConcurrentRuns`). |
| | 500 | Unexpected failure. The cause is logged, not returned. |
| `GET /v1/run/{runId}` | 404 | No run has that ID. |
| `POST /v1/login` | 401 | Wrong password. |
| any authenticated endpoint | 401 | Missing or invalid credentials. |

---

## Typical Workflow

1. `POST /v1/config?name=<name>` with your config — receive a `configId`.
2. `POST /v1/run` with `{"configId": "<uuid>"}` — receive a `runId`.
3. `GET /v1/run/{runId}` — poll for run status until complete.

```bash
curl -u admin:<password> -X POST "http://localhost:8080/v1/config?name=my-config" -H "Content-Type: application/hocon" --data-binary @my-config.conf
curl -u admin:<password> -X POST http://localhost:8080/v1/run -H "Content-Type: application/json" -d '{"configId": "<configId>"}'
curl -u admin:<password> http://localhost:8080/v1/run/<runId>
```

Drop `-u` if authentication is disabled.

---

## Configuring the API

It is important to draw a distinction between configuration for the Lucille API and configuration for Lucille (a Lucille run).
Configuration for the Lucille API takes the form of a `.yml` file and controls an instance of the API. Within the API,
you'll upload your Lucille Configs (as HOCON or JSON) to ultimately run them.

### Preset Configs

You can update your Lucille API configuration to define a directory containing preset Configs you would like to be loaded
upon initialization of the Lucille API. 

```yaml
presetConfig:
  configDirectoryPath: /path/to/my/configs
```

The provided path **must** be a directory. Only `.conf`, `.json`, and `.hocon` files in this directory will be considered. Instead of a UUID,
configs loaded this way are keyed by their filename, including their file extension (e.g. `config1.conf`). The filename is also the
config's name, and `createdAt` is when the API loaded it. Filenames can contain characters that other config names can't, but must
still be unique ignoring case: the API does not start if the directory contains, for example, both `prod.conf` and `Prod.conf`.

Preset configs can use environment variables / `include` other configs as normal. It may be good practice to place these "included"
configs in another directory so they are not loaded by the Lucille API as their own preset configs.

---

### Concurrent Runs

You can prevent concurrent runs of the same Config with the `preventConcurrentRuns` option:

```yaml
preventConcurrentRuns: true
```

Concurrent runs of the same Config are allowed by default. When this option is enabled, each configId may only be used for one run at a time.
In other words, requests that would create concurrent runs with the same configId will fail.
