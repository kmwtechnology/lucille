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

The API is intended to be deployed only in a trusted internal network, so don't expose it to the public internet. It does not limit failed sign-in attempts, so anyone who can reach it can keep guessing the password.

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
| `POST` | `/v1/config` | **auth.** Submit a config as JSON (`Content-Type: application/json`) or HOCON (`application/hocon`). Returns a `configId` UUID. Up to 10,000 configs can be stored. |
| `GET` | `/v1/config` | **auth.** List all stored configs. |
| `GET` | `/v1/config/{configId}` | **auth.** Retrieve a specific config by ID. |
| `DELETE` | `/v1/config/{configId}` | **auth.** Delete a specific config by ID. |

**Note:** Uploaded configs cannot resolve / use environment variables or `include` other files.

### Run Management

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/run` | **auth.** Start a run. Request body: `{"configId": "<uuid>"}`. Returns the new run, in the [run response](#run-response) shape. |
| `GET` | `/v1/run` | **auth.** List all runs and their status. |
| `GET` | `/v1/run/{runId}` | **auth.** Get details for a specific run. Details for the last 10,000 runs are stored. |

#### Run response

`POST /v1/run` and `GET /v1/run/{runId}` return one run, and `GET /v1/run` returns a list of them. A finished run looks like this:

```json
{
  "runId": "0b0c6f5e-3f0a-4a53-9a57-2f6f3f1d8c11",
  "configId": "9d2e7c1a-6b4f-4e0e-8d53-1c0a5b7e4a92",
  "startTime": "2026-12-22T14:48:00.123Z",
  "endTime": "2026-12-22T14:48:12.468Z",
  "runResult": {
    "status": true,
    "hasFailingDocs": true,
    "message": "RUN SUMMARY: Partial success. 1/1 connectors complete. Some docs failed.\n\nconnector1: complete. 7 docs succeeded. 2 docs FAILED. 1 docs dropped. Time: 12.30 secs.",
    "connectorResults": [
      {"connectorName": "connector1", "status": true, "numSucceeded": 7, "numFailed": 2, "numDropped": 1}
    ]
  },
  "runType": "LOCAL",
  "done": true,
  "error": null
}
```

| Field | Description |
|---|---|
| `runId`, `configId` | The run, and the config it was started with. |
| `startTime`, `endTime` | ISO-8601 strings. `endTime` is `null` until the run has finished. |
| `runResult` | The outcome of the run. `null` while the run is in progress, or if it failed before producing one. |
| `runType` | The type of run. The API launches `LOCAL` runs. |
| `done` | Whether the run has finished, successfully or not. |
| `error` | Why the run failed before producing a `runResult`: `className`, `message`, `rootCauseClassName` and `rootCauseMessage`. Otherwise `null`. |

The fields of `runResult`:

| Field | Description |
|---|---|
| `status` | Whether the run succeeded. |
| `hasFailingDocs` | Whether any document failed. When `status` is also `true`, the run is a partial success. |
| `message` | Human-readable run summary. |
| `connectorResults` | One entry per connector that ran, in order: `connectorName`, `status`, `numSucceeded`, `numFailed` and `numDropped`. |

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
| `POST /v1/config` | 400 | The config does not parse, uses an `include` or environment variable, or fails validation. |
| | 409 | The config store is full (10,000 configs). |
| `GET`, `DELETE /v1/config/{configId}` | 404 | No config has that ID. |
| `POST /v1/run` | 400 | The request body or `configId` is missing. |
| | 404 | No config has that `configId`. |
| | 409 | The config is locked by a run in progress (with `preventConcurrentRuns`). |
| | 500 | Unexpected failure. The cause is logged, not returned. |
| `GET /v1/run/{runId}` | 404 | No run has that ID. |
| `POST /v1/login` | 401 | Wrong password. |
| any authenticated endpoint | 401 | Missing or invalid credentials. |
| any endpoint | 413 | The request body is larger than `maxRequestBodySize` (1 MiB by default). |

---

## Typical Workflow

1. `POST /v1/config` with your config — receive a `configId`.
2. `POST /v1/run` with `{"configId": "<uuid>"}` — receive a `runId`.
3. `GET /v1/run/{runId}` — poll for run status until complete.

```bash
curl -u admin:<password> -X POST http://localhost:8080/v1/config -H "Content-Type: application/hocon" --data-binary @my-config.conf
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
configs loaded this way are keyed by their filename, including their file extension (e.g. `config1.conf`).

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

---

### Request Size Limit

Request bodies over 1 MiB are rejected. To change the limit, set `maxRequestBodySize` at the top level of the API's YAML file:

```yaml
maxRequestBodySize: 5MiB
```

A larger request gets a 413 with the message `Request body is too large.`, whether or not it declares its size in `Content-Length`.
