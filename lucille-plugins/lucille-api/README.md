# Lucille API

## Running the API

1. Navigate into the `lucille-api` module
2. Run `mvn clean install -Pshaded-plugin-jars` to generate the runnable `target/lucille-api-plugin.jar` (the shaded jar is only built with the `shaded-plugin-jars` profile). This jar never contains the admin UI. Add `-Padmin-ui` to also build `lucille-admin-ui/target/lucille-admin-ui.jar`, which the Docker image (`lucille-server`) ships (needs network access for Node).

The API can be run locally or in a Docker container:

### Local Run

1. Replace the placeholders with your config file names or export them as environment variables. See [Configuration](#configuration) for more information
2. Auth is enabled in the default `conf/api.yml`, so export a password first: `export LUCILLE_API_PASSWORD=<password>`. See [Setting the password](#setting-the-password)
3. `java -jar target/lucille-api-plugin.jar server ${DROPWIZARD_CONF}`

### Admin UI

To work on the admin UI locally, run the API as above, then start the UI dev server (`npm ci` and `npm run dev` in `lucille-admin-ui`). See [`lucille-admin-ui/README.md`](lucille-admin-ui/README.md). No UI build step is needed.

In a deployment the UI is a separate jar, `lucille-admin-ui.jar`, and the API serves it at `/admin` when that jar is on its classpath. The `lucille-server` Docker image includes it.

### Dockerized Run

The API runs in the `lucille-server` Docker image, which also has the Solr, OpenSearch and Elasticsearch plugins. It is built from the root `Dockerfile`, not from this module.

1. From the repo root, build everything, including the admin UI jar, then create the image: `mvn clean install -DskipTests -Padmin-ui` and `docker build --target server -t lucille-server .`
2. Run the image, passing the auth password (required while auth is enabled): `docker run --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 lucille-server`. The image starts the API by default (`LUCILLE_ROLE=api`) with the config at `/lucille/conf/api.yml`.
3. To use your own config, mount it and set `DROPWIZARD_CONF`: `docker run --env DROPWIZARD_CONF=/mnt/conf/api.yml --env LUCILLE_API_PASSWORD=<password> -v <absolute-path-on-local-fs>/conf:/mnt/conf -p 8080:8080 lucille-server`. See [Configuration](#configuration) for more information

Or pull the published image: `kmwtechnology/lucille-server:<version>`. See [`doc/docker.md`](../../doc/docker.md).

### Running with every plugin

This module depends only on `lucille-core`. The `lucille-server` image adds the Solr, OpenSearch and Elasticsearch plugins. To have every plugin's connectors, stages and indexers available (in the API and the UI), use `lucille-all`, which bundles this API with every plugin:

- **From source:** run `mvn clean install -DskipTests -Padmin-ui` from the repo root, then, from the repo root:
  `java -cp 'lucille-all/target/lib/*' com.kmwllc.lucille.api.APIApplication server lucille-plugins/lucille-api/conf/api.yml`
- **Docker:** `docker run --env LUCILLE_ROLE=api --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 kmwtechnology/lucille-all:<version>`, or build it with `docker build --target all -t lucille-all .` from the repo root. See [`doc/docker.md`](../../doc/docker.md).

To add just one plugin instead, put its shaded jar (`-Pshaded-plugin-jars`) on the classpath next to this one.

### Upload Lucille Config
1. This should be a HOCON file
2. `curl -u user:${LUCILLE_API_PASSWORD} -X POST "http://localhost:8080/v1/config?name=my-config" -H "Content-Type: application/hocon" -d @${LUCILLE_CONF}` (drop `-u` if auth is disabled)
3. This will respond with a configId for your config
4. `name` is required, and must be unique. URL-encode it if it contains spaces. See "Config Names" in the [API docs](../../doc/site/content/en/docs/operations/api.md) for the full rules.

**Note:** Uploaded configs cannot resolve / use environment variables. 

### Run Lucille with the Config
1. `curl -u user:${LUCILLE_API_PASSWORD} -X POST http://localhost:8080/v1/run -H "Content-Type: application/json" -d '{"configId":"CONFIG_ID"}'`
2. You can do `curl -u user:${LUCILLE_API_PASSWORD} http://localhost:8080/v1/run` to check the status of your runs

## Available Endpoints

All requests are served from `localhost:8080` (or `localhost:8443` if HTTPS is enabled). When auth is enabled, every endpoint in 
the table requires Basic Auth credentials, except the liveness and readiness probes. The Dropwizard admin port (8081) is separate. It listens on `127.0.0.1` unless `bindHost` is set on the admin connector (see the "Admin port" section of the API operations docs, `doc/site/content/en/docs/operations/api.md`).

| Method | Path | Description | Body |
|--------|------|-------------|------|
| GET    | `/v1/livez`                          | Liveness probe — returns 200 if the process is running | — |
| GET    | `/v1/readyz`                         | Readiness probe — returns 200 once the app is ready to serve | — |
| GET    | `/v1/systemstats/metrics`            | Detailed metrics breakdown | — |
| POST   | `/v1/config?name=<name>`             | Register a new Lucille config under a unique name. Responds with a generated `configId` to use in `POST /v1/run`. You may store up to 10,000 Configs. | Full Lucille config as JSON (see [Upload Lucille Config](#upload-lucille-config)) |
| GET    | `/v1/config`                         | List all registered configs with their `configId`, `name` and `createdAt`, newest first | — |
| GET    | `/v1/config/{configId}`              | Get a specific registered config | — |
| DELETE    | `/v1/config/{configId}`              | Delete a specific config | — |
| POST   | `/v1/run`                            | Start a Lucille run using a previously registered config | `{"configId": "<uuid>", "removedConfigId": "<uuid>"}` |
| GET    | `/v1/run`                            | List all runs and their statuses | — |
| GET    | `/v1/run/{runId}`                    | Get details of a specific run. Results for the last 10,000 runs are available. | — |

If auth is enabled, add `-u <anyuser>:<password>` (the username is not validated, only the password). If HTTPS is enabled with a self-signed cert, also add `-k`:

```bash
curl -k -u user:${LUCILLE_API_PASSWORD} https://localhost:8443/v1/run
```

## Configuration

### API Configuration

The API Configuration file can be supplied via the `DROPWIZARD_CONF` environment variable. If building via Docker, this file should
reside in the `conf/` directory, or be mounted as volume when starting the Docker container (more details in Dockerfile).

### DropWizard Configuration

Dropwizard can be configured via the `conf/api.yml` file. Details about available parameters can be found
[here](https://www.dropwizard.io/en/stable/manual/configuration.html#man-configuration).

If configuration beyond what Dropwizard supplies is required, the functionality can be extended via the LucilleAPIConfiguration class.
Details on how can be found [here](https://www.dropwizard.io/en/stable/manual/configuration.html#man-configuration).

### Auth Configuration

Authentication is configured under the `auth` block. When `enabled: true`, every endpoint in the table above (the Dropwizard admin port is separate and listens on localhost by default) requires authentication.

When enabled, a request may authenticate with **either** of two schemes, interchangeably:

- **HTTP Basic** — send `Authorization: Basic <base64(user:password)>`. Intended for programmatic/`curl` access. A client using Basic never needs a token.
- **Bearer (JWT)** — obtain a short-lived token from `POST /v1/login` (with the password) and send it as `Authorization: Bearer <token>`. This is what the browser-based Admin UI uses for its login flow.

In other words, `basicAndBearer` does not require a caller to use Bearer — `curl` and other clients keep using Basic exactly as before. Bearer is simply *also* accepted so the Admin UI has a usable login.

| Property |            Description                |
|----------|-------------------------------------- |
| type     | required when `enabled` is `true`. Use `basicAndBearer` to accept both schemes. `basicAuth` is kept as a backward-compatible alias and behaves identically. |
| enabled  | `true` to require auth, `false` to disable |
| password | the password that Basic requests and the login endpoint must match. Supplied at runtime via the `LUCILLE_API_PASSWORD` environment variable (see below) — not hard-coded in the committed config. |

Note: Only the password is validated, so any non-empty username works for Basic.

#### Setting the password

The shipped `conf/api.yml` has auth **enabled** by default, and reads the password from an environment variable so no secret is committed:

```yaml
auth:
  type: "basicAndBearer"
  enabled: true
  password: ${LUCILLE_API_PASSWORD:-}
```

The `${LUCILLE_API_PASSWORD:-}` syntax is resolved at startup (Dropwizard's `SubstitutingSourceProvider`, wired in `APIApplication.initialize()`). If the variable is unset it resolves to an empty string.

Because auth is enabled, **`LUCILLE_API_PASSWORD` must be set to a non-blank value or the API will refuse to start** with
`auth.password must be set and not blank when auth.enabled is true.`

**Local run:** export the password in your shell before starting the server:

```bash
export LUCILLE_API_PASSWORD=password
java -Dconfig.file=conf/simple-config.conf -jar target/lucille-api-plugin.jar server conf/api.yml
```

**Docker:** pass the password to the container:

```bash
docker run --env LUCILLE_API_PASSWORD=<secret> -p 8080:8080 lucille-server
```

**Disabling auth:** to run without authentication (for example, local experimentation), set `enabled: false` in your config. You can
mount your own config and point `DROPWIZARD_CONF` at it; it can still use `${LUCILLE_API_PASSWORD}` or an injected value:

```bash
docker run --env LUCILLE_API_PASSWORD=<secret> \
  --env DROPWIZARD_CONF=/mnt/conf/api.yml \
  -v /host/conf:/mnt/conf -p 8080:8080 lucille-server
```

Do not commit a real password to `api.yml`.

### Local HTTPS Configuration

Add an `applicationConnectors` block to the `server:` section of your DropWizard yml config file:

```yaml
server:
  applicationConnectors:
    - type: https
      port: 8443
      keyStorePath: PATH_TO_JKS
      keyStorePassword: KEYSTORE_PASSWORD
      keyStoreType: JKS
```
We provide an example of this for you at conf/https_api.yml.

#### Local development (self-signed cert)

For local development you can generate a self-signed keystore. Run this from the `lucille-plugins/lucille-api/` directory so the file lands at `conf/keystore.jks` (matching the `keyStorePath` in `https_api.yml`):

```bash
keytool -genkeypair -alias dw-server -keyalg RSA -keysize 2048 \
  -storetype JKS -keystore PATH_TO_JKS -storepass KEYSTORE_PASSWORD \
  -validity 365 -dname "CN=localhost, OU=Dev, O=Local, L=., ST=., C=US" \
  -ext san=dns:localhost,ip:127.0.0.1
```

The `-ext san=...` is necessary, or else Jetty's SNI host check rejects requests to `localhost` with `400 Invalid SNI`. As an alternative to embedding SANs, you can disable the SNI check on the connector:

```yaml
    - type: https
      port: 8443
      keyStorePath: PATH_TO_JKS
      keyStorePassword: KEYSTORE_PASSWORD
      disableSniHostCheck: true
```

`conf/https_api.yml` reads the auth password from `LUCILLE_API_PASSWORD`, so export it before starting the server (the API will not start without it). Hit endpoints with `-k` (skip cert verification, since the cert isn't in any trust store) and `-u <anyuser>:<password>`:

```bash
export LUCILLE_API_PASSWORD=<password>
curl -k -u user:${LUCILLE_API_PASSWORD} "https://localhost:8443/v1/config?name=my-config" -H "Content-Type: application/json" -d @${LUCILLE_CONF}
```

#### What changes when you run HTTPS

The rest of the documentation assumes plain HTTP on port 8080. Start the API with `conf/https_api.yml` instead to run HTTPS:

```bash
java -jar target/lucille-api-plugin.jar server conf/https_api.yml
```

**Ports and URLs**
- The API, Swagger and the admin UI are all served on `https://localhost:8443`, for example `https://localhost:8443/admin`.
- Port 8080 is not served. Replace `http://localhost:8080` with `https://localhost:8443` in the examples.
- The certificate is self-signed, so browsers show a warning and `curl` needs `-k`.

**Admin UI dev server**
- Point the dev server's proxy at the HTTPS API. The self-signed certificate fails verification, so also set `API_PROXY_INSECURE=true` for local development:
  ```bash
  API_PROXY_INSECURE=true VITE_API_TARGET=https://localhost:8443 npm run dev
  ```
- Without `API_PROXY_INSECURE`, the proxy verifies the certificate. If it is rejected, the dev server returns a 502 that names the problem.
- Only the connection from the dev server to the API is HTTPS. The dev server itself is plain HTTP, for example `http://localhost:5173/admin`.

**Dropwizard admin port**
- This is a separate port (default `8081`) for metrics and health checks, not the admin UI.
- `https_api.yml` leaves it as plain HTTP, so it is not encrypted.
- A second API on the same machine fails to start because both bind `8081`. Set a different port under `adminConnectors` to avoid this.

**Docker**
- The image exposes only 8080. Mount a keystore and an HTTPS config, set `DROPWIZARD_CONF` to it, and publish the port with `-p 8443:8443`.

#### Production HTTPS
For a real deployment you want a CA-issued cert, the strict defaults turned back on, and secrets out of the YAML file.

### Preventing Concurrent Runs
You can prevent concurrent runs of the same Config with the `preventConcurrentRuns` option:

```yaml
preventConcurrentRuns: true
```


Concurrent runs of the same Config are allowed by default. When this option is enabled, each configId may only be used for one run at a time.
In other words, requests that would create concurrent runs with the same configId will fail.

### Preset (Lucille) Configuration
In your API configuration, you can declare a path to a directory containing _Lucille_ configurations you would like to be loaded 
during initialization of the API.

```yaml
presetConfig:
  configDirectoryPath: /path/to/my/configs
```

The provided path **must** be a directory. Only `.conf`, `.json`, and `.hocon` files in this directory will be considered.

In lieu of a UUID, preset configs will be keyed by their filename, including their file extension (e.g. `config1.conf`).

Preset configs, but **not uploaded configs**, can use environment variables / `include` other configs as normal. It may be good practice 
to place these "included" configs in another directory so they are not loaded by the Lucille API as their own preset configs.

**Note:** Environment variables for preset configs are resolved _once_ during the initialization of the API. They are not reevaluated 
while the API is in use.

## Logging

The API logs through Log4j2 with Lucille's default configuration (`lucille-log4j2.xml` from `lucille-logging`), the same as the CLI and the `lucille` Docker image: console output plus files under `./log/` (`/lucille/log` in the Docker images). Pipelines started through the API log the same way.

- **Custom configuration:** pass `-Dlog4j2.configurationFile=/path/to/log4j2.xml`. Without it, the API uses the bundled `classpath:lucille-log4j2.xml`.
- **Docker image:** `lucille-server` ships an editable copy at `/lucille/conf/log4j2.xml` and writes log files to `/lucille/log`. Set `LUCILLE_LOG4J_CONF` to use a different file.

### Why Logback is on the classpath too

Dropwizard depends on Logback directly, so `logback-classic` stays on the classpath even though the API doesn't log through it. With two SLF4J providers present, `APIApplication` selects Log4j2 by setting `slf4j.provider` (and a default `log4j2.configurationFile`) before its logger is created, unless you set either property yourself. Because Log4j2 is the backend, `api.yml` keeps `logging: type: external`, Dropwizard's `logging:` block does not configure anything, and Dropwizard's `log-level` admin task does not work. Set levels in `log4j2.xml` instead.

### Tests

Dropwizard's test support (`ResourceExtension`, `DropwizardAppExtension`) bootstraps Logback directly and fails with errors such as `Unable to acquire the logger context` if Log4j2 is the provider. The module's surefire configuration therefore sets `slf4j.provider` to Logback for tests. If you run the tests outside Maven, pass `-Dslf4j.provider=ch.qos.logback.classic.spi.LogbackServiceProvider`.

**Note**: The API will only store details for the last 10,000 runs. If you need this information,
you will need to persist it yourself. Similarly, only 10,000 configs can be stored by the API.

## Development

Any functionality exposed by the Admin API should be mirrored by an internal API in lucille-core which handles all of the logic.
Currently, this internal API class is the `RunnerManager`, but future expansions could require more classes. Business logic should
not go in the `lucille-api` module and should all be contained within `lucille-core`.

### Authentication

New endpoints are authenticated automatically. `RequireAuthDynamicFeature`, registered once in `APIApplication`, applies the auth
filter to every resource method Jersey registers, so there is no check to write inside an endpoint and nothing to add to it. 

To make an endpoint reachable without credentials, annotate its method or class with `@AuthNotRequired` and add its path to
`PUBLIC_ENDPOINTS` in `APIAuthCoverageTest`. That test requests every registered endpoint without credentials and fails if one that
is not on the list responds, so an endpoint cannot be left unauthenticated by accident. Resources declared outside this module, such
as those serving Swagger, cannot be annotated and are exempted by package in `AUTH_EXEMPT_PACKAGES` instead.
