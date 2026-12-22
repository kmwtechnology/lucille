# Lucille Admin UI

A React + Vite single-page app for administering the Lucille API: browse and create configs,
start runs, and watch run and system status. It talks to the Lucille API's `/v1` endpoints and is
served by the API itself at `/admin` in packaged builds.

## Prerequisites

- **Node.js 24.10.0** (see [`.nvmrc`](./.nvmrc)). If you use `nvm`, run `nvm use` in this directory.
  The Maven build installs this exact version automatically, but for local `npm` work you need it
  on your PATH.
- The bundled **npm** (11.x) that ships with Node 24.

You only need Node/npm for day-to-day UI development. Building the UI jar with Maven (see
[Build as part of Lucille](#build-as-part-of-lucille)) installs its own Node, so no local Node is
required for that.

## Quick start (local development)

Local development needs two things running: the API, then the UI dev server.

> **Default settings.** By default the API serves
> plain HTTP on port 8080. See what changes when HTTPS is configured:
> [What changes when you run HTTPS](../README.md#what-changes-when-you-run-https).
>
> `conf/api.yml` also enables authentication by default and reads the password from
> `LUCILLE_API_PASSWORD`. The API will not start without it, and it is the password you sign in
> with. See
> [Auth Configuration](../README.md#auth-configuration) for how authentication is configured, including
> how to set the password and how to disable auth.

1. Start the API (any build; it does not need to include the UI). From `lucille-plugins/lucille-api`,
   after building the jar as described in the [API README](../README.md#running-the-api):

```bash
export LUCILLE_API_PASSWORD=<password>
java -Dconfig.file=conf/simple-config.conf -jar target/lucille-api-plugin.jar server conf/api.yml
```

2. Start the UI. From this directory (`lucille-plugins/lucille-api/lucille-admin-ui`):

```bash
npm ci          # install exact dependencies from package-lock.json
npm run dev     # start the Vite dev server with hot reload
```

The dev server prints a local URL (default `http://localhost:5173`). Open it in a browser.

### Talking to the API in dev

The app calls the API at `/v1/...` on the same origin. In development, Vite proxies `/v1` to a
locally running Lucille API (see [`vite.config.ts`](./vite.config.ts)):

```
/v1  ->  http://localhost:8080
```

So to exercise the UI against a live backend, start the Lucille API on port `8080` first, then run
`npm run dev`. Without the API running, pages that fetch data will show errors — that is expected.

If your API runs somewhere else, set `VITE_API_TARGET`, for example
`API_PROXY_INSECURE=true VITE_API_TARGET=https://localhost:8443 npm run dev` for an API running HTTPS
with a self-signed certificate. `API_PROXY_INSECURE=true` skips certificate verification, so use it for
local development only. See [What changes when you run HTTPS](../README.md#what-changes-when-you-run-https).
The proxy logic is in [`config/api-proxy.ts`](./config/api-proxy.ts).

The defaults for both variables are in [`.env`](./.env). To change them without a shell variable, put
your values in `.env.local` in this directory, which is git-ignored. A value set in the shell overrides
both files.

## Check the packaged UI (optional)

Normal UI work uses the dev server above and does not need this. Do it once if your change touches
routing, the `/admin` base path, API URLs, or auth, because the servlet, the base path and
same-origin behavior only exist when the API serves the UI. This mirrors a release (static assets at
`/admin`, no Vite proxy): build the API jar and the UI jar, then start the API with both on the
classpath.

From the repository root, build the API jar and the UI jar (Maven installs its own pinned Node for
the UI, so no local Node is needed), then start the API with both on the classpath. `conf/api.yml`
enables auth and reads the password from `LUCILLE_API_PASSWORD`, which is also what you sign in with.

```bash
mvn -B -Pshaded-plugin-jars -Padmin-ui -pl lucille-plugins/lucille-api,lucille-plugins/lucille-api/lucille-admin-ui -am package -DskipTests
cd lucille-plugins/lucille-api
export LUCILLE_API_PASSWORD=<password>
java -cp 'target/lucille-api-plugin.jar:lucille-admin-ui/target/lucille-admin-ui.jar' \
  com.kmwllc.lucille.api.APIApplication server conf/api.yml
```

That API only has `lucille-core`'s components. To get every plugin's components in the UI, run it
from `lucille-all`'s classpath instead (from the repository root, after `mvn clean install -DskipTests -Padmin-ui`):

```bash
java -cp 'lucille-all/target/lib/*' \
  com.kmwllc.lucille.api.APIApplication server lucille-plugins/lucille-api/conf/api.yml
```

Then open:

```
http://localhost:8080/admin
```

With `conf/https_api.yml` it is `https://localhost:8443/admin`.

Because the UI and API are now the same origin, the app's `/v1` calls hit the running API directly
(no proxy involved). Deep links and refreshes such as `http://localhost:8080/admin/configs/<id>`
work via the servlet's `index.html` fallback.

To rebuild after a UI change, re-run the build command and restart the API.

## Scripts

| Command | What it does |
|---|---|
| `npm run dev` | Start the Vite dev server with hot module reload. |
| `npm run build` | Type-check (`tsc -b`) and produce a production build in `dist/`. A type or syntax error fails this command. |
| `npm run preview` | Serve the already-built `dist/` locally to sanity-check a production build. |
| `npm test` | Run the Vitest unit/component suite once. |
| `npm run test:watch` | Run Vitest in watch mode while developing tests. |
| `npm run test:coverage` | Run the suite and emit a coverage report. |
| `npm run audit:report` | Print `npm audit` results. Non-blocking (never fails). |

## Testing

Tests use [Vitest](https://vitest.dev/) with [React Testing Library](https://testing-library.com/)
in a `jsdom` environment. They are unit and component tests — no network and no running API — so
they run fast and in isolation. Components and pages render against canned data with `fetch`
stubbed; the API itself is never started.

Coverage spans the logic-bearing surface of the app:

- **lib**: `utils` formatting/parsing, `validate-config` HOCON checks, and the `api` client.
- **hooks**: `use-fetch` (including polling), `use-pagination`, and the config/run mutation and
  health-status hooks.
- **components**: `run-status`, `pagination`, `config-summary`.
- **pages**: loading / error / empty / success render states for `configs`, `config-detail`,
  `run-detail`, and `dashboard`.

```bash
npm test              # one-shot, as CI runs it
npm run test:watch    # iterate locally
npm run test:coverage # with a coverage report
```

Test files live under `src/test/`, mirroring the `src/` layout they cover (for example
`src/lib/utils.ts` is tested by `src/test/lib/utils.test.ts`), as `*.test.ts` / `*.test.tsx`.
Shared setup is in `src/test/setup.ts`; reusable helpers (a `renderWithRouter` wrapper and a
`fetch` mock) live in `src/test/helpers/`. The dev server proxy settings are tested next to their
code, in `config/api-proxy.test.ts`.

## Build as part of Lucille

The UI is a Maven module (`lucille-admin-ui`) that is **off by default**. A plain `mvn verify` does
not build it, so Java-only work needs no Node toolchain. Add `-Padmin-ui` to include it in the build
(installs the pinned Node automatically):

```bash
# from the repository root
mvn -B -Padmin-ui -pl lucille-plugins/lucille-api/lucille-admin-ui verify
```

This runs, in order: install Node 24.10.0 locally, `npm ci`, a non-blocking `npm audit`,
`npm run build`, and the Vitest suite, then packages the built assets into the module jar.

## How it is served

The UI is served when `lucille-admin-ui.jar` (which carries the built assets under `admin/`) is on
the API's classpath. `AdminUiServlet` then serves them at:

```
http://<api-host>:8080/admin
```

The servlet falls back to `index.html` for client-side routes (for example
`/admin/configs/<id>`), so refreshing or deep-linking into the app works. When the UI jar is not on
the classpath, the API does not register the servlet and `/admin` is not served. The released
`lucille-server` Docker image includes both jars, and so does the `lucille-all` image (run it with
`LUCILLE_ROLE=api`), which also has every plugin.

## Project layout

```
src/
  App.tsx            # routes (react-router)
  main.tsx           # app entry
  components/        # shared UI components
  hooks/             # data-fetching and UI hooks
  lib/               # api client, helpers, config validation, constants
  pages/             # route screens (dashboard, configs, runs, ...)
  types/             # API response types
  test/              # Vitest setup and all test files, mirroring the src/ layout
```

Configuration lives in `vite.config.ts` (build `base: /admin`, dev `/v1` proxy, Vitest config) and
the `tsconfig*.json` files.
