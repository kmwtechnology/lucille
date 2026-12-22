import type { ProxyOptions } from "vite"

/** Dev server proxy to the Lucille API. Used only by vite.config.ts, never by the built app. */

const DEFAULT_API_TARGET = "http://localhost:8080"

const CERTIFICATE_ERRORS = new Set([
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "CERT_HAS_EXPIRED",
])

/**
 * Turns a proxy failure into a message that says what to check. The message leaves out the
 * underlying error text and addresses. The dev server log has the details.
 */
export function explainProxyError(err: NodeJS.ErrnoException): string {
  const code = err.code ?? ""
  if (code === "ECONNREFUSED") {
    return "Could not connect to the API. Check that it is running and that the protocol and port match VITE_API_TARGET."
  }
  if (CERTIFICATE_ERRORS.has(code) || code.startsWith("ERR_TLS")) {
    return (
      `The API's certificate was rejected (${code}). For a self-signed local certificate, set ` +
      "API_PROXY_INSECURE=true (local development only), or point NODE_EXTRA_CA_CERTS at the certificate."
    )
  }
  return `Could not proxy to the API (${code || "unknown error"}). See the dev server log for details.`
}

/**
 * The Vite proxy entry for /v1.
 *
 * VITE_API_TARGET sets where the API is (default http://localhost:8080). The proxy verifies the API's
 * HTTPS certificate unless API_PROXY_INSECURE is exactly "true", which a local API with a self-signed
 * certificate needs. Use that for local development only. Upstream failures become a 502 with an
 * explanation.
 */
export function apiProxyOptions(env: {
  VITE_API_TARGET?: string | undefined
  API_PROXY_INSECURE?: string | undefined
}): ProxyOptions {
  return {
    target: env.VITE_API_TARGET || DEFAULT_API_TARGET,
    changeOrigin: true,
    secure: env.API_PROXY_INSECURE !== "true",
    configure: (proxy) => {
      proxy.on("error", (err, _req, res) => {
        if ("writeHead" in res && !res.headersSent) {
          res.writeHead(502, { "Content-Type": "text/plain" }).end(explainProxyError(err))
        }
      })
    },
  }
}
