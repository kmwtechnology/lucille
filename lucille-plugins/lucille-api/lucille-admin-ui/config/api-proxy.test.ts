// @vitest-environment node
import { describe, expect, it, vi } from "vitest"
import { EventEmitter } from "node:events"
import { apiProxyOptions, explainProxyError } from "./api-proxy"

function errno(code: string, message = "boom"): NodeJS.ErrnoException {
  return Object.assign(new Error(message), { code })
}

describe("explainProxyError", () => {
  it("explains a refused connection", () => {
    expect(explainProxyError(errno("ECONNREFUSED"))).toMatch(/Could not connect to the API/)
  })

  it("explains certificate rejections and names the fix", () => {
    for (const code of ["DEPTH_ZERO_SELF_SIGNED_CERT", "CERT_HAS_EXPIRED", "ERR_TLS_CERT_ALTNAME_INVALID"]) {
      const message = explainProxyError(errno(code))
      expect(message).toContain(code)
      expect(message).toContain("API_PROXY_INSECURE=true")
    }
  })

  it("falls back to a generic message without leaking the underlying error text", () => {
    const message = explainProxyError(errno("ECONNRESET", "read ECONNRESET 10.1.2.3:8443"))
    expect(message).toContain("ECONNRESET")
    expect(message).not.toContain("10.1.2.3")
  })

  it("handles an error with no code", () => {
    expect(explainProxyError(new Error("x"))).toContain("unknown error")
  })
})

describe("apiProxyOptions", () => {
  it("defaults to the plain HTTP API and verifies certificates", () => {
    const options = apiProxyOptions({})
    expect(options.target).toBe("http://localhost:8080")
    expect(options.secure).toBe(true)
    expect(options.changeOrigin).toBe(true)
  })

  it("uses VITE_API_TARGET when set", () => {
    expect(apiProxyOptions({ VITE_API_TARGET: "https://localhost:8443" }).target).toBe("https://localhost:8443")
  })

  it("skips certificate verification only for the exact value true", () => {
    expect(apiProxyOptions({ API_PROXY_INSECURE: "true" }).secure).toBe(false)
    for (const value of [undefined, "", "false", "1", "TRUE"]) {
      expect(apiProxyOptions({ API_PROXY_INSECURE: value }).secure).toBe(true)
    }
  })

  function attachHandler() {
    const proxy = new EventEmitter()
    const options = apiProxyOptions({})
    options.configure?.(proxy as never, options)
    return proxy
  }

  it("answers an upstream failure with a 502 and an explanation", () => {
    const proxy = attachHandler()
    const end = vi.fn()
    const res = { headersSent: false, writeHead: vi.fn().mockReturnValue({ end }) }
    proxy.emit("error", errno("ECONNREFUSED"), {}, res)
    expect(res.writeHead).toHaveBeenCalledWith(502, { "Content-Type": "text/plain" })
    expect(end).toHaveBeenCalledWith(expect.stringContaining("Could not connect to the API"))
  })

  it("does not write a second response when headers were already sent", () => {
    const proxy = attachHandler()
    const res = { headersSent: true, writeHead: vi.fn() }
    proxy.emit("error", errno("ECONNREFUSED"), {}, res)
    expect(res.writeHead).not.toHaveBeenCalled()
  })
})
