// Tests the config name format rules, which mirror the server's.
import { describe, it, expect } from "vitest"
import { validateConfigName } from "@/lib/validate-config-name"

describe("validateConfigName", () => {
  it.each(["a", "7", "Nightly SharePoint_crawl-v1.2", "  padded  ", "a".repeat(100)])("accepts %j", (name) => {
    expect(validateConfigName(name)).toEqual({ valid: true })
  })

  it.each(["", "   ", "-leading", ".leading", "a/b", "a\nb", "café", "a".repeat(101)])("rejects %j", (name) => {
    expect(validateConfigName(name).valid).toBe(false)
  })
})
