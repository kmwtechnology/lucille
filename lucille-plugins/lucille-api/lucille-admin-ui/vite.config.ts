/// <reference types="vitest/config" />
import path from "path"
import tailwindcss from "@tailwindcss/vite"
import react from "@vitejs/plugin-react"
import { defineConfig } from "vite"
import { apiProxyOptions } from "./config/api-proxy"

export default defineConfig({
  plugins: [react(), tailwindcss()],
  base: "/admin",
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  server: {
    proxy: {
      // VITE_API_TARGET and API_PROXY_INSECURE are documented in config/api-proxy.ts
      "/v1": apiProxyOptions(process.env),
    },
  },
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: ["./src/test/setup.ts"],
    css: true,
    include: ["src/**/*.{test,spec}.{ts,tsx}", "config/**/*.test.ts"],
  },
})
