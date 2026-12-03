/// <reference types="vitest/config" />
import path from "path"
import tailwindcss from "@tailwindcss/vite"
import react from "@vitejs/plugin-react"
import { defineConfig } from "vite"

// Where the dev server proxies /v1. Set VITE_API_TARGET to reach an API running HTTPS, for example
// VITE_API_TARGET=https://localhost:8443 npm run dev
const apiTarget = process.env.VITE_API_TARGET ?? "http://localhost:8080"

// The proxy verifies the API's HTTPS certificate. A local API usually has a self-signed one, so set
// API_PROXY_INSECURE=true to skip verification. Use it for local development only.
const verifyCertificate = process.env.API_PROXY_INSECURE !== "true"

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
      "/v1": {
        target: apiTarget,
        changeOrigin: true,
        secure: verifyCertificate,
      },
    },
  },
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: ["./src/test/setup.ts"],
    css: true,
    include: ["src/**/*.{test,spec}.{ts,tsx}"],
  },
})
