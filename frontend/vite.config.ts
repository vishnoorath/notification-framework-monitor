import path from "node:path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  server: {
    port: 5173,
    // Proxy backend endpoints so the SPA doesn't need CORS in dev.
    proxy: {
      "/api": "http://localhost:5080",
      "/healthz": "http://localhost:5080",
      "/swagger": "http://localhost:5080",
    },
  },
});
