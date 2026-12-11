import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5175,
    proxy: {
      "/api": { target: "http://127.0.0.1:8100", changeOrigin: true },
      "/health": { target: "http://127.0.0.1:8100", changeOrigin: true },
      "/ready": { target: "http://127.0.0.1:8100", changeOrigin: true },
    },
  },
  test: {
    globals: true,
    environment: "jsdom",
    setupFiles: "./src/setupTests.ts",
  },
});
