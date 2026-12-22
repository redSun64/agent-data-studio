import path from "node:path";
import { createRequire } from "node:module";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const resolve = createRequire(import.meta.url).resolve;
const monacoEntry = resolve("monaco-editor", { paths: [resolve("@monaco-editor/react")] });
const monacoMin = path.resolve(path.dirname(monacoEntry), "..");
if (path.basename(monacoMin) !== "min") {
  throw new Error("Unexpected Monaco distribution layout");
}

// The AMD loader imports worker entry points even for SQL. Ship Monaco's complete min distribution.
export default defineConfig({
  publicDir: monacoMin,
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  optimizeDeps: { include: ["sql.js", "papaparse", "read-excel-file/browser", "@xyflow/react"] },
  build: {
    rollupOptions: { output: { manualChunks: { react: ["react", "react-dom", "react-dom/client"] } } },
  },
  server: {
    port: 5178,
  },
});
