import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// The result is committed, so that installing the Python package needs no Node. Names without a hash keep the
// history of the repository readable, and the server revalidates files by their content anyway.
export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "../src/holdfast/dashboard/static",
    emptyOutDir: true,
    assetsInlineLimit: 0,
    rollupOptions: {
      output: {
        entryFileNames: "assets/[name].js",
        chunkFileNames: "assets/[name].js",
        assetFileNames: "assets/[name][extname]",
      },
    },
  },
  server: { port: 9451, proxy: { "/api": "http://127.0.0.1:9450" } },
});
