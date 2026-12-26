import { effectServerFns } from "@rc312/tss-effect-serverfn/vite";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  // Why: Cache Effect separately from the application entry when bundling a single route.
  environments: {
    client: {
      build: {
        rolldownOptions: {
          output: {
            codeSplitting: {
              groups: [
                { name: "effect", test: /[\\/]node_modules[\\/]effect[\\/]/u },
              ],
            },
          },
        },
      },
    },
  },
  plugins: [
    effectServerFns(),
    tanstackStart({ router: { routeTreeFileHeader: [] } }),
    react(),
  ],
  preview: { port: 3001 },
  server: { port: 3001 },
});
