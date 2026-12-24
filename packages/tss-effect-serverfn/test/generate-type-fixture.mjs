import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import { createServer } from "vite";

// Why: Generate the real Start Register augmentation for the global middleware type contract.
const server = await createServer({
  configFile: false,
  plugins: [
    tanstackStart({
      srcDirectory: "test/type-fixtures",
      router: { routeTreeFileHeader: [] },
    }),
  ],
  server: { middlewareMode: true, watch: null, ws: false },
  optimizeDeps: { noDiscovery: true },
});

await server.close();
