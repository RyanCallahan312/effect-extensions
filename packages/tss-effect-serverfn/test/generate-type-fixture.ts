import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import { Effect } from "effect";
import { createServer } from "vite";

import { tryNative } from "./native-failure.ts";
import { closeViteServer } from "./start-fixture.ts";

// Why: Generate the real Start Register augmentation for the global middleware type contract.
const generate = Effect.acquireRelease(
  tryNative(
    async () =>
      await createServer({
        cacheDir: ".cache/type-fixture-vite",
        configFile: false,
        plugins: [
          tanstackStart({
            srcDirectory: "test/type-fixtures",
            router: { routeTreeFileHeader: [] },
          }),
        ],
        server: { middlewareMode: true, watch: null, ws: false },
        optimizeDeps: { noDiscovery: true },
      })
  ),
  closeViteServer
);

NodeRuntime.runMain(Effect.scoped(generate));
