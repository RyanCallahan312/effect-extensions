import { fileURLToPath } from "node:url";

import type { WorkerInfo } from "@playwright/test";
import { Effect, Schema } from "effect";
import { createServer, preview } from "vite";

import { tryNative } from "../test/native-failure.ts";
import { closeViteServer } from "../test/start-fixture.ts";

const Target = Schema.Struct({
  app: Schema.Literals(["basic", "services"]),
  mode: Schema.Literals(["dev", "preview"]),
});

const Address = Schema.Struct({ port: Schema.Int });

const startApplication = Effect.fn("Browser.startApplication")(
  function* startApplication(target: typeof Target.Type) {
    const directory = new URL(`../examples/${target.app}/`, import.meta.url);
    const root = fileURLToPath(directory);

    // Compat: Older Vite 8 releases fall back to a free dev port when asked for port zero.
    const listen = { host: "127.0.0.1", port: 0 };

    if (target.mode === "preview") {
      return yield* Effect.acquireRelease(
        tryNative(
          async () =>
            await preview({
              root,
              build: { outDir: fileURLToPath(new URL("dist/", directory)) },
              preview: listen,
            })
        ),
        closeViteServer
      );
    }

    const dev = yield* Effect.acquireRelease(
      tryNative(async () => await createServer({ root, server: listen })),
      closeViteServer
    );

    return yield* tryNative(async () => await dev.listen()).pipe(
      Effect.uninterruptible
    );
  }
);

export const useApplication = Effect.fn("Browser.useApplication")(
  function* useApplication(
    project: WorkerInfo["project"],
    use: (url: string) => Promise<void>
  ) {
    const target = yield* Schema.decodeUnknownEffect(Target)(project.metadata);
    const app = yield* startApplication(target);

    const address = yield* Schema.decodeUnknownEffect(Address)(
      app.httpServer?.address()
    );

    yield* tryNative(async () => {
      await use(`http://127.0.0.1:${address.port}`);
    });
  },
  Effect.scoped
);
