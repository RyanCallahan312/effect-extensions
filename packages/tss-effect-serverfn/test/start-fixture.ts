import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { Effect, FileSystem } from "effect";
import type { Ref } from "effect";
import { createBuilder } from "vite";
import type { InlineConfig, ViteDevServer } from "vite";

export const packageRoot = fileURLToPath(new URL("..", import.meta.url));
const cache = path.join(packageRoot, ".cache");

export interface FixtureServerModule {
  readonly default: {
    readonly fetch: (
      request: Request,
      options?: { context: { afterRename: Effect.Effect<void> } }
    ) => Promise<Response>;
  };
  readonly disposeEffect: Effect.Effect<void>;
  readonly finalizeRename: Ref.Ref<
    (title: string, signal: AbortSignal) => Effect.Effect<void>
  >;
  readonly runtimeEvents: string[];
}

// Import and register the disposer together, before the fixture accepts requests.
export const acquireFixtureServer = <E>(
  load: Effect.Effect<FixtureServerModule, E>
) => Effect.acquireRelease(load, (app) => app.disposeEffect);

// Module evaluation can still import siblings until the import Promise settles.
export const importFixtureModule = (file: string) =>
  Effect.uninterruptible(
    Effect.tryPromise(() => import(pathToFileURL(file).href))
  );

export const buildStartFixture = Effect.fnUntraced(function* buildStartFixture(
  config: InlineConfig
) {
  // Vite has no abort signal. Join each call separately so interrupted setup never starts a build.
  const builder = yield* Effect.uninterruptible(
    Effect.tryPromise(() => createBuilder(config))
  );

  yield* Effect.uninterruptible(Effect.tryPromise(() => builder.buildApp()));
});

export const closeViteServer = (server: ViteDevServer) =>
  Effect.tryPromise(() => server.close()).pipe(
    Effect.mapError((failure) => failure.cause),
    Effect.orDie
  );

export const copyStartFixture = Effect.fnUntraced(function* copyStartFixture(
  prefix: string
) {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(cache, { recursive: true });

  const root = yield* fs.makeTempDirectoryScoped({ directory: cache, prefix });
  yield* Effect.uninterruptible(
    fs.copy(path.join(packageRoot, "test/fixtures/start"), root)
  );

  return root;
});

export const readJavaScriptChunks = Effect.fnUntraced(
  function* readJavaScriptChunks(directory: string) {
    const fs = yield* FileSystem.FileSystem;
    const files = yield* fs.readDirectory(directory);

    const chunks = yield* Effect.forEach(
      files.filter((file) => file.endsWith(".js")),
      (file) => fs.readFileString(path.join(directory, file))
    );

    return chunks.join("\n");
  }
);
