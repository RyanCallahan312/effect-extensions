import path from "node:path";
import { fileURLToPath } from "node:url";

import { loadStartOutput } from "@extensions/tooling/start-output";
import { Effect, FileSystem, Stream, Path, Schema, Predicate } from "effect";
import type { Ref } from "effect";
import { createBuilder } from "vite";
import type { InlineConfig, ViteDevServer } from "vite";

import type * as Environment from "./fixtures/start/src/environment.ts";
import { tryNative, nativeFailure } from "./native-failure.ts";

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
const serverModule = Schema.declare<FixtureServerModule>(
  (value): value is FixtureServerModule =>
    Predicate.isObjectKeyword(value) &&
    "default" in value &&
    "disposeEffect" in value &&
    Effect.isEffect(value.disposeEffect) &&
    "runtimeEvents" in value &&
    Array.isArray(value.runtimeEvents) &&
    "finalizeRename" in value
);

const environmentModule = Schema.declare<typeof Environment>(
  (value): value is typeof Environment =>
    Predicate.isObjectKeyword(value) &&
    "serverEffect" in value &&
    Predicate.isFunction(value.serverEffect) &&
    "clientEffect" in value &&
    Predicate.isFunction(value.clientEffect)
);

export const importFixtureModule = <A>(
  directory: string,
  file: "server.js" | "environment.js",
  schema: Schema.Decoder<A>
) =>
  Effect.uninterruptible(
    tryNative(async () => await loadStartOutput(directory, file)).pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(schema))
    )
  );

export const importServer = (directory: string) =>
  importFixtureModule(directory, "server.js", serverModule);

export const importEnvironment = (directory: string) =>
  importFixtureModule(directory, "environment.js", environmentModule);

export const buildStartFixture = Effect.fnUntraced(function* buildStartFixture(
  config: InlineConfig
) {
  // Vite has no abort signal. Join each call separately so interrupted setup never starts a build.
  const builder = yield* Effect.uninterruptible(
    tryNative(async () => await createBuilder(config))
  );

  yield* Effect.uninterruptible(
    tryNative(async () => {
      await builder.buildApp();
    })
  );
});

export const closeViteServer = (server: Pick<ViteDevServer, "close">) =>
  tryNative(async () => {
    await server.close();
  }).pipe(Effect.mapError(nativeFailure), Effect.orDie);

export const copyStartFixture = Effect.fnUntraced(function* copyStartFixture(
  prefix: string
) {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(cache, { recursive: true });

  const root = yield* fs.makeTempDirectoryScoped({ directory: cache, prefix });
  yield* Effect.uninterruptible(
    fs.copy((yield* Path.Path).join(packageRoot, "test/fixtures/start"), root)
  );

  return root;
});

export const readJavaScriptChunks = Effect.fnUntraced(
  function* readJavaScriptChunks(directory: string) {
    const fs = yield* FileSystem.FileSystem;
    const files = yield* fs.readDirectory(directory);
    const paths = yield* Path.Path;

    const chunks = yield* Effect.forEach(
      files.filter((file) => file.endsWith(".js")),
      (file) =>
        fs
          .stream(paths.join(directory, file))
          .pipe(Stream.decodeText(), Stream.mkString),
      { concurrency: 4 }
    );

    return chunks.join("\n");
  }
);
