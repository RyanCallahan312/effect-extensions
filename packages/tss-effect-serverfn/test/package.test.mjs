import assert from "node:assert/strict";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { Effect, FileSystem } from "effect";
import effectManifest from "effect/package.json" with { type: "json" };

import manifest from "../package.json" with { type: "json" };

await test("npm receives a concrete platform version matching the installed Effect version", () => {
  assert.equal(
    manifest.dependencies["@effect/platform-node-shared"],
    effectManifest.version
  );
});

await test("the public entry point resolves to built JavaScript", async ({
  signal,
}) => {
  await Effect.runPromise(
    Effect.gen(function* publicEntry() {
      const entry = manifest.exports["."];
      assert.equal(entry, "./dist/index.js");

      const api = yield* Effect.tryPromise(
        async () => await import("@rc312/tss-effect-serverfn")
      );

      assert.deepEqual(Object.keys(api).toSorted(), [
        "createEffectMiddleware",
        "createEffectServerFn",
      ]);
    }),
    { signal }
  );
});

await test("the public entry point includes generated TypeScript declarations", async ({
  signal,
}) => {
  await Effect.runPromise(
    Effect.gen(function* declaration() {
      const fs = yield* FileSystem.FileSystem;
      const entry = manifest.exports["."].replace(/\.js$/u, ".d.ts");

      const declarations = yield* fs.readFileString(
        fileURLToPath(new URL(`../${entry}`, import.meta.url))
      );

      assert.match(declarations, /export/u);
    }).pipe(Effect.provide(NodeFileSystem.layer)),
    { signal }
  );
});

await test("the server-only entry point exposes only the provenance hooks", async ({
  signal,
}) => {
  await Effect.runPromise(
    Effect.gen(function* serverEntry() {
      const hooks = yield* Effect.tryPromise(
        async () => await import("@rc312/tss-effect-serverfn/server")
      );

      assert.deepEqual(Object.keys(hooks).toSorted(), [
        "acceptServerFnErrorEvent",
        "getServerFnFailureCause",
        "getServerFnFailureDisposition",
      ]);
      assert.deepEqual(Object.keys(manifest.exports).toSorted(), [
        ".",
        "./compiler-runtime",
        "./package.json",
        "./server",
        "./vite",
      ]);
    }),
    { signal }
  );
});

await test("source and declaration maps resolve to shipped TypeScript source", async ({
  signal,
}) => {
  await Effect.runPromise(
    Effect.gen(function* sourceMaps() {
      const fs = yield* FileSystem.FileSystem;

      for (const file of ["index.js.map", "index.d.ts.map"]) {
        const mapUrl = new URL(`../dist/${file}`, import.meta.url);
        const map = JSON.parse(yield* fs.readFileString(fileURLToPath(mapUrl)));
        assert.deepEqual(map.sources, ["../src/index.ts"]);
        yield* fs.readFileString(
          fileURLToPath(new URL(map.sources[0], mapUrl))
        );
      }

      assert.ok(manifest.files.includes("src"));
    }).pipe(Effect.provide(NodeFileSystem.layer)),
    { signal }
  );
});
