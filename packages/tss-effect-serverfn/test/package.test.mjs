import assert from "node:assert/strict";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { Effect, FileSystem } from "effect";

import manifest from "../package.json" with { type: "json" };

test("the public entry point resolves to built JavaScript", ({ signal }) =>
  Effect.runPromise(
    Effect.gen(function* publicEntry() {
      const entry = manifest.exports["."];
      assert.equal(entry, "./dist/index.js");

      const api = yield* Effect.tryPromise(
        () => import(new URL(`../${entry}`, import.meta.url))
      );

      assert.deepEqual(Object.keys(api).toSorted(), [
        "createEffectMiddleware",
        "createEffectServerFn",
      ]);
    }),
    { signal }
  ));

test("the public entry point includes generated TypeScript declarations", ({
  signal,
}) =>
  Effect.runPromise(
    Effect.gen(function* declaration() {
      const fs = yield* FileSystem.FileSystem;
      const entry = manifest.exports["."].replace(/\.js$/u, ".d.ts");

      const declarations = yield* fs.readFileString(
        fileURLToPath(new URL(`../${entry}`, import.meta.url))
      );

      assert.match(declarations, /export/u);
    }).pipe(Effect.provide(NodeFileSystem.layer)),
    { signal }
  ));

test("the server-only entry point exposes only the provenance hooks", ({
  signal,
}) =>
  Effect.runPromise(
    Effect.gen(function* serverEntry() {
      const hooks = yield* Effect.tryPromise(
        () =>
          import(new URL(`../${manifest.exports["./server"]}`, import.meta.url))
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
  ));

test("source and declaration maps resolve to shipped TypeScript source", ({
  signal,
}) =>
  Effect.runPromise(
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
  ));
