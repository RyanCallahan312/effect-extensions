import assert from "node:assert/strict";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { Effect, FileSystem } from "effect";

import manifest from "../package.json" with { type: "json" };

await test("the public entry point resolves to built JavaScript", async ({
  signal,
}) => {
  await Effect.runPromise(
    Effect.gen(function* publicEntry() {
      const entry = manifest.exports["."];
      assert.equal(entry, "./dist/index.js");

      const api = yield* Effect.tryPromise(
        async () => await import("@rc312/effect-aws-imds")
      );

      assert.deepEqual(Object.keys(api).toSorted(), [
        "AwsImds",
        "AwsImdsConfig",
        "AwsImdsMetadataError",
        "AwsImdsToken",
        "AwsImdsTokenError",
        "IdentityDocument",
        "InstanceIdentity",
        "clearCache",
        "get",
        "getSchema",
        "identityDocument",
        "imdsTransport",
        "layer",
        "layerFetch",
        "optional",
        "retryPolicy",
        "withSessionToken",
      ]);
      assert.deepEqual(Object.keys(manifest.exports).toSorted(), [
        ".",
        "./package.json",
      ]);
    }),
    { signal }
  );
});

await test("the package has no runtime dependencies beyond its effect peer", () => {
  assert.equal(manifest.dependencies, undefined);
  assert.deepEqual(Object.keys(manifest.peerDependencies), ["effect"]);
});

await test("the public entry point includes generated TypeScript declarations", async ({
  signal,
}) => {
  await Effect.runPromise(
    Effect.gen(function* declarationsExist() {
      const fs = yield* FileSystem.FileSystem;

      const declarations = yield* fs.readFileString(
        fileURLToPath(new URL("../dist/index.d.ts", import.meta.url))
      );

      assert.match(declarations, /export/u);
    }).pipe(Effect.provide(NodeFileSystem.layer)),
    { signal }
  );
});
