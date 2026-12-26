import { fileURLToPath } from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { packedConsumer } from "@extensions/tooling/packed-consumer";
import { Effect } from "effect";
import effectManifest from "effect/package.json" with { type: "json" };

const root = fileURLToPath(new URL("..", import.meta.url));

it.live(
  "typechecks and loads all tarball exports with minimum and current peers",
  () =>
    Effect.gen(function* consumer() {
      const manifest = yield* packedConsumer(
        root,
        "@rc312/tss-effect-serverfn",
        [
          "@tanstack/react-router",
          "@types/react",
          "@types/react-dom",
          "react",
          "react-dom",
        ]
      );

      expect(manifest.peerDependenciesMeta).toEqual({
        vite: { optional: true },
      });

      expect(manifest.exports).toEqual({
        ".": "./dist/index.js",
        "./compiler-runtime": "./dist/compiler-runtime.js",
        "./server": "./dist/server.js",
        "./vite": "./dist/vite.js",
        "./package.json": "./package.json",
      });
      expect(manifest.dependencies?.["@effect/platform-node-shared"]).toBe(
        effectManifest.version
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  30_000
);
