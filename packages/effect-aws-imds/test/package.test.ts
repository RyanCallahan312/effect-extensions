import { fileURLToPath } from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { packedConsumer } from "@extensions/tooling/packed-consumer";
import { Effect } from "effect";

const root = fileURLToPath(new URL("..", import.meta.url));

it.live(
  "typechecks and loads all tarball exports with minimum and current peers",
  () =>
    Effect.gen(function* consumer() {
      const manifest = yield* packedConsumer(root, "@rc312/effect-aws-imds");

      expect(manifest.exports).toEqual({
        ".": "./dist/index.js",
        "./package.json": "./package.json",
      });
      expect(manifest.dependencies).toBeUndefined();
      expect(Object.keys(manifest.peerDependencies)).toEqual(["effect"]);
    }).pipe(Effect.provide(NodeServices.layer)),
  30_000
);
