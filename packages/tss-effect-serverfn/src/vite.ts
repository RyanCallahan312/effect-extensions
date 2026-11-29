import * as NodeFileSystem from "@effect/platform-node-shared/NodeFileSystem";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import type { Plugin } from "vite";

import { compilerPlugin } from "./internal/vite-plugin.ts";

/**
 * Adapt Effect Schemas and handlers before TanStack Start compiles server functions.
 *
 * Install before `tanstackStart()`. The plugin recognizes static builder chains
 * and transparent aliases/re-exports, wraps validator and handler arguments, and
 * emits source maps. Start remains responsible for extraction, RPC identifiers,
 * manifests, and removal of server implementations from browser bundles.
 *
 * @returns A Vite pre-transform plugin with build/watch module-cache invalidation.
 *
 * @example
 * ```ts
 * import { tanstackStart } from "@tanstack/react-start/plugin/vite";
 * import { effectServerFns } from "@rc312/tss-effect-serverfn/vite";
 * import { defineConfig } from "vite";
 *
 * export default defineConfig({
 *   plugins: [effectServerFns(), tanstackStart()],
 * });
 * ```
 */
export const effectServerFns = (): Plugin => {
  const fs = Effect.runSync(
    FileSystem.FileSystem.pipe(Effect.provide(NodeFileSystem.layer))
  );

  return compilerPlugin(fs.readFile);
};
