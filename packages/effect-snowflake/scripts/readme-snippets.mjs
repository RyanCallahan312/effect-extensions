// Write every ```ts block of README.md, verbatim, to .cache/readme/ so that
// `tsc -p tsconfig.readme.json` typechecks the documented API usage.
import { fileURLToPath } from "node:url";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import { Console, Effect, FileSystem } from "effect";

const directory = new URL("../.cache/readme/", import.meta.url);
const directoryPath = fileURLToPath(directory);

const generateSnippets = Effect.gen(function* writeSnippets() {
  const fs = yield* FileSystem.FileSystem;

  const readme = yield* fs.readFileString(
    fileURLToPath(new URL("../README.md", import.meta.url))
  );

  const blocks = [...readme.matchAll(/^```ts\n(?<source>[\s\S]*?)^```$/gmu)];

  yield* fs.remove(directoryPath, { force: true, recursive: true });
  yield* fs.makeDirectory(directoryPath, { recursive: true });

  for (const [index, block] of blocks.entries()) {
    yield* fs.writeFileString(
      fileURLToPath(new URL(`block-${index + 1}.ts`, directory)),
      block.groups?.source ?? ""
    );
  }

  yield* Console.info(`README.md: ${blocks.length} TypeScript blocks`);
});

NodeRuntime.runMain(
  generateSnippets.pipe(Effect.provide(NodeFileSystem.layer))
);
