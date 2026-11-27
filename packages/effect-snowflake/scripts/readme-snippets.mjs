// Write every ```ts block of README.md, verbatim, to .cache/readme/ so that
// `tsc -p tsconfig.readme.json` typechecks the documented API usage.
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";

const readme = readFileSync(new URL("../README.md", import.meta.url), "utf-8");
const directory = new URL("../.cache/readme/", import.meta.url);
const blocks = [...readme.matchAll(/^```ts\n(?<source>[\s\S]*?)^```$/gmu)];

rmSync(directory, { force: true, recursive: true });

mkdirSync(directory, { recursive: true });

for (const [index, block] of blocks.entries()) {
  writeFileSync(
    new URL(`block-${index + 1}.ts`, directory),
    block.groups?.source ?? ""
  );
}

console.info(`README.md: ${blocks.length} TypeScript blocks`);
