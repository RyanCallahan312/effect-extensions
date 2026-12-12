import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import nodePath from "node:path";
import process from "node:process";

import manifest from "../package.json" with { type: "json" };

const packageDir = new URL("../", import.meta.url);
const baseline = new URL("../API-SNAPSHOT.json", import.meta.url);

const readDeclaration = async (path) => {
  const contents = await readFile(new URL(path, packageDir), "utf-8");

  // Type changes affect the baseline. Line endings, JSDoc, and source map
  // annotations only vary how the declaration is displayed.
  return contents
    .replaceAll("\r\n", "\n")
    .replaceAll(/\/\*\*[\s\S]*?\*\/\n?/gu, "")
    .replace(/\n\/\/# sourceMappingURL=.*$/u, "")
    .trim();
};

const declarationPath = (path) => path.replace(/\.(?:js|ts)$/u, ".d.ts");
const declarationCache = new Map();

// Declaration output contains only declarations emitted by the compiler.
// Include local imports and re-exports without fingerprinting external peers.
const declarationHash = async (target) => {
  const visited = new Map();
  const pending = [declarationPath(nodePath.posix.normalize(target))];

  while (pending.length > 0) {
    const path = pending.pop();

    if (visited.has(path)) {
      continue;
    }

    if (!declarationCache.has(path)) {
      declarationCache.set(path, readDeclaration(path));
    }

    // oxlint-disable-next-line eslint/no-await-in-loop -- A declaration supplies the next group of imports.
    const contents = await declarationCache.get(path);
    visited.set(path, contents);

    for (const {
      groups: { specifier },
    } of contents.matchAll(
      /\b(?:from\s+|import\(\s*|import\s+)"(?<specifier>\.{1,2}\/[^"]+)"/gu
    )) {
      pending.push(
        declarationPath(
          nodePath.posix.join(nodePath.posix.dirname(path), specifier)
        )
      );
    }
  }

  return createHash("sha256")
    .update(
      JSON.stringify(
        [...visited.keys()].toSorted().map((path) => [path, visited.get(path)])
      )
    )
    .digest("hex");
};

const entries = Object.entries(manifest.exports);

const snapshot = {
  baselinePackageVersion: manifest.version,
  entries: Object.fromEntries(
    await Promise.all(
      entries.map(async ([entry, target]) => {
        if (target.endsWith(".json")) {
          return [entry, { target }];
        }

        const source = new URL(target, packageDir);

        const [declarationSha256, namespace] = await Promise.all([
          declarationHash(target),
          import(source.href),
        ]);

        return [
          entry,
          {
            declarationSha256,
            symbols: Object.keys(namespace).toSorted(),
            target,
          },
        ];
      })
    )
  ),
  formatVersion: 2,
};

if (process.argv.includes("--write")) {
  await writeFile(baseline, `${JSON.stringify(snapshot, null, 2)}\n`);
} else {
  const expected = JSON.parse(await readFile(baseline, "utf-8"));

  assert.equal(expected.formatVersion, snapshot.formatVersion);
  assert.equal(
    snapshot.baselinePackageVersion,
    expected.baselinePackageVersion,
    "Review and update the Snowflake API baseline for this version"
  );
  assert.deepEqual(
    snapshot.entries,
    expected.entries,
    "Snowflake package API differs from the versioned snapshot"
  );
  process.stdout.write(
    `Snowflake API matches the ${expected.baselinePackageVersion} snapshot.\n`
  );
}
