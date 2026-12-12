import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createRequire } from "node:module";
import path from "node:path";
import { performance } from "node:perf_hooks";
import process from "node:process";
import { fileURLToPath, pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { gzipSync } from "node:zlib";

import { manifest } from "./report.mjs";

const { values } = parseArgs({
  options: {
    bundle: { type: "boolean" },
    samples: { default: "15", type: "string" },
    sdk: { type: "string" },
    "sdk-version": { default: "3.4.1", type: "string" },
  },
});

const samples = Number(values.samples);

assert.ok(
  Number.isInteger(samples) && samples >= 5,
  "At least five samples are required."
);

const targets = [
  { name: "empty process" },
  {
    export: "createClient",
    name: "Snowflake SQL API",
    url: new URL("../dist/js.js", import.meta.url).href,
  },
  {
    export: "openPool",
    name: "Snowflake connector",
    url: new URL("../dist/session-js.js", import.meta.url).href,
  },
];

if (values.sdk !== undefined) {
  const require = createRequire(path.resolve(values.sdk, "package.json"));
  const { version } = require("snowflake-sdk/package.json");
  assert.equal(
    version,
    values["sdk-version"],
    "Use the same pinned SDK as the Fakesnow comparison."
  );

  targets.push({
    export: "createConnection",
    name: `snowflake-sdk ${version}`,
    url: pathToFileURL(require.resolve("snowflake-sdk")).href,
  });
}

const child = `
const [target, symbol] = process.argv.slice(1);
const start = performance.now();
const entry = target ? await import(target) : null;
const importMs = performance.now() - start;
if (entry && !(symbol in (entry.default ?? entry))) throw new Error("Missing export");
process.stdout.write(JSON.stringify({ importMs, rssBytes: process.memoryUsage().rss }));
`;

const run = ({ export: symbol = "", url = "" }) => {
  const start = performance.now();

  const stdout = execFileSync(
    process.execPath,
    ["--input-type=module", "--eval", child, "--", url, symbol],
    { encoding: "utf-8", timeout: 15_000 }
  );

  return { processMs: performance.now() - start, ...JSON.parse(stdout) };
};

const results = Object.fromEntries(targets.map(({ name }) => [name, []]));

for (const target of targets) {
  run(target);
}

for (let index = 0; index < samples; index += 1) {
  const offset = index % targets.length;

  for (const target of [
    ...targets.slice(offset),
    ...targets.slice(0, offset),
  ]) {
    results[target.name].push(run(target));
  }
}

const range = (entries) => {
  const sorted = entries.toSorted((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);

  const p50 =
    sorted.length % 2 === 0
      ? (sorted[middle - 1] + sorted[middle]) / 2
      : sorted[middle];

  return { p50, p95: sorted[Math.ceil(sorted.length * 0.95) - 1] };
};

const summary = Object.fromEntries(
  Object.entries(results).map(([name, runs]) => [
    name,
    {
      importMs: range(runs.map(({ importMs }) => importMs)),
      processMs: range(runs.map(({ processMs }) => processMs)),
      rssMiB: range(runs.map(({ rssBytes }) => rssBytes / (1024 * 1024))),
    },
  ])
);

const bundle = (url) => {
  const bytes = execFileSync(
    "bun",
    ["build", fileURLToPath(url), "--target=node", "--format=esm", "--minify"],
    { maxBuffer: 32 * 1024 * 1024, timeout: 30_000 }
  );

  assert.ok(bytes.length > 0);

  return { bytes: bytes.length, gzipBytes: gzipSync(bytes).length };
};

const bundles = values.bundle
  ? Object.fromEntries(
      targets.slice(1, 3).map(({ name, url }) => [name, bundle(url)])
    )
  : undefined;

const metadata = manifest("startup", "fresh-process", {
  packages: values.bundle
    ? { bun: execFileSync("bun", ["--version"], { encoding: "utf-8" }).trim() }
    : undefined,
  seed: "empty process and public entry imports",
});

process.stdout.write(
  `${JSON.stringify({ arch: process.arch, bundles, manifest: metadata, platform: process.platform, results, runtime: process.version, samples, summary }, null, 2)}\n`
);
