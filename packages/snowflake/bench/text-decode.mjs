import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { version } from "node:process";
import { fileURLToPath, pathToFileURL } from "node:url";

const requireArrow = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { Table, Utf8, tableToIPC, vectorFromArray } =
  requireArrow("apache-arrow");

const [
  baseline,
  candidate = fileURLToPath(new URL("../dist", import.meta.url)),
] = process.argv.slice(2);

assert.ok(baseline, "Provide a baseline dist directory as the first argument");

const load = (directory) =>
  import(pathToFileURL(path.resolve(directory, "internal/arrow.js")).href);

const named = [
  ["baseline", await load(baseline)],
  ["candidate", await load(candidate)],
];

const columns = [{ name: "NOTE", type: "text" }];
const warmups = 4;
const rounds = 12;
const numRows = 20_000;

const workloads = [
  {
    make: (i) => `row-${i}-a`,
    name: "ascii",
    rows: numRows,
  },
  {
    make: (i) => `row-${i}-雪😀`,
    name: "denseUnicode",
    rows: numRows,
  },
  {
    make: (i) => {
      if (i % 4 === 0) {
        return `row-${i}-${i % 5 === 0 ? "雪😀" : "a"}`;
      }

      return i % 4 === 1 ? "" : null;
    },
    name: "nullAndEmpty",
    rows: numRows,
  },
  {
    make: (i) =>
      i % 19 === 0 ? null : `row-${i}-${i % 5 === 0 ? "雪😀" : "a"}`,
    name: "mixedUnicode",
    rows: numRows,
  },
  {
    make: (i) =>
      i % 8 === 0 ? `row-${i}-${"x".repeat(18 * 1024)}雪😀` : `row-${i}-a`,
    name: "oversized",
    rows: 384,
  },
];

const hash = (value) => createHash("sha256").update(value).digest("hex");

const collect = ({ batches }) => {
  const rows = [];

  for (const batch of batches) {
    for (let row = 0; row < batch.numRows; row += 1) {
      rows.push(batch.get(row, 0));
    }
  }

  return rows;
};

const summarize = (samples) => {
  const sorted = samples.toSorted((left, right) => left - right);
  const mid = Math.floor(sorted.length / 2);

  return {
    max: sorted.at(-1),
    median: (sorted[mid - 1] + sorted[mid]) / 2,
    min: sorted[0],
    samples,
  };
};

const reports = [];

for (const workload of workloads) {
  const expected = Array.from({ length: workload.rows }, (_, i) =>
    workload.make(i)
  );

  const arrow = new Table({ NOTE: vectorFromArray(expected, new Utf8()) });
  const bytes = tableToIPC(arrow, "stream");
  const results = { baseline: [], candidate: [] };

  for (let block = 0; block < warmups + rounds; block += 1) {
    const order = block % 2 === 0 ? named : named.toReversed();

    for (const [name, decoder] of order) {
      const opened = decoder.readSnowflakeArrow(bytes, columns, workload.rows);

      assert.deepEqual(opened.names, ["NOTE"]);
      assert.equal(opened.numRows, workload.rows);
      globalThis.gc?.();
      const started = performance.now();
      const actual = collect(opened);
      const elapsed = performance.now() - started;

      assert.deepEqual(actual, expected);

      if (block >= warmups) {
        results[name].push(elapsed);
      }
    }
  }

  reports.push({
    baselineMs: summarize(results.baseline),
    candidateMinusBaselineMs: summarize(
      results.candidate.map((ms, round) => ms - results.baseline[round])
    ),
    candidateMs: summarize(results.candidate),
    ipcBytes: bytes.byteLength,
    ipcSha256: hash(bytes),
    name: workload.name,
    orderedSha256: hash(JSON.stringify(expected)),
    rows: workload.rows,
  });
}

console.log(
  JSON.stringify(
    {
      baseline,
      candidate,
      gc: globalThis.gc !== undefined,
      methodology:
        "Both built production Arrow readers scan the same independently produced single-column IPC input. Time covers ordered cell reads and a fresh array. Readers open before each sample. Fixture generation, opening, GC and exact order/content checks are outside timing. Four warmups and twelve alternating pairs per workload.",
      node: version,
      reports,
      rounds,
      warmups,
    },
    null,
    2
  )
);
