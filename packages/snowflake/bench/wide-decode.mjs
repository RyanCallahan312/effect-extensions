import assert from "node:assert/strict";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { argv, version } from "node:process";
import { pathToFileURL } from "node:url";

import { Effect } from "effect";

import { prepareSnowflakeRowDecoder } from "../dist/values.js";

const rowCount = 20_000;
const warmups = 4;
const trials = 12;
const repeats = 5;
const baselinePath = argv.at(2);
const current = { label: "current", prepare: prepareSnowflakeRowDecoder };

const baseline = baselinePath
  ? await import(pathToFileURL(path.resolve(baselinePath)).href)
  : undefined;

const inputs = baseline
  ? [
      {
        label: "baseline",
        prepare: baseline.prepareSnowflakeRowDecoder,
      },
      current,
    ]
  : [current];

const textCase = {
  columns: Array.from({ length: 9 }, (_, index) => ({
    name: `TEXT_PART_${index + 1}`,
    type: "TEXT",
  })),
  data: (index) =>
    Array.from({ length: 9 }, (_, col) =>
      (index + col) % 11 === 0 ? null : `item "${index}" part-${col}`
    ),
  label: "wide text",
};

const mixedCase = {
  columns: [
    { name: "ID", scale: 0, type: "FIXED" },
    { name: "AMOUNT", scale: 2, type: "FIXED" },
    { name: "ENABLED", type: "BOOLEAN" },
    { name: "BYTES", type: "BINARY" },
    { name: "LABEL", type: "TEXT" },
    { name: "DATE", type: "DATE" },
    { name: "JSON", type: "VARIANT" },
    { name: 'double"quote', type: "TEXT" },
    { name: "__proto__", type: "TEXT" },
  ],
  data: (index) => {
    const id = 9_007_199_254_740_992n + BigInt(index);
    const flag = index % 7 === 0 ? null : index % 3 === 0;
    const amount = index % 19 === 0 ? null : `${index}.01`;
    const text = `text "${index}"`;

    return {
      expected: [
        id,
        amount,
        flag,
        Uint8Array.of(0, 255),
        text,
        "18262",
        '{"x":1}',
        text,
        text,
      ],
      wire: [
        id.toString(),
        amount,
        flag === null ? null : String(flag),
        "00FF",
        text,
        "18262",
        '{"x":1}',
        text,
        text,
      ],
    };
  },
  label: "wide mixed types",
};

const formatValues = (columns, values, format) =>
  format === "array"
    ? values
    : Object.fromEntries(
        columns.map((column, index) => [column.name, values[index]])
      );

const median = (samples) => {
  const sorted = samples.toSorted((a, b) => a - b);
  const middle = sorted.length / 2;

  return {
    max: sorted.at(-1),
    median: (sorted[middle - 1] + sorted[middle]) / 2,
    min: sorted[0],
  };
};

const reports = [];

for (const fixture of [textCase, mixedCase]) {
  const entries = Array.from({ length: rowCount }, (_, i) => fixture.data(i));

  const wire =
    fixture === textCase ? entries : entries.map((entry) => entry.wire);

  const values =
    fixture === textCase ? entries : entries.map((entry) => entry.expected);

  for (const format of ["object", "array"]) {
    const expected = values.map((row) =>
      formatValues(fixture.columns, row, format)
    );

    const variants = inputs.map(({ label, prepare }) => ({
      decode: Effect.runSync(prepare(fixture.columns, format)),
      label,
      times: [],
    }));

    for (const { decode } of variants) {
      assert.deepEqual(Effect.runSync(decode(wire)), expected);
    }

    for (let i = 0; i < warmups + trials; i += 1) {
      const order = i % 2 === 0 ? variants : variants.toReversed();

      for (const variant of order) {
        globalThis.gc?.();
        const start = performance.now();

        for (let repeat = 0; repeat < repeats; repeat += 1) {
          assert.equal(Effect.runSync(variant.decode(wire)).length, rowCount);
        }

        const ms = (performance.now() - start) / repeats;

        if (i >= warmups) {
          variant.times.push(ms);
        }
      }
    }

    reports.push({
      fixture: fixture.label,
      format,
      results: Object.fromEntries(
        variants.map(({ label, times }) => [label, median(times)])
      ),
    });
  }
}

console.log(
  JSON.stringify({ cols: 9, node: version, reports, rowCount, trials }, null, 2)
);
