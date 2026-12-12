import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { arch, platform, version } from "node:process";

import { Effect } from "effect";

import { prepareInsert } from "../dist/insert.js";
import { encodeSnowflakeBindings } from "../dist/values.js";

const rows = 2000;
const insert = process.argv.includes("--insert");
const bytes = Uint8Array.from({ length: 128 }, (_, index) => index);

const hex = Array.from(bytes, (byte) =>
  byte.toString(16).padStart(2, "0")
).join("");

const decimal = "12345678901234567890.1200";
const timestamp = new Date("2025-01-01T00:00:00Z");
const epochNanos = (BigInt(timestamp.getTime()) * 1_000_000n).toString();

const fixture = (name, fields) => {
  const input = [];
  const expected = {};

  for (let row = 0; row < rows; row += 1) {
    for (const [value, type, wire] of fields(row)) {
      input.push(value);
      expected[input.length] = { type, value: wire };
    }
  }

  const batch = {
    columns: ["FIRST", "SECOND", "THIRD"],
    rows: Array.from({ length: rows }, (_, i) => input.slice(i * 3, i * 3 + 3)),
    table: ["EVENTS"],
  };

  return { batch, expected, input, name, samples: [] };
};

const cases = [
  fixture("integer, text, nullable boolean", (i) => [
    [i, "FIXED", String(i)],
    [`event-${i}`, "TEXT", `event-${i}`],
    i % 2 === 0 ? [null, "TEXT", null] : [true, "BOOLEAN", "true"],
  ]),
  fixture("explicit decimal, date, binary", () => [
    [{ type: "FIXED", value: decimal }, "FIXED", decimal],
    [timestamp, "TIMESTAMP_NTZ", epochNanos],
    [bytes, "BINARY", hex],
  ]),
];

for (let round = 0; round < 15; round += 1) {
  for (const entry of round % 2 === 0 ? cases : cases.toReversed()) {
    const start = performance.now();

    const result = insert
      ? Effect.runSync(prepareInsert(entry.batch)).bindings
      : Effect.runSync(encodeSnowflakeBindings(entry.input));

    const elapsed = performance.now() - start;

    if (round === 0 || round === 14) {
      assert.deepEqual(result, entry.expected);
    }

    if (round >= 4) {
      entry.samples.push(elapsed);
    }
  }
}

console.log(
  JSON.stringify(
    {
      arch,
      methodology:
        "Encode 6,000 scalar bindings per sample. Four warmups, eleven measured samples per shape, alternating order. Row generation, correctness checks, JSON serialization and HTTP are outside timing.",
      operation: insert ? "prepareInsert" : "encodeSnowflakeBindings",
      platform,
      results: cases.map(({ name, samples }) => ({
        medianMs: samples.toSorted((a, b) => a - b)[5],
        name,
        samples,
      })),
      rows,
      version,
    },
    null,
    2
  )
);
