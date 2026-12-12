import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { performance } from "node:perf_hooks";
import { arch, platform, version } from "node:process";

import { Effect, Result } from "effect";

import { decodeTable } from "../../effect-snowflake/dist/snowflake-types.js";
import { decodeSnowflakeRows } from "../dist/values.js";

// Use the legacy driver's installed Arrow peer without adding it to this package.
const requireFromAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const {
  Bool,
  Decimal,
  Table,
  Utf8,
  makeData,
  makeVector,
  tableFromIPC,
  tableToIPC,
  vectorFromArray,
} = requireFromAdbc("apache-arrow");

const rowCount = 20_000;
const repetitions = 10;
const warmupSamples = 4;
const measuredSamples = 12;

const text = Array.from(
  { length: rowCount },
  (_, index) => `company-${index} — Québec`
);

const enabled = Array.from({ length: rowCount }, (_, index) =>
  index % 11 === 0 ? null : index % 3 === 0
);

const decimalValues = new Uint32Array(rowCount * 4);
const wordBase = 2n ** 32n;

const wireRows = text.map((name, index) => {
  const amount = 12_345_678_901_234_567_890n + BigInt(index);
  const negative = index % 2 === 1;
  const formatted = `${negative ? "-" : ""}${amount / 100n}.${String(amount % 100n).padStart(2, "0")}`;
  let words = BigInt.asUintN(128, negative ? -amount : amount);

  for (let word = 0; word < 4; word += 1) {
    decimalValues[index * 4 + word] = Number(words % wordBase);
    words /= wordBase;
  }

  return [
    name,
    formatted,
    enabled[index] === null ? null : String(enabled[index]),
  ];
});

const table = new Table({
  AMOUNT: makeVector(
    makeData({
      data: decimalValues,
      length: rowCount,
      type: new Decimal(2, 38, 128),
    })
  ),
  COMPANY: vectorFromArray(text, new Utf8()),
  ENABLED: vectorFromArray(enabled, new Bool()),
});

const columns = [
  { name: "COMPANY", type: "text" },
  { name: "AMOUNT", scale: 2, type: "fixed" },
  { name: "ENABLED", type: "boolean" },
];

const arrowBytes = tableToIPC(table, "stream");

const jsonBytes = new TextEncoder().encode(
  JSON.stringify({
    data: wireRows,
    resultSetMetaData: {
      format: "jsonv2",
      numRows: rowCount,
      rowType: columns,
    },
  })
);

const utf8 = new TextDecoder();

const jsonBuffer = Buffer.from(
  jsonBytes.buffer,
  jsonBytes.byteOffset,
  jsonBytes.byteLength
);

const decodeArrowRows = (input) => Result.getOrThrow(decodeTable(input));

const decodeJsonRows = (metadata, input) =>
  Effect.runSync(decodeSnowflakeRows(metadata, input));

const parseArrow = () => tableFromIPC(arrowBytes);
const parseJson = () => JSON.parse(utf8.decode(jsonBytes));
const parseJsonBuffer = () => JSON.parse(jsonBuffer.toString("utf-8"));
const parseResponse = () => new Response(jsonBytes).json();

const materializeJson = (result) =>
  decodeJsonRows(result.resultSetMetaData.rowType, result.data);

const workloads = [
  {
    inputs: [
      { label: "ADBC Arrow", run: () => decodeArrowRows(table) },
      { label: "SQL API JSON", run: () => decodeJsonRows(columns, wireRows) },
    ],
    label: "Row materialization",
  },
  {
    inputs: [
      { label: "ADBC Arrow", run: () => decodeArrowRows(parseArrow()) },
      {
        label: "SQL API JSON (TextDecoder)",
        run: () => materializeJson(parseJson()),
      },
      {
        label: "SQL API JSON (Buffer)",
        run: () => materializeJson(parseJsonBuffer()),
      },
      {
        label: "SQL API JSON (Response.json)",
        run: async () => materializeJson(await parseResponse()),
      },
    ],
    label: "In-memory parsing and row materialization",
  },
  {
    inputs: [
      {
        count: (result) => result.numRows,
        label: "ADBC Arrow",
        run: parseArrow,
        verify: decodeArrowRows,
      },
      {
        count: (result) => result.data.length,
        label: "SQL API JSON (TextDecoder)",
        run: parseJson,
        verify: materializeJson,
      },
      {
        count: (result) => result.data.length,
        label: "SQL API JSON (Buffer)",
        run: parseJsonBuffer,
        verify: materializeJson,
      },
      {
        count: (result) => result.data.length,
        label: "SQL API JSON (Response.json)",
        run: parseResponse,
        verify: materializeJson,
      },
    ],
    label: "In-memory parsing only",
  },
];

const expected = decodeJsonRows(columns, wireRows);

assert.equal(expected.length, rowCount);

const checksum = createHash("sha256");

for (const row of expected) {
  checksum.update(JSON.stringify([row.COMPANY, row.AMOUNT, row.ENABLED]));
  checksum.update("\n");
}

console.log(`Node ${version} (${platform} ${arch})`);

console.log(
  `Fixture sizes: Arrow IPC ${arrowBytes.byteLength} B, JSON UTF-8 ${jsonBytes.byteLength} B (uncompressed)`
);

for (const workload of workloads) {
  console.log(workload.label);

  const inputs = workload.inputs.map((input) => ({ ...input, samples: [] }));

  for (const input of inputs) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Verify one complete result at a time.
    const result = await input.run();

    assert.deepEqual(input.verify ? input.verify(result) : result, expected);
  }

  // Rotate the first input. Fixture construction and equality checks are
  // outside the timer. The fixtures are uncompressed and already in memory.
  for (let sample = 0; sample < warmupSamples + measuredSamples; sample += 1) {
    const offset = sample % inputs.length;
    const orderedInputs = [...inputs.slice(offset), ...inputs.slice(0, offset)];

    for (const input of orderedInputs) {
      const count = input.count ?? ((rows) => rows.length);
      const start = performance.now();

      for (let repetition = 0; repetition < repetitions; repetition += 1) {
        // oxlint-disable-next-line eslint/no-await-in-loop -- Parallel runs would measure overlapping inputs.
        assert.equal(count(await input.run()), rowCount);
      }

      const perDecodeMs = (performance.now() - start) / repetitions;

      if (sample >= warmupSamples) {
        input.samples.push(perDecodeMs);
      }
    }
  }

  for (const { label, samples } of inputs) {
    const sorted = samples.toSorted((left, right) => left - right);
    const middle = sorted.length / 2;
    const medianMs = (sorted[middle - 1] + sorted[middle]) / 2;

    console.log(
      `  ${label}: ${medianMs.toFixed(2)} ms median per ${rowCount.toLocaleString("en-US")} rows (${sorted[0].toFixed(2)}–${sorted.at(-1).toFixed(2)} ms)`
    );
  }
}

console.log(`Matched rows (SHA-256): ${checksum.digest("hex")}`);
