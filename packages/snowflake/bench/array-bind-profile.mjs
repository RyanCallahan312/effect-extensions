import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";
import { arch, platform, version } from "node:process";

import { Effect } from "effect";

import { prepareArrayInsert, prepareInsert } from "../dist/insert.js";

const fields = ["ID", "PAYLOAD", "AMOUNT", "STAMP", "OCTETS", "VALID"];
const warmups = 4;
const samples = 12;
const samplesPerSize = [1, 128, 512, 2048];

const makeRows = (length) =>
  Array.from({ length }, (_, index) => {
    const id = 9_007_199_254_740_993n + BigInt(index);
    const text = `item '${id}' ${createHash("sha256").update(String(id)).digest("hex")}`;
    const decimal = index % 7 === 6 ? null : `-${id}.0100`;
    const date = new Date(index - 1024);
    const binary = index % 5 === 4 ? null : Uint8Array.of(index % 256, 0, 255);
    const flag = index % 3 === 0 ? null : index % 2 === 0;

    return {
      expected: [
        ["FIXED", String(id)],
        ["TEXT", text],
        ["FIXED", decimal],
        ["TIMESTAMP_NTZ", String(BigInt(index - 1024) * 1_000_000n)],
        [
          binary === null ? null : "BINARY",
          binary === null ? null : Buffer.from(binary).toString("hex"),
        ],
        [flag === null ? null : "BOOLEAN", flag === null ? null : String(flag)],
      ],
      input: [id, text, { type: "FIXED", value: decimal }, date, binary, flag],
    };
  });

// Same fields as the connector's query request in its ordinary synchronously
// submitted mode; fixed metadata keeps size and preparation comparisons fair.
const serialize = ({ bindings, statement }) =>
  JSON.stringify({
    asyncExec: false,
    bindings,
    parameters: { MULTI_STATEMENT_COUNT: 1 },
    querySubmissionTime: 1_700_000_000_000,
    sequenceId: 1,
    sqlText: statement,
  });

const verify = (wire, expected, array) => {
  const { bindings, sqlText } = JSON.parse(wire);
  const width = fields.length;
  const slots = array ? width : width * expected.length;
  assert.equal(Object.keys(bindings).length, slots);
  assert.equal(sqlText.match(/\?/gu)?.length, slots);

  if (array) {
    for (const column of Object.values(bindings)) {
      assert.equal(column.value.length, expected.length);
    }
  }

  for (const [row, fieldsOfRow] of expected.entries()) {
    for (const [column, [type, exact]] of fieldsOfRow.entries()) {
      const block = bindings[(array ? column : row * width + column) + 1];
      const wireValue = array ? block.value[row] : block.value;
      assert.equal(wireValue, exact);

      if (type !== null) {
        assert.equal(block.type, type);
      }
    }
  }
};

const median = (values) => {
  const sorted = values.toSorted((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);

  return sorted.length % 2 === 0
    ? (sorted[middle - 1] + sorted[middle]) / 2
    : sorted[middle];
};

const time = (operation, iterations) => {
  const start = performance.now();
  let output;

  for (let index = 0; index < iterations; index += 1) {
    output = operation();
  }

  const ms = (performance.now() - start) / iterations;
  assert.ok(output);

  return ms;
};

const report = (rows) => {
  const fixture = makeRows(rows);

  const batch = {
    columns: fields,
    rows: fixture.map(({ input }) => input),
    table: ["EVENTS"],
  };

  const expected = fixture.map((entry) => entry.expected);
  const iterations = Math.min(256, Math.ceil(8192 / rows));

  const modes = [prepareInsert, prepareArrayInsert].map((prepare, index) => {
    const encode = () => Effect.runSync(prepare(batch));
    const prepared = encode();
    const wire = serialize(prepared);
    verify(wire, expected, index === 1);

    return {
      combined: () => serialize(encode()),
      encode,
      json: () => serialize(prepared),
      sizes: {
        bodyBytes: Buffer.byteLength(wire),
        sqlBytes: Buffer.byteLength(prepared.statement),
      },
    };
  });

  const phases = ["encode", "json", "combined"].map((phase, phaseIndex) => {
    const pairedSamplesMs = [];

    for (let round = 0; round < warmups + samples; round += 1) {
      const first = (round + phaseIndex) % 2;
      const second = 1 - first;
      const group = [];
      group[first] = time(modes[first][phase], iterations);
      group[second] = time(modes[second][phase], iterations);

      if (round >= warmups) {
        pairedSamplesMs.push(group);
      }
    }

    return {
      arrayMedianMs: median(pairedSamplesMs.map(([, array]) => array)),
      arrayMinusScalarPairedMedianMs: median(
        pairedSamplesMs.map(([scalar, array]) => array - scalar)
      ),
      pairedSamplesMs,
      phase,
      scalarMedianMs: median(pairedSamplesMs.map(([scalar]) => scalar)),
    };
  });

  return {
    array: modes[1].sizes,
    iterations,
    phases,
    rows,
    scalar: modes[0].sizes,
  };
};

const reports = samplesPerSize.map(report);

console.log(
  JSON.stringify(
    {
      methodology:
        "Production prepared SQL/bind encoders; stringify of corresponding connector body fields (no UTF-8 allocation or HTTP). Serialize-only uses a prebuilt bind map. All rows are independently verified from each body outside timing. Samples are paired, with alternating order, per statement.",
      reports,
      runtime: { arch, platform, version },
      samples,
      warmups,
    },
    null,
    2
  )
);
