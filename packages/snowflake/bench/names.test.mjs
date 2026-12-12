import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";

import { prepareSnowflakeRowDecoder } from "../src/values.ts";
import {
  measureNamedRows,
  nameCounter,
  namedArrowReader,
  profileNamedConnectorRows,
  profileNamedRows,
} from "./names.mjs";

test("maps each Arrow field once for a result with multiple batches", async () => {
  const counter = nameCounter();
  const consume = namedArrowReader(counter.map);

  const labels = [
    "ROW_ID",
    ...Array.from({ length: 8 }, (_, i) => `TEXT_PART_${i + 1}`),
  ];

  const digest = createHash("sha256");

  const makeBatch = (id) => {
    const payload = createHash("sha256").update(id).digest("hex");

    const cells = [
      id,
      ...Array.from({ length: 8 }, (_, i) => payload.slice(i * 8, (i + 1) * 8)),
    ];

    digest.update(payload).update("\n");

    return {
      getChildAt: (index) => ({ get: () => cells[index] }),
      numRows: 1,
      schema: { fields: labels.map((name) => ({ name })) },
    };
  };

  const sample = await measureNamedRows((accept) => {
    consume(makeBatch("1"), accept);
    consume(makeBatch("2"), accept);
  }, true);

  assert.equal(counter.calls(), 9);
  assert.equal(sample.rows, 2);
  assert.equal(sample.sha256, digest.digest("hex"));
});

test("profiles indexed connector rows and rejects an ordered-result mismatch", () => {
  const digest = createHash("sha256");
  const ids = ["1", "2"];

  const batches = ids.map((id) => {
    const payload = createHash("sha256").update(id).digest("hex");
    digest.update(payload).update("\n");

    const cells = [
      id,
      ...Array.from({ length: 8 }, (_, part) =>
        payload.slice(part * 8, (part + 1) * 8)
      ),
    ];

    return {
      get: (row, column) => {
        assert.equal(row, 0);

        return cells[column];
      },
      numRows: 1,
    };
  });

  const result = {
    batches,
    format: "arrow",
    names: [
      "ROW_ID",
      ...Array.from({ length: 8 }, (_, i) => `TEXT_PART_${i + 1}`),
    ],
    numRows: 2,
  };

  const expected = { rows: 2, sha256: digest.digest("hex") };
  const report = profileNamedConnectorRows(result, expected);
  assert.equal(report.batches, 2);
  assert.equal(report.sha256, expected.sha256);
  assert.deepEqual(Object.keys(report.stages), [
    "namedRowMaterialization",
    "orderedVerificationAndSha256",
  ]);

  for (const { medianMs, samplesMs } of Object.values(report.stages)) {
    assert.equal(samplesMs.length, 12);
    assert.ok(Number.isFinite(medianMs));
  }

  assert.throws(() =>
    profileNamedConnectorRows(
      { ...result, batches: batches.toReversed() },
      expected
    )
  );
});

const encode = (body) => new TextEncoder().encode(JSON.stringify(body)).buffer;

test("profiles decoded HTTP partitions and verifies the independently known digest", () => {
  const parts = [
    "01234567",
    "12345678",
    "23456789",
    "3456789a",
    "456789ab",
    "56789abc",
    "6789abcd",
    "789abcde",
  ];

  const bodies = [
    encode({
      data: [["1", ...parts]],
      resultSetMetaData: {
        partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
        rowType: [
          { name: "ROW_ID", type: "TEXT" },
          ...parts.map((_part, index) => ({
            name: `TEXT_PART_${index + 1}`,
            type: "TEXT",
          })),
        ],
      },
    }),
    encode({ data: [["2", ...parts]] }),
  ];

  const payload = parts.join("");

  const sha256 = createHash("sha256")
    .update(`${payload}\n${payload}\n`)
    .digest("hex");

  const report = profileNamedRows(
    bodies,
    { rows: 2, sha256 },
    prepareSnowflakeRowDecoder
  );

  assert.deepEqual(
    report.bytesByPartition,
    bodies.map((body) => body.byteLength)
  );
  assert.equal(report.sha256, sha256);
  assert.equal(Object.keys(report.stages).length, 3);

  for (const stage of Object.values(report.stages)) {
    assert.equal(stage.samplesMs.length, 12);
    assert.ok(Number.isFinite(stage.medianMs));
  }
});
