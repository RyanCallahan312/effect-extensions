import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { performance } from "node:perf_hooks";

import { readSnowflakeArrow } from "../dist/internal/arrow.js";
import { verify } from "./typed-decode-fixture.mjs";

const warmups = 4;
const rounds = 12;

const namedRows = ({ batches, names }) => {
  const rows = [];

  for (const batch of batches) {
    for (let index = 0; index < batch.numRows; index += 1) {
      const row = {};
      let column = 0;

      for (const name of names) {
        row[name] = batch.get(index, column);
        column += 1;
      }

      rows.push(row);
    }
  }

  return rows;
};

const scanColumn = ({ batches }, column) => {
  const values = [];

  for (const batch of batches) {
    for (let index = 0; index < batch.numRows; index += 1) {
      values.push(batch.get(index, column));
    }
  }

  return values;
};

const summarize = (samples) => {
  const ordered = samples.toSorted((left, right) => left - right);
  const middle = ordered.length / 2;

  return {
    max: ordered.at(-1),
    median: (ordered[middle - 1] + ordered[middle]) / 2,
    min: ordered[0],
    samples,
  };
};

/** Isolate opening the verified IPC payload, materializing rows and reading individual columns. */
export const profileArrowCells = (bytes, rowtype, workload, verifyRows) => {
  assert.equal(
    createHash("sha256").update(bytes).digest("hex"),
    workload.ipcSha256
  );

  const open = () => readSnowflakeArrow(bytes, rowtype, workload.rows);
  const opened = open();
  const reference = namedRows(opened);
  verifyRows(reference);

  const columns = workload.names.map((name, column) => {
    // The independent PyArrow fixture digest above verifies every value here.
    const expected = reference.map((row) => row[name]);

    return {
      check: (values) => assert.deepEqual(values, expected),
      name,
      run: () => scanColumn(opened, column),
      samples: [],
    };
  });

  const timings = [
    {
      check: (result) => verifyRows(namedRows(result)),
      name: "openIpcBatchesMs",
      run: open,
      samples: [],
    },
    {
      check: verifyRows,
      name: "materializeNamedRowsMs",
      run: () => namedRows(opened),
      samples: [],
    },
  ];

  const phases = [...timings, ...columns];

  for (let block = 0; block < warmups + rounds; block += 1) {
    const offset = Math.floor(block / 2) % phases.length;
    const rotated = [...phases.slice(offset), ...phases.slice(0, offset)];
    const order = block % 2 === 0 ? rotated : rotated.toReversed();

    for (const phase of order) {
      globalThis.gc?.();
      const started = performance.now();
      const result = phase.run();
      const elapsed = performance.now() - started;
      phase.check(result);

      if (block >= warmups) {
        phase.samples.push(elapsed);
      }
    }
  }

  return {
    batches: opened.batches.length,
    columnScansMs: Object.fromEntries(
      columns.map(({ name, samples }) => [name, summarize(samples)])
    ),
    inputBytes: bytes.byteLength,
    methodology:
      "Independent in-process phases use the same precomputed PyArrow IPC bytes and connector column metadata. IPC opening validates and prepares the record batches without reading cells. Named row materialization uses indexed batch access on one already opened result. Each column scan uses indexed access on that same result and collects a fresh ordered array. Four warmups and twelve rotation-ordered, alternating-direction samples per phase. File reads, garbage collection, and verification against the Python fixture digest or its verified values are outside the timers. The phases do not add up to request latency.",
    phases: Object.fromEntries(
      timings.map(({ name, samples }) => [name, summarize(samples)])
    ),
    rounds,
    rows: workload.rows,
    warmups,
  };
};

/** Profile the prepared interval response consumed by the loopback benchmark. */
export const profileIntervals = async (directory, workload) => {
  assert.deepEqual(workload.names, ["ID", "MONTHS", "NANOS", "WIDE_NANOS"]);
  const bytes = await readFile(path.join(directory, workload.file));

  return profileArrowCells(bytes, workload.rowtype, workload, (rows) =>
    verify(rows, workload)
  );
};
