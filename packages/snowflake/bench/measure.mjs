import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";
import { memoryUsage } from "node:process";

import { Effect, Stream } from "effect";

const acceptRows = (rows, accept) => {
  for (const row of rows) {
    accept(row);
  }
};

export const consumeEffect = (workload, driver, accept) =>
  workload.streamed
    ? Stream.runForEachArray(driver.stream(workload.sql), (rows) =>
        Effect.sync(() => acceptRows(rows, accept))
      )
    : driver
        .query(workload.sql)
        .pipe(
          Effect.flatMap((rows) => Effect.sync(() => acceptRows(rows, accept)))
        );

export const consumeJs = async (workload, driver, accept) => {
  if (workload.streamed) {
    for await (const row of driver.stream(workload.sql)) {
      accept(row);
    }
  } else {
    acceptRows(await driver.query(workload.sql), accept);
  }
};

const textPayload = (row) => {
  assert.equal(row.PAYLOAD, String(row.PAYLOAD), "payload must be text");

  return row.PAYLOAD;
};

const checkTextId = (row, ordinal) => {
  assert.equal(
    row.ID,
    String(ordinal),
    "row IDs must be ordered and consecutive"
  );
};

/** Time the first delivered row or batch, independently of final consumption. */
export const deliveryTimer = () => ({
  elapsed() {
    return performance.now() - this.start;
  },
  markFirst() {
    this.firstMs ??= this.elapsed();
  },
  start: performance.now(),
});

export const measure = async (
  workload,
  consume,
  payload = textPayload,
  checkId = checkTextId
) => {
  globalThis.gc?.();
  const baselineRss = memoryUsage.rss();
  let peakRss = baselineRss;

  const sampleMemory = () => {
    peakRss = Math.max(peakRss, memoryUsage.rss());
  };

  const memoryTimer = setInterval(sampleMemory, 20);
  const hash = createHash("sha256");
  let rows = 0;
  const delivery = deliveryTimer();

  try {
    await consume((row) => {
      delivery.markFirst();
      rows += 1;
      checkId(row, rows);
      hash.update(payload(row));
      hash.update("\n");

      if (rows === 1 || rows % 1024 === 0) {
        sampleMemory();
      }
    });
    const totalMs = delivery.elapsed();
    sampleMemory();
    assert.equal(rows, workload.rows, "unexpected row count");

    return {
      firstRowMs: delivery.firstMs,
      peakRssDeltaMiB: (peakRss - baselineRss) / (1024 * 1024),
      rows,
      rowsPerSecond: (rows * 1000) / totalMs,
      sha256: hash.digest("hex"),
      totalMs,
    };
  } finally {
    clearInterval(memoryTimer);
  }
};

export const verifyPair = (first, second) => {
  assert.equal(
    first.rows,
    second.rows,
    "drivers returned different row counts"
  );
  assert.equal(
    first.sha256,
    second.sha256,
    "drivers returned different payloads"
  );
};

const describe = (values) => {
  const sorted = values.toSorted((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);

  const median =
    sorted.length % 2 === 0
      ? (sorted[middle - 1] + sorted[middle]) / 2
      : sorted[middle];

  return { max: sorted.at(-1), median, min: sorted[0] };
};

export const summarize = (samples) => ({
  firstRowMs: describe(samples.map((sample) => sample.firstRowMs)),
  peakRssDeltaMiB: describe(samples.map((sample) => sample.peakRssDeltaMiB)),
  rowsPerSecond: describe(samples.map((sample) => sample.rowsPerSecond)),
  samples: samples.length,
  totalMs: describe(samples.map((sample) => sample.totalMs)),
});
