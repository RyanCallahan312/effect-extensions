import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Stream } from "effect";

import {
  consumeEffect,
  consumeJs,
  measure,
  summarize,
  verifyPair,
} from "./measure.mjs";

const workload = { rows: 2 };

const fixture =
  (lastPayload = "second") =>
  (accept) => {
    accept({ ID: "1", PAYLOAD: "first" });
    accept({ ID: "2", PAYLOAD: lastPayload });
  };

test("paired comparison validates order, count, and content", async () => {
  const first = await measure(workload, fixture());
  const second = await measure(workload, fixture());
  const changed = await measure(workload, fixture("changed"));
  verifyPair(first, second);
  assert.throws(() => verifyPair(first, changed), /different payloads/u);
  await assert.rejects(
    measure(workload, () => {}),
    /unexpected row count/u
  );
  await assert.rejects(
    measure(workload, (accept) => accept({ ID: "2", PAYLOAD: "second" })),
    /ordered and consecutive/u
  );
  assert.equal(first.rows, 2);
  assert.ok(first.totalMs >= first.firstRowMs);
  assert.ok(first.rowsPerSecond > 0);
  assert.ok(first.peakRssDeltaMiB >= 0);
});

test("summary reports the actual median of even and odd sample counts", () => {
  const samples = [12, 2, 4, 16].map((value) => ({
    firstRowMs: value,
    peakRssDeltaMiB: value * 8,
    rowsPerSecond: value * 4,
    totalMs: value * 2,
  }));

  assert.deepEqual(summarize(samples), {
    firstRowMs: { max: 16, median: 8, min: 2 },
    peakRssDeltaMiB: { max: 128, median: 64, min: 16 },
    rowsPerSecond: { max: 64, median: 32, min: 8 },
    samples: 4,
    totalMs: { max: 32, median: 16, min: 4 },
  });
  assert.equal(summarize(samples.slice(1)).firstRowMs.median, 4);
});

test("Effect and JS consumers validate identical collected and streamed rows", async () => {
  const rows = [
    { ID: "1", PAYLOAD: "first" },
    { ID: "2", PAYLOAD: "second" },
  ];

  const paths = [];

  const effectDriver = {
    query: (sql) => {
      paths.push(["effect query", sql]);

      return Effect.succeed(rows);
    },
    stream: (sql) => {
      paths.push(["effect stream", sql]);

      return Stream.fromIterable(rows);
    },
  };

  const jsDriver = {
    query: (sql) => {
      paths.push(["js query", sql]);

      return Promise.resolve(rows);
    },
    stream: (sql) => {
      paths.push(["js stream", sql]);

      return Stream.toAsyncIterable(Stream.fromIterable(rows));
    },
  };

  const collection = { ...workload, sql: "select test rows", streamed: false };
  const streamed = { ...collection, streamed: true };

  const collected = await measure(collection, (accept) =>
    Effect.runPromise(consumeEffect(collection, effectDriver, accept))
  );

  const streamedEffect = await measure(streamed, (accept) =>
    Effect.runPromise(consumeEffect(streamed, effectDriver, accept))
  );

  const collectedJs = await measure(collection, (accept) =>
    consumeJs(collection, jsDriver, accept)
  );

  const streamedJs = await measure(streamed, (accept) =>
    consumeJs(streamed, jsDriver, accept)
  );

  verifyPair(collected, streamedEffect);
  verifyPair(collected, collectedJs);
  verifyPair(collected, streamedJs);
  assert.deepEqual(paths, [
    ["effect query", collection.sql],
    ["effect stream", collection.sql],
    ["js query", collection.sql],
    ["js stream", collection.sql],
  ]);
});
