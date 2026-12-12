import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Stream } from "effect";

import { createClient } from "../dist/js.js";
import {
  consumeEffect,
  consumeJs,
  deliveryTimer,
  measure,
  summarize,
  verifyPair,
} from "./measure.mjs";
import { manifest } from "./report.mjs";
import { observeBody, observeRequest } from "./response.mjs";

const workload = { rows: 2 };

test("reports identify the built driver and the harness independently of the working directory", () => {
  const report = manifest("node-sdk", "live-fakesnow", {
    packages: { snowflakeSdk: "3.4.1" },
    warmups: 2,
  });

  assert.match(report.driverSha256, /^[a-f0-9]{64}$/u);
  assert.match(report.harnessSha256, /^[a-f0-9]{64}$/u);
  assert.notEqual(report.harnessSha256, report.driverSha256);
  assert.equal(report.packages.snowflakeSdk, "3.4.1");
  assert.equal(report.warmups, 2);
  assert.match(report.seed, /SHA-256/u);
});

test("delivery time is fixed by the first row or batch", () => {
  const delivery = deliveryTimer();
  assert.equal(delivery.firstMs, undefined);
  delivery.markFirst();
  const first = delivery.firstMs;
  assert.ok(first >= 0);
  delivery.markFirst();
  assert.equal(delivery.firstMs, first);
  assert.ok(first <= delivery.elapsed());
});

test("HTTP observations retain absolute and relative times through end of body", async () => {
  const trace = {};
  let captured;

  const response = await observeRequest(
    () => Promise.resolve(new Response("live")),
    trace,
    {
      capture: (bytes) => {
        captured = bytes;
      },
    }
  );

  assert.ok(trace.requestAt <= trace.headersAt);
  assert.equal(trace.bodyAt, undefined);
  assert.equal(captured, undefined);
  assert.equal(await response.text(), "live");
  assert.ok(trace.headersAt <= trace.bodyAt);
  assert.equal(captured.toString(), "live");

  const mark = {};

  const replay = await observeRequest(() => new Response(captured), mark, {
    start: trace.bodyAt,
  });

  assert.ok(mark.requestMs >= 0 && mark.requestMs <= mark.headersMs);
  assert.equal(mark.bodyMs, undefined);
  assert.equal(await replay.text(), "live");
  assert.ok(mark.headersMs <= mark.bodyMs);
  assert.equal(mark.requestAt, undefined);
  assert.equal(trace.requestMs, undefined);
});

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
  assert.ok(first.peakArrayBuffersDeltaMiB >= 0);
  assert.ok(first.peakExternalDeltaMiB >= 0);
  assert.ok(first.peakHeapDeltaMiB >= 0);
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

test("the driver consumes the observed stream and captured bytes replay exactly", async () => {
  const body = JSON.stringify({
    data: [["1"]],
    resultSetMetaData: { rowType: [{ name: "ID", type: "text" }] },
    statementHandle: "sample",
  });

  const completed = [];

  const client = createClient({
    account: "fixture",
    fetch: () =>
      Promise.resolve(
        observeBody(
          new Response(completed[0]?.bytes ?? body),
          (sample) => completed.push(sample),
          completed.length === 0
        )
      ),
    token: "fixture",
  });

  try {
    const expected = [{ ID: "1" }];
    assert.deepEqual(await client.query("select 1"), expected);
    assert.equal(completed[0].bytes.toString(), body);
    assert.deepEqual(await client.query("select 1"), expected);
    assert.equal(completed.length, 2);
    assert.equal(completed[1].bytes, undefined);

    for (const mark of completed) {
      assert.equal(mark.responseBytes, Buffer.byteLength(body));
      assert.ok(mark.readAt <= mark.bodyAt);
    }
  } finally {
    await client.close();
  }
});

test("cancelled benchmark reads propagate cancellation without reporting EOF", async () => {
  let cancelled;

  const stream = new ReadableStream({
    cancel(reason) {
      cancelled = reason;
    },
  });

  const response = observeBody(new Response(stream), () =>
    assert.fail("unexpected EOF")
  );

  await response.body.cancel("stop");
  assert.equal(cancelled, "stop");
});

test("a partial benchmark read never records a completed body", async () => {
  let pulls = 0;

  const stream = new ReadableStream(
    {
      pull(controller) {
        pulls += 1;

        if (pulls === 1) {
          controller.enqueue(Uint8Array.of(1, 2));
        } else {
          controller.error(new Error("fixture reset"));
        }
      },
    },
    { highWaterMark: 0 }
  );

  const observed = observeBody(
    new Response(stream),
    () => assert.fail("unexpected EOF"),
    true
  );

  assert.equal(pulls, 0);
  await assert.rejects(observed.arrayBuffer(), /fixture reset/u);
  assert.equal(pulls, 2);
});
