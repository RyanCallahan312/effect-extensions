import assert from "node:assert/strict";
import { test } from "node:test";

import { Cause, Effect, Exit, Fiber, Redacted, Stream } from "effect";
import { SqlError } from "effect/sql/SqlError";

import { layer, SnowflakeClient } from "../src/client.ts";

const live = layer({
  account: "org-account",
  token: Redacted.make("test-token"),
});

const result = (
  data: readonly (readonly string[])[],
  counts: readonly number[]
) =>
  Response.json({
    data,
    resultSetMetaData: {
      partitionInfo: counts.map((rowCount) => ({ rowCount })),
      rowType: [{ name: "ID", scale: 0, type: "FIXED" }],
    },
    statementHandle: "batch-id",
  });

test("batches and row streams preserve partition and row order across empty partitions", async (t) => {
  const downloads: number[] = [];
  const partitions = [[], [["1"], ["2"]], [], [["3"]], []];

  t.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    if (init.method === "POST") {
      return Promise.resolve(result([], [0, 2, 0, 1, 0]));
    }

    const index = Number(new URL(url).searchParams.get("partition"));
    downloads.push(index);
    const data = partitions[index];

    return Promise.resolve(Response.json({ data }));
  });

  await Effect.runPromise(
    Effect.gen(function* readBothStreams() {
      const client = yield* SnowflakeClient;

      const batches = yield* Stream.runCollect(
        client.streamBatches("select id")
      );

      const rows = yield* Stream.runCollect(client.stream("select id"));

      assert.deepEqual(batches, [[{ ID: 1n }, { ID: 2n }], [{ ID: 3n }]]);
      assert.deepEqual(rows, batches.flat());
    }).pipe(Effect.provide(live))
  );
  assert.deepEqual(downloads, [1, 2, 3, 4, 1, 2, 3, 4]);
});

test("a batch stream is lazy and taking one batch avoids all later partition downloads", async (t) => {
  const calls: string[] = [];

  t.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    calls.push(init.method ?? "");
    assert.equal(new URL(url).searchParams.has("partition"), false);

    return Promise.resolve(result([["1"], ["2"]], [2, 1, 1]));
  });

  const batches = await Effect.runPromise(
    Effect.gen(function* readFirstBatch() {
      const client = yield* SnowflakeClient;
      const stream = client.streamBatches("select id");

      assert.deepEqual(calls, []);

      return yield* stream.pipe(Stream.take(1), Stream.runCollect);
    }).pipe(Effect.provide(live))
  );

  assert.deepEqual(batches, [[{ ID: 1n }, { ID: 2n }]]);
  assert.deepEqual(calls, ["POST"]);
});

test("a failed partition terminates a batch stream with a typed SQL error", async (t) => {
  t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) =>
    Promise.resolve(
      init.method === "POST"
        ? result([["1"]], [1, 1])
        : Response.json({ data: [["malformed integer"]] })
    )
  );

  const seen: unknown[] = [];

  const failure = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) =>
        client.streamBatches("select id").pipe(
          Stream.runForEach((rows) => Effect.sync(() => seen.push(rows))),
          Effect.flip
        )
      ),
      Effect.provide(live)
    )
  );

  assert.ok(failure instanceof SqlError);
  assert.equal(failure.reason.operation, "decode");
  assert.deepEqual(seen, [[{ ID: 1n }]]);
});

test("opt-in streaming overlaps partition reads and emits them in order", async (t) => {
  const one = Promise.withResolvers<Response>();
  let active = 0;
  let peak = 0;

  t.mock.method(globalThis, "fetch", async (url: URL, init: RequestInit) => {
    if (init.method === "POST") {
      return result([["0"]], [1, 1, 1, 1]);
    }

    const index = Number(new URL(url).searchParams.get("partition"));
    active += 1;
    peak = Math.max(peak, active);

    try {
      if (index === 1) {
        return await one.promise;
      }

      if (index === 2) {
        one.resolve(Response.json({ data: [["1"]] }));
      }

      return Response.json({ data: [[String(index)]] });
    } finally {
      active -= 1;
    }
  });

  const batches = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) =>
        Stream.runCollect(client.streamBatches("select id"))
      ),
      Effect.provide(
        layer({
          account: "org-account",
          streamPartitionConcurrency: 2,
          token: Redacted.make("test-token"),
        })
      ),
      Effect.timeout("3 seconds")
    )
  );

  assert.deepEqual(batches, [
    [{ ID: 0n }],
    [{ ID: 1n }],
    [{ ID: 2n }],
    [{ ID: 3n }],
  ]);
  assert.equal(peak, 2);
});

test("an early stop aborts speculative partition reads", async (t) => {
  const started = Promise.withResolvers<AbortSignal>();
  const signals: AbortSignal[] = [];

  t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) => {
    if (init.method === "POST") {
      return Promise.resolve(result([["0"]], [1, 1, 1, 1]));
    }

    const { signal } = init;
    assert.ok(signal);
    signals.push(signal);
    started.resolve(signal);
    const pending = Promise.withResolvers<Response>();
    signal.addEventListener("abort", () => pending.reject(signal.reason), {
      once: true,
    });

    return pending.promise;
  });

  const first = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) =>
        client.streamBatches("select id").pipe(
          Stream.tap(() => Effect.promise(() => started.promise)),
          Stream.take(1),
          Stream.runCollect
        )
      ),
      Effect.provide(
        layer({
          account: "org-account",
          streamPartitionConcurrency: 2,
          token: Redacted.make("test-token"),
        })
      ),
      Effect.timeout("3 seconds")
    )
  );

  assert.deepEqual(first, [[{ ID: 0n }]]);
  assert.ok(signals.length > 0 && signals.length <= 2);
  assert.ok(signals.every((signal) => signal.aborted));
});

test("interrupting a batch stream while polling cancels the pending SQL statement", async (t) => {
  const requests: string[] = [];
  const polling = Promise.withResolvers<AbortSignal>();

  t.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    const { pathname } = new URL(url);
    requests.push(`${init.method} ${pathname}`);

    if (pathname.endsWith("/cancel")) {
      return Promise.resolve(Response.json({}));
    }

    if (init.method === "POST") {
      return Promise.resolve(
        Response.json({ statementHandle: "pending" }, { status: 202 })
      );
    }

    const { signal } = init;
    const pending = Promise.withResolvers<Response>();

    assert.ok(signal);
    signal.addEventListener("abort", () => pending.reject(signal.reason), {
      once: true,
    });
    polling.resolve(signal);

    return pending.promise;
  });

  const { exit, signal } = await Effect.runPromise(
    Effect.gen(function* interruptPendingStream() {
      const client = yield* SnowflakeClient;

      const fiber = yield* Effect.forkChild(
        Stream.runCollect(client.streamBatches("select id"))
      );

      const requestSignal = yield* Effect.promise(() => polling.promise);
      yield* Fiber.interrupt(fiber);

      return { exit: yield* Fiber.await(fiber), signal: requestSignal };
    }).pipe(Effect.provide(live), Effect.timeout("3 seconds"))
  );

  assert.ok(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause));
  assert.equal(signal.aborted, true);
  assert.deepEqual(requests, [
    "POST /api/v2/statements",
    "GET /api/v2/statements/pending",
    "POST /api/v2/statements/pending/cancel",
  ]);
});
