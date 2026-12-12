import assert from "node:assert/strict";
import { test } from "node:test";

import { Context, Effect, Layer, ManagedRuntime, Stream } from "effect";

import {
  manageClient,
  rowsInBatch,
  singleBatch,
} from "../src/internal/js-runtime.ts";

test("a stream read failure stays primary when its cleanup also fails", async (context) => {
  const Service = Context.Service<object>("snowflake/test/JsRuntime");
  const runtime = ManagedRuntime.make(Layer.succeed(Service, {}));

  const managed = manageClient(runtime, (services) =>
    Context.get(services, Service)
  );

  context.after(managed.close);

  const readFailure = new Error("fixture read failed");
  const cleanupFailure = new Error("fixture cleanup failed");

  const stream = Stream.unwrap(
    Effect.acquireRelease(Effect.succeed(Stream.fail(readFailure)), () =>
      Effect.die(cleanupFailure)
    )
  );

  const iterable = managed.asAsyncIterable(() => stream, singleBatch);
  const reader = iterable[Symbol.asyncIterator]();

  await assert.rejects(reader.next(), (error) => error === readFailure);
  const cleanup = reader.return?.();

  assert.ok(cleanup);
  await assert.rejects(cleanup, (error) => error === cleanupFailure);
});

test("concurrent next calls deliver rows in order across empty batches", async (context) => {
  const runtime = ManagedRuntime.make(Layer.empty);
  const managed = manageClient(runtime, () => null);

  context.after(managed.close);

  const rows = Array.from({ length: 1600 }, (_, row) => row);

  const batches = rows.flatMap((row) =>
    row % 3 === 0 ? [[], [row]] : [[row]]
  );

  const iterable = managed.asAsyncIterable(
    () => Stream.fromArray(batches),
    rowsInBatch
  );

  const reader = iterable[Symbol.asyncIterator]();

  const results = await Promise.all(
    Array.from({ length: rows.length + 2 }, () => reader.next())
  );

  assert.deepEqual(
    results.slice(0, rows.length),
    rows.map((value) => ({ done: false, value }))
  );
  assert.deepEqual(results.slice(rows.length), [
    { done: true, value: undefined },
    { done: true, value: undefined },
  ]);
});

test("buffered rows cannot overtake queued pulls or survive caller cancellation", async (context) => {
  const managed = manageClient(ManagedRuntime.make(Layer.empty), () => null);
  context.after(managed.close);
  const controller = new AbortController();

  const source = managed.asAsyncIterable(
    () => Stream.fromArray([[1, 2, 3], [], [4, 5, 6]]),
    rowsInBatch,
    { signal: controller.signal }
  );

  const reader = source[Symbol.asyncIterator]();
  assert.deepEqual(await reader.next(), { done: false, value: 1 });

  const results = await Promise.all([
    reader.next(),
    reader.next(),
    reader.next(),
    reader.next(),
  ]);

  assert.deepEqual(
    results.map((item) => item.value),
    [2, 3, 4, 5]
  );
  const reason = new Error("cancel buffered rows");
  controller.abort(reason);
  await assert.rejects(reader.next(), (error) => error === reason);
  await reader.return?.();
});
