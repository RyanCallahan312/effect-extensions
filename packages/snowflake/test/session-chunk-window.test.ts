import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";

import { Effect, Fiber, Layer, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import {
  ConnectorSession,
  layerWithHttpClient,
  readArrowColumn,
  streamArrowIpc,
} from "../src/session.ts";

const ipc = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
);

const rowtype = [
  { name: "ID", precision: 38, scale: 0, type: "fixed" },
  { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
  { name: "B", type: "boolean" },
  { name: "OCTETS", type: "binary" },
  { name: "TXT", type: "text" },
];

const count = 8;
const textOffset = ipc.lastIndexOf("snow");

assert.notEqual(textOffset, -1);

const bytesFor = (index: number) => {
  const bytes = Uint8Array.from(ipc);
  bytes[textOffset] = 0x30 + index;

  return bytes;
};

const fixture = (limit: number, binaryMode: "copy" | "view" = "copy") => {
  const started: number[] = [];
  const completed: number[] = [];
  const first = Promise.withResolvers<Response>();
  const windowReady = Promise.withResolvers<boolean>();

  const fetch: typeof globalThis.fetch = (input) => {
    const path = new URL(String(input)).pathname;

    if (path.startsWith("/chunk/")) {
      const index = Number(path.slice("/chunk/".length));
      started.push(index);

      if (index === 0) {
        if (limit === 1) {
          windowReady.resolve(true);
        }

        return first.promise;
      }

      return Promise.resolve(
        new Response(
          new ReadableStream(
            {
              pull(controller) {
                controller.enqueue(bytesFor(index));
                controller.close();

                completed.push(index);

                if (completed.length === limit - 1) {
                  windowReady.resolve(true);
                }
              },
            },
            { highWaterMark: 0 }
          )
        )
      );
    }

    if (path === "/session/v1/login-request") {
      return Promise.resolve(
        Response.json({ data: { token: "fixture" }, success: true })
      );
    }

    if (path === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(path, "/queries/v1/query-request");

    return Promise.resolve(
      Response.json({
        data: {
          chunks: Array.from({ length: count }, (_, index) => ({
            rowCount: 1,
            url: `https://storage.example.test/chunk/${index}`,
          })),
          queryId: "41f63b2e-b99d-4eab-be23-86e7769874a0",
          queryResultFormat: "arrow",
          rowsetBase64: ipc.toString("base64"),
          rowtype,
          statementTypeId: 4096,
          total: count + 1,
        },
        success: true,
      })
    );
  };

  const layer = layerWithHttpClient({
    account: "fixture",
    binaryMode,
    streamChunkConcurrency: limit,
    token: Redacted.make("local-token"),
    username: "fixture",
  }).pipe(
    Layer.provide(
      FetchHttpClient.layer.pipe(
        Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch))
      )
    )
  );

  return { completed, first, layer, started, windowReady };
};

const readyIndices = (length: number) =>
  Array.from({ length }, (_, index) => index);

for (const limit of [1, 2, 3]) {
  test(
    `Arrow IPC stream bounds external reads while the first chunk or consumer is stalled (concurrency ${limit})`,
    { timeout: 5000 },
    async () => {
      const { completed, first, layer, started, windowReady } = fixture(limit);

      await Effect.runPromise(
        Effect.gen(function* observeDownloadWindow() {
          const pull = yield* Stream.toPull(streamArrowIpc("SELECT fixture"));
          const [inline] = yield* pull;
          assert.deepEqual(Buffer.from(inline.bytes), ipc);
          assert.deepEqual(started, []);

          const slow = yield* Effect.forkChild(pull);
          yield* Effect.promise(() => windowReady.promise);
          // Give the immediately ready requests a scheduler turn while the head is held.
          yield* Effect.promise(() => nextTurn());
          assert.deepEqual(
            completed.toSorted((a, b) => a - b),
            readyIndices(limit).slice(1)
          );
          assert.deepEqual(started, readyIndices(limit));

          first.resolve(new Response(bytesFor(0)));
          const [head] = yield* Fiber.join(slow);
          assert.deepEqual(head.bytes, bytesFor(0));

          // Keep the reader parked after one delivery. At most one freed slot can refill.
          yield* Effect.promise(() => nextTurn());
          assert.deepEqual(started, readyIndices(limit === 1 ? 1 : limit + 1));

          for (let index = 1; index < count; index += 1) {
            const [chunk] = yield* pull;
            assert.deepEqual(chunk.bytes, bytesFor(index));
          }

          assert.deepEqual(started, readyIndices(count));
        }).pipe(Effect.scoped, Effect.provide(layer))
      );
    }
  );
}

test("retained Arrow views remain readable after an ordered prefetch is stopped early", async () => {
  const { completed, first, layer, started, windowReady } = fixture(3, "view");

  const retained = await Effect.runPromise(
    Effect.gen(function* retainAcrossEarlyExit() {
      const session = yield* ConnectorSession;

      const pull = yield* Stream.toPull(
        session.streamArrowBatches("SELECT fixture")
      );

      const [inline] = yield* pull;
      assert.deepEqual(started, []);
      const pending = yield* Effect.forkChild(pull);
      yield* Effect.promise(() => windowReady.promise);
      assert.deepEqual(started, [0, 1, 2]);
      assert.equal(completed.length * ipc.byteLength, 2 * ipc.byteLength);
      first.resolve(new Response(bytesFor(0)));
      const [firstStored] = yield* Fiber.join(pending);
      yield* Effect.promise(() => nextTurn());
      assert.deepEqual(started, [0, 1, 2, 3]);
      assert.ok(completed.length * ipc.byteLength <= 3 * ipc.byteLength);

      return [inline, firstStored];
    }).pipe(Effect.scoped, Effect.provide(layer))
  );

  const [inline, firstStored] = retained;
  assert.ok(inline && firstStored);
  const [view] = readArrowColumn(firstStored, 3);
  const [secondView] = readArrowColumn(firstStored, 3);
  const [inlineView] = readArrowColumn(inline, 3);
  assert.ok(view instanceof Uint8Array && secondView instanceof Uint8Array);
  assert.ok(inlineView instanceof Uint8Array);
  assert.equal(view.buffer, secondView.buffer);
  assert.notEqual(view.buffer, inlineView.buffer);
  assert.ok(view.buffer.byteLength >= ipc.byteLength);
  assert.deepEqual(readArrowColumn(inline, 4), ["snow"]);
  assert.deepEqual(readArrowColumn(firstStored, 4), ["0now"]);
  assert.deepEqual(view, Uint8Array.of(0, 255));
  assert.deepEqual(started, [0, 1, 2, 3]);
});
