import assert from "node:assert/strict";
import { test } from "node:test";
import { gzipSync } from "node:zlib";

import { Effect, Stream } from "effect";

import { maxArrowBytes } from "../src/internal/arrow.ts";
import {
  prepareChunks,
  readSessionArrowChunkBody,
} from "../src/internal/session-chunks.ts";
import { SessionError } from "../src/internal/session-error.ts";

const queryId = "fixture-query";
const timeout = { timeout: 5000 };

const sizeError = {
  kind: "protocol",
  message: /exceeded its byte limit/u,
  operation: "chunk",
  queryId,
};

const streamOf = (blocks: readonly Uint8Array[]) =>
  new ReadableStream<Uint8Array<ArrayBuffer>>({
    start(controller) {
      for (const block of blocks) {
        controller.enqueue(Uint8Array.from(block));
      }

      controller.close();
    },
  });

const download = async (fetch: typeof globalThis.fetch) => {
  const [chunk] = await Effect.runPromise(
    prepareChunks(
      queryId,
      [{ rowCount: 1, url: "https://storage.example.test/chunk" }],
      "https://fixture.snowflakecomputing.com",
      fetch
    )
  );

  assert.ok(chunk);

  return chunk.download;
};

const readBlocks = (blocks: readonly Uint8Array[], limit: number) =>
  Effect.runPromise(
    Effect.scoped(
      readSessionArrowChunkBody(Stream.fromArray(blocks), queryId, limit)
    )
  );

test(
  "a missing Content-Encoding and split gzip signature still decode exactly",
  timeout,
  async () => {
    const payload = new TextEncoder().encode("snow".repeat(100));
    const compressed = gzipSync(payload);

    const read = await download(() =>
      Promise.resolve(
        new Response(
          streamOf([
            new Uint8Array(),
            compressed.subarray(0, 1),
            new Uint8Array(),
            compressed.subarray(1, 2),
            compressed.subarray(2),
          ])
        )
      )
    );

    assert.deepEqual(await Effect.runPromise(read), payload);
  }
);

test(
  "gzip preserves a typed source failure during decompression",
  timeout,
  async () => {
    const sourceError = new SessionError({
      kind: "transport",
      message: "Connection terminated",
      operation: "chunk",
      queryId,
    });

    const initial = gzipSync(Uint8Array.of(42)).subarray(0, 12);

    const stream = Stream.concat(
      Stream.succeed(initial),
      Stream.fail(sourceError)
    );

    const failed = await Effect.runPromise(
      Effect.scoped(Effect.flip(readSessionArrowChunkBody(stream, queryId)))
    );

    assert.equal(failed, sourceError);
  }
);

test(
  "ordinary decoded blocks retain the single-buffer fast path",
  timeout,
  async () => {
    const payload = Uint8Array.of(1, 2, 3, 4);
    assert.equal(await readBlocks([payload], 4), payload);
    assert.deepEqual(
      await readBlocks([Uint8Array.of(0x1f), Uint8Array.of(0x8c, 0xff)], 3),
      Uint8Array.of(0x1f, 0x8c, 0xff)
    );

    const read = await download(() =>
      Promise.resolve(
        new Response(streamOf([payload]), {
          headers: { "content-encoding": "gzip" },
        })
      )
    );

    assert.deepEqual(await Effect.runPromise(read), payload);
  }
);

test(
  "bounds advertised, streamed encoded and streamed decoded bytes independently",
  timeout,
  async () => {
    let pulled = false;

    const oversizedHeader = await download(() =>
      Promise.resolve(
        new Response(
          new ReadableStream(
            {
              pull() {
                pulled = true;
              },
            },
            { highWaterMark: 0 }
          ),
          { headers: { "content-length": String(maxArrowBytes + 1) } }
        )
      )
    );

    await assert.rejects(Effect.runPromise(oversizedHeader), sizeError);
    assert.equal(pulled, false);

    const encoded = gzipSync(new Uint8Array());
    await assert.rejects(
      readBlocks(
        [encoded.subarray(0, 2), encoded.subarray(2)],
        encoded.length - 1
      ),
      sizeError
    );
    const decoded = gzipSync(new Uint8Array(4096));
    assert.ok(decoded.length < 64);
    await assert.rejects(readBlocks([decoded], 64), sizeError);
    await assert.rejects(
      readBlocks([Uint8Array.of(1, 2), Uint8Array.of(3, 4)], 3),
      sizeError
    );
  }
);

test(
  "invalid gzip can fail and cancel the HTTP reader before encoded EOF",
  timeout,
  async () => {
    const bytes = Uint8Array.from(gzipSync(Uint8Array.of(42)));
    bytes[2] = 0;
    const cancelled = Promise.withResolvers<boolean>();

    const read = await download(() =>
      Promise.resolve(
        new Response(
          new ReadableStream({
            cancel() {
              cancelled.resolve(true);
            },
            start(controller) {
              controller.enqueue(bytes);
            },
          })
        )
      )
    );

    await assert.rejects(
      Effect.runPromise(read.pipe(Effect.timeout("2 seconds"))),
      {
        kind: "protocol",
        message: /contains invalid gzip/u,
        operation: "chunk",
        queryId,
      }
    );
    assert.equal(await cancelled.promise, true);
  }
);

test(
  "aborting a bare gzip download cancels a pending HTTP body read",
  timeout,
  async () => {
    const bytes = Uint8Array.from(gzipSync(new Uint8Array(1024)));
    const reading = Promise.withResolvers<boolean>();
    const cancelled = Promise.withResolvers<boolean>();
    const controller = new AbortController();

    const read = await download(() =>
      Promise.resolve(
        new Response(
          new ReadableStream(
            {
              cancel() {
                cancelled.resolve(true);
              },
              pull() {
                reading.resolve(true);
              },
              start(body) {
                body.enqueue(bytes.subarray(0, 12));
              },
            },
            { highWaterMark: 0 }
          )
        )
      )
    );

    const interrupted = assert.rejects(
      Effect.runPromise(read, { signal: controller.signal })
    );

    await reading.promise;
    controller.abort();
    await Promise.all([interrupted, cancelled.promise]);
  }
);
