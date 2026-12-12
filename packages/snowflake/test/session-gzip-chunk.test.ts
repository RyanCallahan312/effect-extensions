import assert from "node:assert/strict";
import { test } from "node:test";
import { gzipSync } from "node:zlib";

import { Deferred, Effect, Fiber, Stream } from "effect";

import { maxArrowBytes } from "../src/internal/arrow.ts";
import {
  ChunkBudget,
  chunkTail,
  chunkBudgetState,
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

const decode = (data: Uint8Array) => Effect.succeed(data.byteLength);

test("partial chunk charges are returned before the same download retries", async () => {
  const budget = chunkBudgetState(4);

  const failure = new SessionError({
    kind: "transport",
    message: "fixture reset",
    operation: "chunk",
    queryId,
  });

  let attempts = 0;

  const retrying = Effect.suspend(() => {
    assert.equal(budget.decoded, 0);
    attempts += 1;
    const body = Stream.succeed(new Uint8Array(4));

    const source =
      attempts === 1
        ? Stream.concat(
            body,
            Stream.suspend(() => {
              assert.equal(budget.decoded, 4);

              return Stream.fail(failure);
            })
          )
        : body;

    return readSessionArrowChunkBody(source, queryId);
  }).pipe(Effect.scoped, Effect.retry({ times: 1 }));

  const read = chunkTail(
    [{ budget, download: retrying, rowCount: 1 }],
    decode,
    1
  );

  assert.deepEqual(await Effect.runPromise(Stream.runCollect(read)), [4]);
  assert.equal(attempts, 2);
  assert.equal(budget.decoded, 0);
});

test(
  "a parked gzip result shares capacity with other reads, including their encoded input",
  timeout,
  async () => {
    const wide = new Uint8Array(1024 * 1024);
    const tiny = new Uint8Array(2048);
    const budget = chunkBudgetState(wide.length + tiny.length);

    const prepare = (bytes: Uint8Array) =>
      prepareChunks(
        queryId,
        [{ rowCount: 1, url: "https://storage.example.test/chunk" }],
        "https://fixture.snowflakecomputing.com",
        () => Promise.resolve(new Response(Uint8Array.from(bytes)))
      ).pipe(Effect.provideService(ChunkBudget, budget));

    await Effect.runPromise(
      Effect.gen(function* checkCoexistingReads() {
        const started = yield* Deferred.make<true>();
        const large = yield* prepare(gzipSync(wide));
        const encoded = yield* prepare(gzipSync(tiny, { level: 0 }));
        const plain = yield* prepare(tiny);

        const parked = chunkTail(
          large,
          () =>
            Deferred.succeed(started, true).pipe(Effect.andThen(Effect.never)),
          1
        );

        const fiber = yield* Effect.forkChild(Stream.runDrain(parked));
        yield* Deferred.await(started);
        assert.equal(budget.decoded, wide.length);
        assert.equal(budget.encoded, 0);

        // The decoded bytes fit, but their uncompressed gzip envelope does not.
        const error = yield* Effect.flip(
          Stream.runDrain(chunkTail(encoded, decode, 1))
        );

        assert.match(error.message, /prefetched chunks/u);
        assert.deepEqual(
          yield* Stream.runCollect(chunkTail(plain, decode, 1)),
          [tiny.length]
        );
        assert.equal(budget.decoded, wide.length);

        yield* Fiber.interrupt(fiber);
        assert.equal(budget.decoded, 0);
        assert.deepEqual(
          yield* Stream.runCollect(chunkTail(encoded, decode, 1)),
          [tiny.length]
        );
        assert.equal(budget.encoded, 0);
        assert.equal(budget.decoded, 0);
      })
    );
  }
);

test(
  "early return and decoder failure release every out-of-order page",
  timeout,
  async () => {
    const budget = chunkBudgetState(8);

    const chunks = await Effect.runPromise(
      prepareChunks(
        queryId,
        [1, 2].map((id) => ({
          rowCount: 1,
          url: `https://storage.example.test/${id}`,
        })),
        "https://fixture.snowflakecomputing.com",
        () => Promise.resolve(new Response("1234"))
      ).pipe(Effect.provideService(ChunkBudget, budget))
    );

    await Effect.runPromise(
      Effect.gen(function* verifyCleanup() {
        for (const reject of [false, true]) {
          const ready = yield* Deferred.make<true>();

          const read = chunkTail(
            chunks,
            (bytes, _, index) => {
              if (index === 2) {
                return Deferred.succeed(ready, true).pipe(
                  Effect.as(bytes.length)
                );
              }

              return Deferred.await(ready).pipe(
                Effect.flatMap(() => {
                  assert.equal(budget.decoded, 8);

                  return reject
                    ? Effect.fail(
                        new SessionError({
                          kind: "protocol",
                          message: "decode failed",
                          operation: "chunk",
                        })
                      )
                    : decode(bytes);
                })
              );
            },
            2
          );

          const first = Stream.runCollect(Stream.take(read, 1));

          if (reject) {
            const error = yield* Effect.flip(first);
            assert.equal(error.message, "decode failed");
          } else {
            assert.deepEqual(yield* first, [4]);
          }

          assert.equal(budget.decoded, 0);
        }
      })
    );
  }
);

test(
  "unknown-size chunks share the byte cap while the first decode is blocked",
  timeout,
  async () => {
    await Effect.runPromise(
      Effect.gen(function* verifyAggregateLimit() {
        const decoding = yield* Deferred.make<true>();
        const finished = yield* Deferred.make<true>();

        const [chunk, tail] = yield* prepareChunks(
          queryId,
          [
            { rowCount: 1, url: "https://storage.example.test/chunk/1" },
            { rowCount: 1, url: "https://storage.example.test/chunk/2" },
          ],
          "https://fixture.snowflakecomputing.com",
          () => Promise.resolve(new Response(new Uint8Array(3)))
        );

        assert.ok(chunk && tail);

        const second = {
          ...tail,
          download: Deferred.await(decoding).pipe(
            Effect.andThen(tail.download),
            Effect.ensuring(Deferred.succeed(finished, true))
          ),
        };

        const read = chunkTail(
          [chunk, second],
          (_, _count, index) =>
            index === 1
              ? Deferred.succeed(decoding, true).pipe(
                  Effect.andThen(Deferred.await(finished))
                )
              : Effect.succeed(true),
          2,
          5
        );

        const error = yield* Effect.flip(Stream.runDrain(read));
        assert.equal(error.chunkIndex, 2);
        assert.match(error.message, /prefetched chunks/u);
      })
    );
  }
);

test(
  "prefetched bytes use decompressed size and release capacity in delivery order",
  timeout,
  async () => {
    const payload = new Uint8Array(512);
    const gzip = Uint8Array.from(gzipSync(payload));
    assert.ok(gzip.byteLength < 256);

    const chunks = await Effect.runPromise(
      prepareChunks(
        queryId,
        Array.from({ length: 3 }, (_, index) => ({
          rowCount: 1,
          uncompressedSize: 512,
          url: `https://storage.example.test/chunk/${index}`,
        })),
        "https://fixture.snowflakecomputing.com",
        () => Promise.resolve(new Response(gzip))
      )
    );

    const read = chunkTail(chunks, decode, 3, 512);
    assert.deepEqual(
      await Effect.runPromise(Stream.runCollect(read)),
      [512, 512, 512]
    );
    assert.deepEqual(
      await Effect.runPromise(Stream.runCollect(read)),
      [512, 512, 512]
    );

    const error = await Effect.runPromise(
      Effect.flip(Stream.runDrain(chunkTail(chunks, decode, 3, 256)))
    );

    assert.equal(error.chunkIndex, 1);
    assert.equal(error.operation, "chunk");
    assert.equal(error.kind, "protocol");
    assert.match(error.message, /prefetched chunks/u);
  }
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
