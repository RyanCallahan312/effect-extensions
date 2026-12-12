import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { Effect, Fiber, Layer, Redacted, Schema, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { metadataReader } from "../src/internal/arrow-flatbuffer.ts";
import * as Pool from "../src/session-pool.ts";
import {
  ConnectorSession,
  layerWithHttpClient,
  readArrowColumn,
  streamArrowIpc,
} from "../src/session.ts";

const bytes = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
);

const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";

const columns = [
  { name: "ID", precision: 38, scale: 0, type: "fixed" },
  { byteLength: null, name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
  { byteLength: 0, name: "B", type: "boolean" },
  { byteLength: 16, length: 16, name: "OCTETS", type: "binary" },
  { byteLength: 16, length: 0, name: "TXT", type: "text" },
];

const arrow = {
  chunks: [{ rowCount: 1, url: "https://storage.example.test/chunk" }],
  queryId,
  queryResultFormat: "arrow",
  rowsetBase64: bytes.toString("base64"),
  rowtype: columns,
  statementTypeId: 4096,
  total: 2,
};

const config = {
  account: "fixture",
  token: Redacted.make("local-token"),
  transformResultNames: () => {
    throw new Error("raw IPC must bypass the mapper");
  },
  username: "fixture",
};

const fixture = (
  data: Schema.Json = arrow,
  pooled = false,
  getChunk?: (init: RequestInit | undefined) => Promise<Response>
) => {
  const trace: string[] = [];

  const fetch: typeof globalThis.fetch = (input, init) => {
    const { pathname } = new URL(String(input));
    trace.push(pathname);

    switch (pathname) {
      case "/session/v1/login-request": {
        return Promise.resolve(
          Response.json({
            data: { token: "test-session" },
            success: true,
          })
        );
      }

      case "/queries/v1/query-request": {
        return Promise.resolve(Response.json({ data, success: true }));
      }

      case "/chunk": {
        return (
          getChunk?.(init) ??
          Promise.resolve(new Response(Uint8Array.from(bytes)))
        );
      }

      case "/session": {
        return Promise.resolve(Response.json({ success: true }));
      }

      default: {
        throw new Error("unexpected test request");
      }
    }
  };

  const http = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch))
  );

  const layer = (
    pooled
      ? Pool.layerWithHttpClient(config, { maxConnections: 1 })
      : layerWithHttpClient(config)
  ).pipe(Layer.provide(http));

  return { layer, trace };
};

test("wire failures retain the external chunk and lazy cell coordinates", async () => {
  const corrupted = Uint8Array.from(bytes);
  const index = bytes.lastIndexOf("snow");
  assert.ok(index !== -1);
  corrupted[index] = 255;

  const { layer } = fixture(arrow, false, () =>
    Promise.resolve(new Response(corrupted))
  );

  await Effect.runPromise(
    Effect.gen(function* checkDecodeLocation() {
      const session = yield* ConnectorSession;
      const error = yield* Effect.flip(session.queryValues("SELECT fixture"));
      assert.equal(error.operation, "decode");
      assert.equal(error.decodeSource, "wire");
      assert.equal(error.chunkIndex, 1);
      assert.equal(error.batchIndex, 0);
      assert.equal(error.rowIndex, 0);
      assert.equal(error.columnIndex, 4);
    }).pipe(Effect.provide(layer))
  );
});

test("an unsuccessful chunk download retains its index and HTTP status", async () => {
  const { layer } = fixture(arrow, false, () =>
    Promise.resolve(new Response(null, { status: 403 }))
  );

  await Effect.runPromise(
    Effect.gen(function* checkDownloadLocation() {
      const session = yield* ConnectorSession;
      const error = yield* Effect.flip(session.queryValues("SELECT fixture"));
      assert.equal(error.operation, "chunk");
      assert.equal(error.status, 403);
      assert.equal(error.queryId, queryId);
      assert.equal(error.chunkIndex, 1);
    }).pipe(Effect.provide(layer))
  );
});

test("Arrow IPC bytes survive pool scope close and bypass named decoding", async () => {
  const { layer, trace } = fixture(arrow, true);

  const chunks = await Effect.runPromise(
    Effect.gen(function* consumeIpc() {
      const source = streamArrowIpc("SELECT typed");
      const [inline] = yield* source.pipe(Stream.take(1), Stream.runCollect);
      assert.ok(inline);
      assert.deepEqual(Buffer.from(inline.bytes), bytes);
      assert.equal(trace.includes("/chunk"), false);
      inline.bytes.fill(0);
      assert.ok(Object.isFrozen(inline.columns));
      assert.ok(inline.columns.every((column) => Object.isFrozen(column)));

      return yield* Stream.runCollect(source);
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(trace, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/chunk",
    "/session",
  ]);
  assert.equal(chunks.length, 2);

  for (const chunk of chunks) {
    assert.equal(chunk.queryId, queryId);
    assert.equal(chunk.rowCount, 1);
    assert.deepEqual(
      chunk.columns.map(({ name }) => name),
      columns.map(({ name }) => name)
    );
    assert.deepEqual(Buffer.from(chunk.bytes), bytes);
  }
});

test("Arrow IPC emits no phantom inline chunk with empty bytes", async () => {
  const { layer, trace } = fixture({ ...arrow, rowsetBase64: "", total: 1 });

  const chunks = await Effect.runPromise(
    Stream.runCollect(streamArrowIpc("SELECT typed")).pipe(
      Effect.provide(layer)
    )
  );

  assert.equal(chunks.length, 1);
  assert.equal(trace.filter((path) => path === "/chunk").length, 1);
});

test("interrupting pooled Arrow IPC aborts the in-flight chunk download", async () => {
  const entered = Promise.withResolvers<AbortSignal>();

  const { layer } = fixture(arrow, true, (init) => {
    const signal = init?.signal;
    assert.ok(signal);
    const pending = Promise.withResolvers<Response>();
    signal.addEventListener("abort", () => pending.reject(signal.reason), {
      once: true,
    });
    entered.resolve(signal);

    return pending.promise;
  });

  await Effect.runPromise(
    Effect.gen(function* interruptChunk() {
      const reader = yield* Effect.forkChild(
        Stream.runDrain(streamArrowIpc("SELECT typed"))
      );

      const signal = yield* Effect.promise(() => entered.promise);
      yield* Fiber.interrupt(reader);
      assert.ok(signal.aborted);

      const next = yield* streamArrowIpc("SELECT next").pipe(
        Stream.take(1),
        Stream.runCollect
      );

      assert.equal(next.length, 1);
    }).pipe(Effect.provide(layer), Effect.timeout("3 seconds"))
  );
});

for (const { data, kind, downloaded, description } of [
  {
    data: { ...arrow, total: 3 },
    description: "mismatched inline count",
    downloaded: false,
    kind: "protocol",
  },
  {
    data: {
      ...arrow,
      chunks: [{ rowCount: 2, url: "https://storage.example.test/chunk" }],
      total: 3,
    },
    description: "mismatched external count",
    downloaded: true,
    kind: "protocol",
  },
  {
    data: {
      queryId,
      queryResultFormat: "json",
      rowset: [],
      rowtype: [],
      total: 0,
    },
    description: "JSON response",
    downloaded: false,
    kind: "unsupported",
  },
  {
    data: { ...arrow, queryResultFormat: "unsupported-private-format" },
    description: "response declaring an unsupported result format",
    downloaded: false,
    kind: "unsupported",
  },
]) {
  test(`Arrow IPC rejects a ${description} without replay`, async () => {
    const { layer, trace } = fixture(data);

    const error = await Effect.runPromise(
      Stream.runCollect(streamArrowIpc("public SQL")).pipe(
        Effect.provide(layer),
        Effect.flip
      )
    );

    assert.equal(error.kind, kind);
    assert.equal(error.queryId, queryId);
    assert.doesNotMatch(error.message, /unsupported-private-format/u);
    assert.equal(
      trace.filter((path) => path === "/queries/v1/query-request").length,
      1
    );
    assert.equal(trace.includes("/chunk"), downloaded);
  });
}

const malformedRecord = (
  target: "body" | "buffer" | "missing" | "nodes" | "rows" | "nulls"
) => {
  const changed = Buffer.from(bytes);
  const recordStart = 8 + changed.readInt32LE(4);
  const metadataStart = recordStart + 8;
  const metadataLength = changed.readInt32LE(recordStart + 4);

  const metadata = metadataReader(
    changed.subarray(metadataStart, metadataStart + metadataLength)
  );

  const message = metadata.table(metadata.relativeOffset(0));
  assert.equal(metadata.scalar(message, 1, 1), 3);

  let length = metadata.field(message, 3, 8);

  if (target !== "body") {
    const header = metadata.reference(message, 2);
    assert.ok(header !== null);
    const record = metadata.table(header);

    if (target === "nodes" || target === "rows" || target === "nulls") {
      const nodes = metadata.vector(record, 1, 16);
      assert.ok(nodes.count > 0);

      if (target === "nodes") {
        metadata.view.setUint32(nodes.start - 4, nodes.count - 1, true);
      } else if (target === "rows") {
        metadata.view.setBigInt64(nodes.start, 0n, true);
      } else {
        metadata.view.setBigInt64(nodes.start + 8, 2n, true);
      }

      return changed;
    }

    const buffers = metadata.vector(record, 2, 16);
    assert.ok(buffers.count > 0);

    if (target === "missing") {
      metadata.view.setUint32(buffers.start - 4, 0, true);

      return changed;
    }

    length = buffers.start + 8;
  }

  assert.ok(length !== null);
  metadata.view.setBigInt64(length, 2n ** 40n, true);

  return changed;
};

const corruptFrames = [
  { data: bytes.subarray(0, 10), name: "truncated message metadata" },
  { data: bytes.subarray(0, -9), name: "truncated record body" },
  { data: bytes.subarray(0, -1), name: "partial end-of-stream frame" },
  { data: malformedRecord("body"), name: "oversized declared record body" },
  { data: malformedRecord("buffer"), name: "oversized declared record buffer" },
  { data: malformedRecord("missing"), name: "missing record buffers" },
  { data: malformedRecord("nodes"), name: "missing field nodes" },
  { data: malformedRecord("rows"), name: "inconsistent root row counts" },
  { data: malformedRecord("nulls"), name: "excess null counts" },
];

const replayFailure = (data: Uint8Array, mode: "query" | "typed" | "raw") => {
  const { layer, trace } = fixture(arrow, true, () =>
    Promise.resolve(new Response(Uint8Array.from(data)))
  );

  return Effect.gen(function* inspectFailure() {
    const session = yield* ConnectorSession;

    const sql = "SELECT private expression";
    const delivered: number[] = [];
    const record = (rows: number) => Effect.sync(() => delivered.push(rows));

    const requests = {
      query: () => session.queryValues(sql),
      raw: () =>
        Stream.runForEach(streamArrowIpc(sql), (chunk) =>
          record(chunk.rowCount)
        ),
      typed: () =>
        Stream.runForEach(session.streamArrowBatches(sql), (batch) =>
          record(batch.numRows)
        ),
    };

    const error = yield* Effect.flip(requests[mode]());
    // Only the valid inline batch may escape before the external chunk fails.
    assert.deepEqual(delivered, mode === "query" ? [] : [1]);
    assert.equal(error.operation, "decode");
    assert.equal(error.kind, "protocol");
    assert.equal(error.queryId, queryId);
    assert.doesNotMatch(
      JSON.stringify(error),
      /private expression|storage\.example/u
    );
    assert.deepEqual(trace, [
      "/session/v1/login-request",
      "/queries/v1/query-request",
      "/chunk",
    ]);
  }).pipe(Effect.provide(layer));
};

for (const { data, name } of corruptFrames) {
  test(`typed and raw Arrow reject ${name} in an external chunk without query replay`, async () => {
    await Effect.runPromise(
      Effect.all([
        replayFailure(data, "query"),
        replayFailure(data, "typed"),
        replayFailure(data, "raw"),
      ])
    );
  });
}

test("PyArrow dictionary replacement and delta preserve earlier batch values after close", async () => {
  const dictionary = Schema.decodeUnknownSync(
    Schema.Struct({ data: Schema.Json })
  )(
    JSON.parse(
      readFileSync(
        new URL("../e2e/fixtures/dictionary.json", import.meta.url),
        "utf-8"
      )
    )
  );

  const { layer, trace } = fixture(dictionary.data);

  const batches = await Effect.runPromise(
    Effect.gen(function* readDictionaryReplacements() {
      const session = yield* ConnectorSession;

      return yield* Stream.runCollect(
        session.streamArrowBatches("SELECT D, N, B, L")
      );
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(
    batches.map((batch) => readArrowColumn(batch, 0)),
    [
      ["雪", null, null],
      ["replacement", null, "replacement"],
      ["delta", "replacement", null],
    ]
  );
  assert.deepEqual(trace, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});

test("a custom connector without the optional Arrow IPC method fails with a typed diagnostic", async () => {
  const { layer, trace } = fixture();

  const error = await Effect.runPromise(
    Effect.gen(function* legacyConnector() {
      const { streamArrowIpc: _rawIpc, ...legacy } = yield* ConnectorSession;

      return yield* Stream.runCollect(streamArrowIpc("SELECT typed")).pipe(
        Effect.provideService(ConnectorSession, legacy),
        Effect.flip
      );
    }).pipe(Effect.provide(layer))
  );

  assert.equal(error.kind, "unsupported");
  assert.doesNotMatch(error.message, /SELECT typed/u);
  assert.equal(trace.includes("/queries/v1/query-request"), false);
});
