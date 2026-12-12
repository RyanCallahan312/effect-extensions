import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { openSession, readArrowColumn } from "../src/session-js.ts";
import type { ConnectorArrowBatch } from "../src/session.ts";

const config = {
  account: "fixture",
  token: "fixture-token",
  username: "fixture",
};

const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";

const encoded = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
).toString("base64");

const rowtype = [
  { name: "ID", precision: 38, scale: 0, type: "fixed" },
  { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
  { name: "B", type: "boolean" },
  { name: "OCTETS", type: "binary" },
  { byteLength: 16, length: 0, name: "TXT", nullable: true, type: "text" },
];

const fixture = (
  context: TestContext,
  tail?: {
    readonly rowCount: number;
    readonly bytes: Uint8Array<ArrayBuffer>;
  }
) => {
  const paths: string[] = [];
  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    const { pathname } = new URL(input);
    paths.push(pathname);

    if (pathname === "/chunk" && tail !== undefined) {
      const body = new ReadableStream<Uint8Array<ArrayBuffer>>({
        start(controller) {
          controller.enqueue(tail.bytes);
          controller.close();
        },
      });

      return Promise.resolve(new Response(body));
    }

    if (pathname === "/session/v1/login-request") {
      return Promise.resolve(
        Response.json({ data: { token: "local-session" }, success: true })
      );
    }

    if (pathname === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(pathname, "/queries/v1/query-request");
    const { sqlText } = JSON.parse(String(init.body));
    const empty = sqlText === "duplicate labels";
    const rows = empty ? 0 : 1;

    const chunks =
      sqlText === "chunked" && tail !== undefined
        ? [
            {
              rowCount: tail.rowCount,
              url: "https://storage.example.test/chunk",
            },
          ]
        : [];

    return Promise.resolve(
      Response.json({
        data: {
          chunks,
          queryId,
          queryResultFormat: "arrow",
          rowsetBase64: empty ? "" : encoded,
          rowtype: empty ? [rowtype[0], rowtype[0]] : rowtype,
          total:
            sqlText === "invalid count" ? 2 : rows + (chunks[0]?.rowCount ?? 0),
        },
        success: true,
      })
    );
  });

  return paths;
};

test("columnar results survive logout and streamed reads are lazy", async (context) => {
  const paths = fixture(context);
  const session = await openSession(config);
  context.after(session.close);
  const unread = session.streamValues("SELECT values");
  assert.deepEqual(paths, ["/session/v1/login-request"]);
  const rows = [];

  for await (const row of unread) {
    rows.push(row);
  }

  assert.deepEqual(rows, [
    [
      9_007_199_254_740_993n,
      "-9876543210123456789.0123",
      true,
      Uint8Array.of(0, 255),
      "snow",
    ],
  ]);
  const result = await session.execute("SELECT values");
  const closing = session.close();
  assert.equal(session.close(), closing);
  await closing;
  assert.deepEqual(result.names, ["ID", "AMOUNT", "B", "OCTETS", "TXT"]);
  assert.deepEqual(result.columns, rowtype);
  assert.ok(Object.isFrozen(result.columns));
  assert.ok(result.columns?.every((column) => Object.isFrozen(column)));
  assert.equal(result.queryId, queryId);
  assert.equal(result.batches[0]?.get(0, 0), rows[0]?.[0]);
  assert.deepEqual(result.batches[0]?.getColumn?.(0), [9_007_199_254_740_993n]);
  await assert.rejects(session.query("SELECT closed"), /closed/u);
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});

test("a short remote chunk fails a collected query without discarding the session", async (context) => {
  const paths = fixture(context, {
    bytes: Uint8Array.from(Buffer.from(encoded, "base64")),
    rowCount: 2,
  });

  const session = await openSession(config);
  context.after(session.close);
  const decodeError = { name: "SessionError", operation: "decode", queryId };
  await assert.rejects(session.execute("chunked"), decodeError);
  await assert.rejects(session.query("chunked"), decodeError);
  const next = await session.queryValues("SELECT values");
  assert.equal(next.length, 1);
  assert.equal(paths.filter((path) => path === "/chunk").length, 2);
});

test("borrowed bytes remain bounded to their inline or downloaded IPC object after close", async (context) => {
  const ipc = Buffer.from(encoded, "base64");
  const padded = new Uint8Array(ipc.length + 37);
  padded.set(ipc, 19);
  fixture(context, {
    bytes: padded.subarray(19, 19 + ipc.length),
    rowCount: 1,
  });
  const session = await openSession({ ...config, binaryMode: "view" });
  context.after(session.close);
  const rows = await session.query("chunked");
  const raw = [];

  for await (const chunk of session.streamArrowIpc("chunked")) {
    raw.push(chunk);
  }

  await session.close();
  assert.equal(rows.length, 2);
  assert.equal(raw.length, 2);

  for (const { OCTETS } of rows) {
    assert.ok(OCTETS instanceof Uint8Array);
    assert.deepEqual(OCTETS, Uint8Array.of(0, 255));
    assert.ok(OCTETS.byteOffset > 0);
    assert.equal(OCTETS.buffer.byteLength, ipc.length);
  }

  for (const { bytes } of raw) {
    assert.equal(bytes.byteLength, ipc.length);
    assert.equal(bytes.buffer.byteLength, ipc.length);
  }
});

test("a later chunk with different columns fails before its batch reaches a stream consumer", async (context) => {
  const bytes = Uint8Array.from(Buffer.from(encoded, "base64"));
  const name = Buffer.from(bytes).indexOf("AMOUNT");
  assert.ok(name !== -1);
  bytes[name] = 0x58;
  const paths = fixture(context, { bytes, rowCount: 1 });
  const session = await openSession(config);
  context.after(session.close);
  const reader = session.streamArrowBatches("chunked")[Symbol.asyncIterator]();
  const first = await reader.next();
  assert.equal(first.value?.get(0, 0), 9_007_199_254_740_993n);
  assert.equal(paths.includes("/chunk"), false);
  await assert.rejects(reader.next(), {
    name: "SessionError",
    operation: "decode",
    queryId,
  });
  assert.equal(paths.includes("/chunk"), true);
});

test("physical Arrow batches share frozen original metadata across storage chunks", async (context) => {
  const paths = fixture(context, {
    bytes: Uint8Array.from(Buffer.from(encoded, "base64")),
    rowCount: 1,
  });

  const session = await openSession({
    ...config,
    transformResultNames: (name) => name.toLowerCase(),
  });

  context.after(session.close);
  const batches = [];

  for await (const batch of session.streamArrowBatches("chunked")) {
    batches.push(batch);
  }

  const [inline, remote] = batches;

  assert.equal(batches.length, 2);
  assert.deepEqual(inline?.columns, rowtype);
  assert.deepEqual(
    inline?.names,
    rowtype.map(({ name }) => name)
  );
  assert.equal(remote?.columns, inline?.columns);
  assert.deepEqual(inline?.getColumn?.(3), [Uint8Array.of(0, 255)]);
  assert.deepEqual(remote?.getColumn?.(4), ["snow"]);
  assert.ok(inline);
  assert.deepEqual(readArrowColumn(inline, 3), [Uint8Array.of(0, 255)]);
  assert.ok(Object.isFrozen(inline?.columns));
  assert.ok(inline?.columns?.every((column) => Object.isFrozen(column)));
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/chunk",
  ]);
});

test("readArrowColumn falls back to ordered indexed reads for legacy batch providers", () => {
  const calls: number[][] = [];

  const batch = {
    get(row, column) {
      calls.push([row, column]);

      return row === 1 ? null : 9_007_199_254_740_993n;
    },
    names: ["DUPLICATE", "DUPLICATE"],
    numRows: 2,
    queryId,
  } satisfies ConnectorArrowBatch;

  assert.deepEqual(readArrowColumn(batch, 1), [9_007_199_254_740_993n, null]);
  const empty = { ...batch, numRows: 0 };
  const emptyColumn = readArrowColumn(empty, 0);

  assert.deepEqual(emptyColumn, []);
  assert.notEqual(readArrowColumn(empty, 0), emptyColumn);

  for (const column of [-1, 2, 0.5, Number.NaN]) {
    assert.throws(() => readArrowColumn(batch, column), RangeError);
    assert.throws(() => readArrowColumn(empty, column), RangeError);
  }

  assert.deepEqual(calls, [
    [0, 1],
    [1, 1],
  ]);
});

test("named reads enforce distinct labels and result counts across the JS boundary", async (context) => {
  fixture(context);
  const session = await openSession(config);
  context.after(session.close);

  const decodeError = { name: "SessionError", operation: "decode", queryId };

  await assert.rejects(session.query("duplicate labels"), decodeError);
  assert.deepEqual(await session.queryValues("duplicate labels"), []);
  const empty = await session.execute("duplicate labels");
  assert.deepEqual(empty.columns, [rowtype[0], rowtype[0]]);
  assert.deepEqual(empty.names, ["ID", "ID"]);
  assert.equal(empty.numRows, 0);
  await assert.rejects(session.execute("invalid count"), decodeError);
});

test("ambiguous credentials and unsupported token types fail before login", async (context) => {
  const paths = fixture(context);
  const configurationError = { kind: "configuration", name: "SessionError" };
  await assert.rejects(
    openSession({ ...config, privateKey: "unused" }),
    configurationError
  );
  await assert.rejects(
    // @ts-expect-error JavaScript callers can pass an unsupported token type.
    openSession({ ...config, tokenType: "PASSWORD" }),
    configurationError
  );
  await assert.rejects(
    openSession({ ...config, chunkConcurrency: 1.5 }),
    configurationError
  );
  await assert.rejects(
    openSession({ ...config, streamChunkConcurrency: 0 }),
    configurationError
  );
  await assert.rejects(
    // @ts-expect-error JavaScript callers may supply an unsupported ownership mode.
    openSession({ ...config, binaryMode: "borrow" }),
    configurationError
  );
  assert.deepEqual(paths, []);
});
