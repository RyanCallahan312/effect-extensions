import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";

import { layer, SnowflakeClient } from "../src/client.ts";
import { createClient, SnowflakeError } from "../src/js.ts";

const config = { account: "org-account", token: "local-test" };

const columns = [
  { name: "VALUE", nullable: false, precision: 38, scale: 4, type: "FIXED" },
  { length: 16, name: "VALUE", nullable: true, type: "TEXT" },
  { length: 2, name: "BYTES", nullable: true, type: "BINARY" },
];

test("an empty SQL API result rejects invalid VECTOR metadata before yielding a raw batch", async (t) => {
  const column = {
    fields: [{ type: "real" }],
    name: "V",
    type: "vector",
    vectorDimension: -1,
  };

  t.mock.method(globalThis, "fetch", () =>
    Promise.resolve(
      Response.json({
        data: [],
        resultSetMetaData: { rowType: [column] },
        statementHandle: "vector-result",
      })
    )
  );
  const client = createClient(config);
  t.after(() => client.close());

  const first = () => {
    const stream = client.streamRawBatches("SELECT V FROM VECTORS");

    return stream[Symbol.asyncIterator]().next();
  };

  await assert.rejects(first(), SnowflakeError);
  column.vectorDimension = 3;
  column.fields = [{ type: "text" }];
  await assert.rejects(first(), SnowflakeError);
});

test("raw batches preserve metadata, duplicate names and positional cells across partitions", async (t) => {
  const requests: string[] = [];
  t.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    const target = new URL(url);
    requests.push(`${init.method} ${target.pathname}`);

    if (init.method === "POST") {
      const body = JSON.parse(String(init.body));
      assert.deepEqual(body.bindings, {
        "1": { type: "TEXT", value: "region" },
      });

      return Promise.resolve(
        Response.json({
          data: [["1234567890123456789.1200", null, "aB"]],
          resultSetMetaData: {
            partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
            rowType: columns,
          },
          statementHandle: "raw-export",
        })
      );
    }

    assert.equal(target.searchParams.get("partition"), "1");

    return Promise.resolve(Response.json({ data: [["0.0000", "null", null]] }));
  });

  const batches = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) =>
        Stream.runCollect(
          client.streamRawBatches(
            "SELECT AMOUNT AS VALUE, NOTE AS VALUE, BYTES FROM ORDERS WHERE REGION = ?",
            ["region"]
          )
        )
      ),
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );

  assert.deepEqual(batches, [
    {
      columns,
      partitionCount: 2,
      partitionIndex: 0,
      rows: [["1234567890123456789.1200", null, "aB"]],
      statementHandle: "raw-export",
    },
    {
      columns,
      partitionCount: 2,
      partitionIndex: 1,
      rows: [["0.0000", "null", null]],
      statementHandle: "raw-export",
    },
  ]);
  assert.deepEqual(requests, [
    "POST /api/v2/statements",
    "GET /api/v2/statements/raw-export",
  ]);
});

test("SQL API raw batches preserve provided byte lengths without reinterpreting text", async (t) => {
  const uuid = "01234567-89AB-CDEF-0123-456789abcdef";

  const rowType = [
    { byteLength: 16, length: 0, name: "UUID", type: "TEXT" },
    { byteLength: 0, length: 0, name: "UNTYPED_NULL", type: "TEXT" },
    { byteLength: null, length: 12, name: "NULL_LENGTH", type: "TEXT" },
    { length: 12, name: "ABSENT_LENGTH", type: "TEXT" },
  ];

  const rows = [[uuid, null, "ordinary", "ordinary"]];

  t.mock.method(globalThis, "fetch", () =>
    Promise.resolve(
      Response.json({
        data: rows,
        resultSetMetaData: { rowType },
        statementHandle: "text-metadata",
      })
    )
  );

  const client = createClient(config);
  t.after(() => client.close());

  const batches = client.streamRawBatches("SELECT txt");
  const reader = batches[Symbol.asyncIterator]();
  const first = await reader.next();

  assert.equal(first.done, false);
  assert.deepEqual(first.value?.columns, [
    rowType[0],
    rowType[1],
    { length: 12, name: "NULL_LENGTH", type: "TEXT" },
    rowType[3],
  ]);
  assert.deepEqual(first.value?.rows, rows);

  const end = await reader.next();
  assert.equal(end.done, true);
});

test("SQL API exposes extended type names and decodes the reported storage types", async (t) => {
  const point = '{"type":"Point","coordinates":[1.25,-2.5]}';

  const rowType = [
    { extTypeName: "GEOGRAPHY", name: "G", type: "object" },
    { extTypeName: "GEOMETRY", name: "WKB", type: "binary" },
    { extTypeName: "", name: "LABEL", type: "text" },
    { extTypeName: null, name: "MISSING", type: "text" },
  ];

  const hex = "0101000000000000000000F43F00000000000004C0";
  const rows = [[point, hex, "point", null]];
  t.mock.method(globalThis, "fetch", () =>
    Promise.resolve(
      Response.json({
        data: rows,
        resultSetMetaData: { rowType },
        statementHandle: "spatial",
      })
    )
  );
  const client = createClient(config);
  t.after(() => client.close());
  const sql = "SELECT G, WKB, LABEL, MISSING FROM PLACES";
  const reader = client.streamRawBatches(sql)[Symbol.asyncIterator]();
  const { value: batch } = await reader.next();
  const end = await reader.next();
  assert.equal(end.done, true);
  assert.deepEqual(batch?.columns, rowType);
  assert.deepEqual(batch?.rows, rows);
  assert.deepEqual(await client.queryValues(sql), [
    [point, Uint8Array.from(Buffer.from(hex, "hex")), "point", null],
  ]);
});

test("an empty detached result emits its schema on demand", async (t) => {
  const requests: string[] = [];
  t.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    requests.push(`${init.method} ${new URL(url).pathname}`);

    return Promise.resolve(
      Response.json({
        data: [],
        resultSetMetaData: {
          numRows: 0,
          partitionInfo: [{ rowCount: 0 }],
          rowType: columns,
        },
        statementHandle: "empty-export",
      })
    );
  });

  const client = createClient(config);
  t.after(() => client.close());
  const stream = client.streamRawResultBatches("empty-export");
  assert.deepEqual(requests, []);
  const iterator = stream[Symbol.asyncIterator]();
  assert.deepEqual(await iterator.next(), {
    done: false,
    value: {
      columns,
      partitionCount: 1,
      partitionIndex: 0,
      rows: [],
      statementHandle: "empty-export",
    },
  });
  const end = await iterator.next();
  assert.equal(end.done, true);
  assert.deepEqual(requests, ["GET /api/v2/statements/empty-export"]);
});

test("a raw export rejects malformed wire cells before delivering the partition", async (t) => {
  t.mock.method(globalThis, "fetch", () =>
    Promise.resolve(
      Response.json({
        data: [[123, null, "00"]],
        resultSetMetaData: { rowType: columns },
        statementHandle: "invalid-export",
      })
    )
  );
  const client = createClient(config);
  t.after(() => client.close());

  const stream = client.streamRawBatches(
    "SELECT AMOUNT, NOTE, BYTES FROM ORDERS"
  );

  const iterator = stream[Symbol.asyncIterator]();
  await assert.rejects(
    iterator.next(),
    (error) =>
      error instanceof SnowflakeError &&
      error.operation === "submit" &&
      error.queryId === "invalid-export"
  );
});
