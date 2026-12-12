import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { createClient, SnowflakeError } from "../src/js.ts";
import type { SnowflakeColumn } from "../src/values.ts";

const config = { account: "org-account", token: "test-token" };
const handle = "result-names";
const base = "/api/v2/statements";
const resultPath = `${base}/${handle}`;
const nextPartition = `GET ${resultPath}?partition=1`;
const statement = "SELECT ID, AMOUNT";
const detachedStatement = "SELECT DETACHED";

const columns = [
  { name: "ID", precision: 38, scale: 0, type: "FIXED" },
  { name: "AMOUNT", precision: 20, scale: 4, type: "FIXED" },
];

const rawRows = [
  ["9007199254740993", "12345.6780"],
  ["-2", null],
];

const values = [
  [9_007_199_254_740_993n, "12345.6780"],
  [-2n, null],
];

const plainRows = [
  { AMOUNT: "12345.6780", ID: 9_007_199_254_740_993n },
  { AMOUNT: null, ID: -2n },
];

const mappedRows = [
  { amount: "12345.6780", id: 9_007_199_254_740_993n },
  { amount: null, id: -2n },
];

const collect = async <A>(source: AsyncIterable<A>) => {
  const collected: A[] = [];

  for await (const item of source) {
    collected.push(item);
  }

  return collected;
};

const fixture = (
  context: TestContext,
  rowType: readonly SnowflakeColumn[] = columns
) => {
  const calls: string[] = [];

  const initial = () =>
    Response.json({
      data: rawRows.slice(0, 1),
      resultSetMetaData: {
        partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
        rowType,
      },
      statementHandle: handle,
    });

  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    const url = new URL(input);

    if (init.method === "POST") {
      assert.equal(url.pathname, base);
      calls.push(`POST ${url.pathname}`);

      const { statement: submitted } = JSON.parse(String(init.body));

      return Promise.resolve(
        submitted === detachedStatement
          ? Response.json({ statementHandle: handle }, { status: 202 })
          : initial()
      );
    }

    assert.equal(init.method, "GET");
    assert.equal(url.pathname, resultPath);

    const partition = url.searchParams.get("partition");

    if (partition === null) {
      calls.push(`GET ${url.pathname}`);

      return Promise.resolve(initial());
    }

    assert.equal(partition, "1");
    calls.push(nextPartition);

    return Promise.resolve(Response.json({ data: rawRows.slice(1) }));
  });

  return calls;
};

test("cold JS row and batch streams map each name once per execution across partitions", async (context) => {
  const calls = fixture(context);
  const names: string[] = [];

  const client = createClient({
    ...config,
    transformResultNames: (name) => {
      names.push(name);

      return name.toLowerCase();
    },
  });

  context.after(client.close);

  const rows = client.stream(statement);
  const batches = client.streamBatches(statement);

  assert.deepEqual(calls, []);
  assert.deepEqual(names, []);
  assert.deepEqual(await collect(rows), mappedRows);
  assert.deepEqual(names, ["ID", "AMOUNT"]);
  assert.deepEqual(
    await collect(batches),
    mappedRows.map((row) => [row])
  );
  assert.deepEqual(names, ["ID", "AMOUNT", "ID", "AMOUNT"]);
  assert.deepEqual(calls, [
    `POST ${base}`,
    nextPartition,
    `POST ${base}`,
    nextPartition,
  ]);
});

test("detached JS readers map per schema and fetch the original statement only", async (context) => {
  const calls = fixture(context);
  const names: string[] = [];

  const client = createClient({
    ...config,
    transformResultNames: (name) => {
      names.push(name);

      return name.toLowerCase();
    },
  });

  context.after(client.close);

  assert.equal(await client.submitStatement(detachedStatement), handle);
  assert.deepEqual(calls, [`POST ${base}`]);
  assert.deepEqual(names, []);
  assert.deepEqual(await client.getResult(handle), mappedRows);
  assert.deepEqual(await collect(client.streamResult(handle)), mappedRows);
  assert.deepEqual(
    await collect(client.streamResultBatches(handle)),
    mappedRows.map((row) => [row])
  );
  assert.deepEqual(names, ["ID", "AMOUNT", "ID", "AMOUNT", "ID", "AMOUNT"]);
  assert.deepEqual(calls, [
    `POST ${base}`,
    `GET ${resultPath}`,
    nextPartition,
    `GET ${resultPath}`,
    nextPartition,
    `GET ${resultPath}`,
    nextPartition,
  ]);
});

test("raw batches and positional queries preserve duplicate schema labels and exact values", async (context) => {
  const duplicates = columns.map((column) => ({
    ...column,
    name: "DUPLICATE",
  }));

  fixture(context, duplicates);

  const client = createClient({
    ...config,
    transformResultNames: () =>
      assert.fail("raw and positional reads cannot map column labels"),
  });

  context.after(client.close);

  const expected = rawRows.map((row, partitionIndex) => ({
    columns: duplicates,
    partitionCount: 2,
    partitionIndex,
    rows: [row],
    statementHandle: handle,
  }));

  assert.deepEqual(await client.queryValues(statement), values);
  assert.deepEqual(await client.getResultValues(handle), values);
  assert.deepEqual(await collect(client.streamValues(statement)), values);
  assert.deepEqual(await collect(client.streamResultValues(handle)), values);
  assert.deepEqual(
    await collect(client.streamValueBatches(statement)),
    values.map((row) => [row])
  );
  assert.deepEqual(
    await collect(client.streamResultValueBatches(handle)),
    values.map((row) => [row])
  );
  assert.deepEqual(await collect(client.streamRawBatches(statement)), expected);
  assert.deepEqual(
    await collect(client.streamRawResultBatches(handle)),
    expected
  );
});

test("a per-call bypass preserves names and leaves the configured mapper active", async (context) => {
  fixture(context);

  const names: string[] = [];

  const client = createClient({
    ...config,
    transformResultNames: (name) => {
      names.push(name);

      return name.toLowerCase();
    },
  });

  context.after(client.close);

  const plain = { withoutTransforms: true };

  assert.deepEqual(await client.query(statement, [], plain), plainRows);
  assert.deepEqual(
    await collect(client.stream(statement, [], plain)),
    plainRows
  );
  assert.deepEqual(names, []);
  assert.deepEqual(await client.query(statement), mappedRows);
  assert.deepEqual(names, ["ID", "AMOUNT"]);
});

test("bulk insert bypasses identifier transforms only for the requested call", async (context) => {
  const statements: string[] = [];
  const names: string[] = [];

  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    assert.equal(new URL(input).pathname, base);
    assert.equal(init.method, "POST");

    const body = JSON.parse(String(init.body));
    statements.push(body.statement);
    assert.deepEqual(body.bindings, { "1": { type: "FIXED", value: "42" } });

    return Promise.resolve(
      Response.json({
        data: [["1"]],
        resultSetMetaData: {
          partitionInfo: [{ rowCount: 1 }],
          rowType: [
            { name: "number of rows inserted", scale: 0, type: "FIXED" },
          ],
        },
        statementHandle: handle,
      })
    );
  });

  const client = createClient({
    ...config,
    transformQueryNames: (name) => {
      names.push(name);

      return name.toUpperCase();
    },
  });

  context.after(client.close);

  const insert = {
    columns: ["value"],
    rows: [[42n]],
    table: ["schema", "dailyRows"],
  };

  const result = [{ "number of rows inserted": 1n }];

  assert.deepEqual(
    await client.insertRows(insert, { withoutTransforms: true }),
    result
  );

  assert.deepEqual(names, []);
  assert.deepEqual(await client.insertRows(insert), result);
  assert.deepEqual(names.toSorted(), ["dailyRows", "schema", "value"]);
  assert.deepEqual(statements, [
    'INSERT INTO "schema"."dailyRows" ("value") VALUES (?)',
    'INSERT INTO "SCHEMA"."DAILYROWS" ("VALUE") VALUES (?)',
  ]);
});

test("name collisions and invalid mapper output surface safe JS decode errors", async (context) => {
  const calls = fixture(context);

  const colliding = createClient({
    ...config,
    transformResultNames: () => "private-label",
  });

  const invalid = createClient({
    ...config,
    // @ts-expect-error An untyped JS callback can return a non-string.
    transformResultNames: () => 12,
  });

  context.after(colliding.close);
  context.after(invalid.close);

  await assert.rejects(
    colliding.query(statement),
    (error) =>
      error instanceof SnowflakeError &&
      error.operation === "decode" &&
      error.columnIndex === 1 &&
      !error.message.includes("private-label")
  );
  await assert.rejects(
    collect(invalid.stream(statement)),
    (error) =>
      error instanceof SnowflakeError &&
      error.operation === "decode" &&
      error.columnIndex === 0 &&
      error.rowIndex === undefined
  );
  assert.deepEqual(calls, [`POST ${base}`, `POST ${base}`]);
});
