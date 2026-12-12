import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect } from "effect";
import * as Statement from "effect/sql/Statement";

import { makeCompiler } from "../src/compiler.ts";
import { prepareInsert } from "../src/insert.ts";
import { createClient } from "../src/js.ts";
import { identifierPath, parseJson, quoteIdentifierPath } from "../src/sql.ts";

test("quotes each Snowflake identifier part without splitting literal dots", () => {
  const parts = ['Db"A', "My.Schema", "Orders"] as const;
  assert.equal(quoteIdentifierPath(...parts), '"Db""A"."My.Schema"."Orders"');
  assert.equal(quoteIdentifierPath("Db.Schema"), '"Db.Schema"');
  assert.equal(
    quoteIdentifierPath('X"; DROP TABLE T; --'),
    '"X""; DROP TABLE T; --"'
  );
});

test("insert paths preserve dots inside parts and Effect identifiers qualify them", async () => {
  const table = ['DB"A', "Schema.Table"] as const;
  const columns = ["Column.Name"];

  const { statement } = await Effect.runPromise(
    prepareInsert({ columns, rows: [[1]], table })
  );

  assert.equal(
    statement,
    `INSERT INTO ${quoteIdentifierPath(...table)} ("Column.Name") VALUES (?)`
  );

  const sql = Statement.make(
    Effect.die("compile-only test"),
    makeCompiler(),
    [],
    (rows) => rows
  );

  assert.equal(
    sql`SELECT ${sql("Column.Name")}`.compile()[0],
    'SELECT "Column"."Name"'
  );
});

test("rejects invalid SQL construction inputs before compiling", () => {
  assert.throws(() => quoteIdentifierPath("schema", ""), TypeError);
  assert.throws(() => quoteIdentifierPath("a\0b"), TypeError);
  // @ts-expect-error JavaScript callers can omit all identifier parts.
  assert.throws(() => quoteIdentifierPath(), TypeError);
  // @ts-expect-error JavaScript callers can pass non-string input.
  assert.throws(() => parseJson({ id: 1 }), TypeError);
});

test("preserves exact identifiers and compiles serialized JSON as an ordinary bind", () => {
  const sql = Statement.make(
    Effect.die("compile-only test"),
    makeCompiler((name) => name.toUpperCase()),
    [],
    (rows) => rows
  );

  const variant = '{"n":9007199254740993,"text":"quoted SQL: ? --"}';
  const statement = sql`SELECT ${parseJson(variant)} AS ${identifierPath("Item.Payload")} FROM ${identifierPath("Data", "Source.Orders")} WHERE ${sql("id")} = ${42n}`;

  assert.deepEqual(statement.compile(), [
    'SELECT PARSE_JSON(?) AS "Item.Payload" FROM "Data"."Source.Orders" WHERE "ID" = ?',
    [variant, 42n],
  ]);
  assert.deepEqual(statement.compile(true), [
    'SELECT PARSE_JSON(?) AS "Item.Payload" FROM "Data"."Source.Orders" WHERE "id" = ?',
    [variant, 42n],
  ]);
});

test("reuses Promise SQL text with fresh bindings and result metadata", async (context) => {
  const table = quoteIdentifierPath("Data", "Source.Orders");
  const statement = `SELECT PARSE_JSON(?) AS "Payload" FROM ${table}`;
  const sent: string[] = [];
  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    assert.equal(new URL(input).pathname, "/api/v2/statements");
    assert.equal(init.method, "POST");
    const body = JSON.parse(String(init.body));
    assert.equal(body.statement, statement);
    assert.equal(body.bindings["1"].type, "TEXT");
    const serialized: string = body.bindings["1"].value;
    sent.push(serialized);

    return Promise.resolve(
      Response.json({
        data: [[serialized]],
        resultSetMetaData: {
          partitionInfo: [{ rowCount: 1 }],
          rowType: [{ name: "Payload", type: "VARIANT" }],
        },
        statementHandle: `replay-${sent.length}`,
      })
    );
  });

  const client = createClient({ account: "fixture", token: "fixture" });
  context.after(client.close);
  const inputs = ['{"id":9007199254740993}', '{"id":9007199254740994}'];

  await Promise.all(
    inputs.map(async (serialized) => {
      const batches = [];

      for await (const batch of client.streamRawBatches(statement, [
        serialized,
      ])) {
        batches.push(batch);
      }

      assert.equal(batches.length, 1);
      assert.deepEqual(batches[0]?.columns, [
        { name: "Payload", type: "VARIANT" },
      ]);
      assert.deepEqual(batches[0]?.rows, [[serialized]]);
    })
  );
  assert.deepEqual(sent.toSorted(), inputs);
});
