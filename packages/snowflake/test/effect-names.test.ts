import assert from "node:assert/strict";
import { test } from "node:test";

import { Config, Effect, Redacted, Stream } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

import { layerConfig, SnowflakeClient } from "../src/client.ts";

test("Effect SQL and the Snowflake service share mapped and original-name views", async (t) => {
  const names: string[] = [];
  const statements: string[] = [];

  const outputNames = (name: string) => {
    names.push(name);

    return name.toLowerCase();
  };

  const config = layerConfig({
    account: Config.succeed("org-account"),
    asyncExecution: Config.succeed(false),
    token: Config.succeed(Redacted.make("test-token")),
    transformQueryNames: Config.succeed((name: string) => name.toUpperCase()),
    transformResultNames: Config.succeed(outputNames),
  });

  t.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    if (init.method === "POST") {
      statements.push(JSON.parse(String(init.body)).statement);
    }

    if (new URL(input).searchParams.has("partition")) {
      return Promise.resolve(Response.json({ data: [["2"]] }));
    }

    return Promise.resolve(
      Response.json({
        data: [["1"]],
        resultSetMetaData: {
          partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
          rowType: [{ name: "ORDER_ID", scale: 0, type: "FIXED" }],
        },
        statementHandle: "orders-result",
      })
    );
  });

  await Effect.runPromise(
    Effect.gen(function* verifyNames() {
      const sql = yield* SqlClient.SqlClient;
      const sf = yield* SnowflakeClient;
      const plain = sf.withoutTransforms();
      assert.equal(sql, sf);
      assert.equal(plain.safe, plain);
      assert.equal(plain.withoutTransforms(), plain);
      const statement = sql`SELECT ${sql("order_id")} FROM ${sql("orders")}`;
      const original = plain`SELECT ${plain("order_id")} FROM ${plain("orders")}`;
      const mapped = [{ order_id: 1n }, { order_id: 2n }];
      const unmapped = [{ ORDER_ID: 1n }, { ORDER_ID: 2n }];
      assert.deepEqual(yield* statement, mapped);
      assert.deepEqual(yield* statement.unprepared, mapped);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), mapped);
      assert.deepEqual(
        yield* sf.safe.query("SELECT ORDER_ID FROM ORDERS"),
        mapped
      );
      assert.deepEqual(
        names,
        Array.from({ length: 4 }, () => "ORDER_ID")
      );
      assert.deepEqual(yield* statement.withoutTransform, unmapped);
      assert.deepEqual(yield* original, unmapped);
      assert.deepEqual(
        yield* plain.safe.unsafe("SELECT ORDER_ID FROM ORDERS"),
        unmapped
      );
      assert.deepEqual(
        yield* plain.query("SELECT ORDER_ID FROM ORDERS"),
        unmapped
      );
      assert.deepEqual(yield* plain.getResult("orders-result"), unmapped);
      assert.deepEqual(
        yield* Stream.runCollect(plain.streamResult("orders-result")),
        unmapped
      );
      assert.deepEqual(yield* statement.values, [[1n], [2n]]);
      assert.deepEqual(yield* statement.raw, [["1"], ["2"]]);
      assert.equal(names.length, 4);
    }).pipe(Effect.provide(config))
  );

  const mappedSql = 'SELECT "ORDER_ID" FROM "ORDERS"';
  const originalSql = 'SELECT "order_id" FROM "orders"';
  assert.deepEqual(statements, [
    mappedSql,
    mappedSql,
    mappedSql,
    "SELECT ORDER_ID FROM ORDERS",
    originalSql,
    originalSql,
    "SELECT ORDER_ID FROM ORDERS",
    "SELECT ORDER_ID FROM ORDERS",
    mappedSql,
    originalSql,
  ]);
});
