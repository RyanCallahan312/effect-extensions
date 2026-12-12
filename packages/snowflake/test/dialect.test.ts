import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted } from "effect";
import { identity } from "effect/Function";
import { SqlClient } from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import { layer, SnowflakeClient } from "../src/client.ts";
import { compiler } from "../src/compiler.ts";
import {
  applySnowflakeDialect,
  DialectNotSupportedError,
} from "../src/dialect.ts";
import { parseJson } from "../src/sql.ts";

const sql = applySnowflakeDialect(
  Statement.make(Effect.die("compile-only test"), compiler, [], identity)
);

// Use the generic constructor type to exercise the same portable surface that
// SqlClient-based libraries see.
const portable: Statement.Constructor = sql;

test("record helpers reject SQL fragments before Effect can replace them with null", () => {
  for (const data of [
    parseJson('{"x":1}'),
    sql.literal("DEFAULT"),
    sql`${123} + 1`,
  ]) {
    assert.throws(() => sql.insert({ data }), /SQL fragments/u);
    assert.throws(() => sql.update({ data }), /SQL fragments/u);
    assert.throws(() => sql.updateValues([{ data }], "v"), /SQL fragments/u);
  }

  const single = Statement.fragment([Statement.parameter(42)]);
  assert.deepEqual(
    sql`INSERT INTO T ${sql.insert({ data: single })}`.compile(),
    ['INSERT INTO T ("data") VALUES (?)', [42]]
  );
});

test("record helpers reject additional fields and preserve missing fields as null", () => {
  const extra = [{ a: 1 }, { a: 2, b: 3 }] as const;
  assert.throws(() => sql.insert(extra), /first row/u);
  assert.throws(() => sql.updateValues(extra, "v"), /first row/u);

  const rows = [{ a: 1, b: 2 }, { a: 3 }] as const;
  const insert = sql.insert(rows);
  Reflect.set(rows[0], "a", parseJson("{}"));
  assert.deepEqual(sql`INSERT INTO T ${insert}`.compile(), [
    'INSERT INTO T ("a","b") VALUES (?,?),(?,?)',
    [1, 2, 3, null],
  ]);

  const special = sql.insert([{ ["__proto__"]: "x", constructor: 1 }, {}]);
  assert.deepEqual(sql`INSERT INTO T ${special}`.compile()[1], [
    "x",
    1,
    null,
    null,
  ]);
});

const unrelated = () => {
  assert.fail("a branch for a different database was called");
};

test("the configured and transform-free service constructors choose Snowflake", async () => {
  await Effect.runPromise(
    Effect.gen(function* checkDialectConstructors() {
      const configured = yield* SnowflakeClient;
      const general = yield* SqlClient;
      const plain = configured.withoutTransforms();

      const configuredSql = configured.onDialect({
        snowflake: () => configured`SELECT ${configured("mixedCase")}`,
      });

      const plainSql = plain.onDialectOrElse({
        orElse: unrelated,
        snowflake: () => plain`SELECT ${plain("mixedCase")}`,
      });

      assert.equal(configuredSql.compile()[0], 'SELECT "MIXEDCASE"');
      assert.equal(plainSql.compile()[0], 'SELECT "mixedCase"');
      assert.equal(
        general.onDialectOrElse({ orElse: () => "fallback" }),
        "fallback"
      );
    }).pipe(
      Effect.provide(
        layer({
          account: "org-account",
          token: Redacted.make("test-token"),
          transformQueryNames: (name) => name.toUpperCase(),
        })
      )
    )
  );
});

test("infers and picks the Snowflake branch ahead of the fallback", () => {
  const select: number = sql.onDialect({
    pg: unrelated,
    snowflake: () => 42,
  });

  const exact: string = sql.onDialectOrElse({
    orElse: () => 17,
    snowflake: () => "snowflake",
  });

  const undefinedResult = sql.onDialectOrElse({
    orElse: unrelated,
    snowflake: () => {},
  });

  assert.equal(select, 42);
  assert.equal(exact, "snowflake");
  assert.equal(undefinedResult, undefined);
  assert.equal(
    portable.onDialectOrElse({ orElse: () => "fallback", pg: unrelated }),
    "fallback"
  );
});

test("reports the missing branch to portable onDialect callers", () => {
  assert.throws(
    () =>
      portable.onDialect({
        clickhouse: unrelated,
        mssql: unrelated,
        mysql: unrelated,
        pg: unrelated,
        sqlite: unrelated,
      }),
    DialectNotSupportedError
  );
});

test("narrowed helpers still compose, and the compiler rejects generic RETURNING", () => {
  const insert = sql.insert([{ value: 1 }, { value: 2 }]);
  const update = sql.update({ id: 1, value: 2 }, ["id"]);
  const multi = sql.updateValues([{ value: 3 }], "src");

  assert.deepEqual(sql`INSERT INTO records ${insert}`.compile(), [
    'INSERT INTO records ("value") VALUES (?),(?)',
    [1, 2],
  ]);
  assert.deepEqual(sql`UPDATE records SET ${update}`.compile(), [
    'UPDATE records SET "value" = ?',
    [2],
  ]);
  assert.deepEqual(sql`SELECT * FROM ${multi}`.compile(), [
    'SELECT * FROM (VALUES (?)) AS "src"("value")',
    [3],
  ]);

  const noReturning: readonly [never, never, never] = [
    insert.returning,
    update.returning,
    multi.returning,
  ];

  assert.equal(noReturning.length, 3);
  assert.throws(
    () =>
      portable`INSERT INTO records ${portable.insert({ value: 1 }).returning("*")}`.compile(),
    /Snowflake SQL does not support RETURNING/u
  );
});
