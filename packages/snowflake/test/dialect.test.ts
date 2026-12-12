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

const sql = applySnowflakeDialect(
  Statement.make(Effect.die("compile-only test"), compiler, [], identity)
);

// Use the generic constructor type to exercise the same portable surface that
// SqlClient-based libraries see.
const portable: Statement.Constructor = sql;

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
