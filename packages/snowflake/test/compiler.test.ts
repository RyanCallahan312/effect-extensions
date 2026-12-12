import assert from "node:assert/strict";
import { test } from "node:test";

import { Cause, Effect, Exit, Stream } from "effect";
import * as Statement from "effect/sql/Statement";

import { compiler, makeCompiler } from "../src/compiler.ts";

const constructor = (configuredCompiler: Statement.Compiler) =>
  Statement.make(
    Effect.die("compile-only test"),
    configuredCompiler,
    [],
    (rows) => rows
  );

test("transforms identifiers before quoting and leaves SQL text and parameters alone", () => {
  const sql = constructor(makeCompiler((name) => name.toUpperCase()));
  const statement = sql`SELECT ${sql('source.event"name')} FROM ${sql("schema.source")} WHERE active = ${"keepMe"}`;

  const transformed = [
    'SELECT "SOURCE"."EVENT""NAME" FROM "SCHEMA"."SOURCE" WHERE active = ?',
    ["keepMe"],
  ];

  const original = [
    'SELECT "source"."event""name" FROM "schema"."source" WHERE active = ?',
    ["keepMe"],
  ];

  assert.deepEqual(statement.compile(), transformed);
  assert.deepEqual(statement.compile(true), original);
  assert.deepEqual(statement.compile(), transformed);
  assert.deepEqual(sql.unsafe("SELECT raw_name WHERE id = ?", [1]).compile(), [
    "SELECT raw_name WHERE id = ?",
    [1],
  ]);
});

test("transforms record columns while preserving the multi-row alias and bind order", () => {
  const sql = constructor(makeCompiler((name) => name.toUpperCase()));

  const rows = [
    { display: "first", id: 1 },
    { display: "second", id: 2 },
  ] as const;

  assert.deepEqual(sql`INSERT INTO target ${sql.insert(rows)}`.compile(), [
    'INSERT INTO target ("DISPLAY","ID") VALUES (?,?),(?,?)',
    ["first", 1, "second", 2],
  ]);
  assert.deepEqual(
    sql`UPDATE target SET ${sql.update(rows[0], ["id"])} WHERE id = ${1}`.compile(),
    ['UPDATE target SET "DISPLAY" = ? WHERE id = ?', ["first", 1]]
  );
  const updateValues = sql`SELECT ${"before"} FROM ${sql.updateValues(rows, 'src"name')} WHERE id = ${"after"}`;
  assert.deepEqual(updateValues.compile(), [
    'SELECT ? FROM (VALUES (?,?),(?,?)) AS "src""name"("DISPLAY","ID") WHERE id = ?',
    ["before", "first", 1, "second", 2, "after"],
  ]);
  assert.deepEqual(updateValues.compile(true), [
    'SELECT ? FROM (VALUES (?,?),(?,?)) AS "src""name"("display","id") WHERE id = ?',
    ["before", "first", 1, "second", 2, "after"],
  ]);
});

test("the default compiler preserves identifier case", () => {
  const sql = constructor(compiler);

  assert.deepEqual(sql`SELECT ${sql("schema.mixedCase")}`.compile(), [
    'SELECT "schema"."mixedCase"',
    [],
  ]);
});

test("a faulty query name mapper raises a compile error without disclosing its input", () => {
  const sql = constructor(
    makeCompiler((name) => {
      throw new Error(name);
    })
  );

  const statement = sql`SELECT ${sql("internal_identifier")}`;
  assert.throws(() => statement.compile(), {
    message: "Snowflake query name transform failed",
    name: "TypeError",
  });
  assert.deepEqual(statement.compile(true), [
    'SELECT "internal_identifier"',
    [],
  ]);
});

test("an untyped query name mapper must return a string", () => {
  // @ts-expect-error JavaScript consumers can return a non-string.
  const sql = constructor(makeCompiler(() => 42));
  const statement = sql`SELECT ${sql("field")}`;
  assert.throws(() => statement.compile(), {
    message: "Snowflake query name transform must return a string",
    name: "TypeError",
  });
});

test("observes rejected query-name promises without exposing their rejection", () => {
  const sql = constructor(
    // @ts-expect-error JavaScript callers can pass an async mapper.
    makeCompiler(() => Promise.reject(new Error("private")))
  );

  assert.throws(
    () => sql`SELECT ${sql("x")}`.compile(),
    /query name transform failed/u
  );
});

test("a throwing identifier transform stays a defect during execution and lazy stream reads", async () => {
  let calls = 0;

  const sql = constructor(
    makeCompiler(() => {
      calls += 1;
      throw new Error("private transform failure");
    })
  );

  const statement = sql`SELECT ${sql("private_identifier")}`;
  const { stream } = statement;
  assert.equal(calls, 0);

  for (const outcome of [
    await Effect.runPromiseExit(Effect.asVoid(statement)),
    await Effect.runPromiseExit(Stream.runDrain(stream)),
  ]) {
    assert.ok(Exit.isFailure(outcome));
    assert.ok(Cause.hasDies(outcome.cause));
    assert.match(
      Cause.pretty(outcome.cause),
      /Snowflake query name transform failed/u
    );
    assert.doesNotMatch(Cause.pretty(outcome.cause), /private/u);
  }

  assert.equal(calls, 2);
});
