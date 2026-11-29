import { it } from "@effect/vitest";
import { Int64, TimestampNanosecond, Utf8 } from "apache-arrow";
import { Cause, Effect, Exit, Layer, String as Str } from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type * as Statement from "effect/sql/Statement";
import { describe, expect, expectTypeOf } from "vitest";

import * as SnowflakeClient from "../src/snowflake-client.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import * as SnowflakeTypes from "../src/snowflake-types.ts";
import { fakeDriver, options } from "./pool-fixture.ts";

// The pool is lazy, so compiling statements never opens a connection.
const client = (config: Partial<SnowflakeClientConfig> = {}) =>
  SnowflakeClient.make({ ...options, ...config }).pipe(
    Effect.provide(Layer.merge(fakeDriver().layer, Reactivity.layer))
  );

// A dialect branch for type-level tests that are never run.
const f = () => 0;

const rows = [
  { age: 30, name: "Tim" },
  { age: 31, name: "Ann" },
] as const;

describe("SnowflakeClient compiler", () => {
  it.effect("uses ? placeholders and quotes identifiers", () =>
    Effect.gen(function* placeholders() {
      const sql = yield* client();

      expect(
        sql`SELECT * FROM ${sql("people")} WHERE id = ${1} AND name = ${"x"}`.compile()
      ).toEqual(['SELECT * FROM "people" WHERE id = ? AND name = ?', [1, "x"]]);
    }).pipe(Effect.scoped)
  );

  it.effect(
    "casts text-backed numeric binds without interpolating values",
    () =>
      Effect.gen(function* numericBinds() {
        const sql = yield* client();
        const large = 9_007_199_254_740_994;
        const fraction = Number("0.123456789012345");

        expect(sql`SELECT ${large}, ${fraction}`.compile()).toEqual([
          "SELECT ?, CAST(? AS DOUBLE)",
          [large, fraction],
        ]);
        expect(
          sql`INSERT INTO t ${sql.insert({ N: fraction })}`.compile()
        ).toEqual([
          'INSERT INTO t ("N") VALUES (CAST(? AS DOUBLE))',
          [fraction],
        ]);
        expect(
          sql`UPDATE t SET ${sql.update({ N: fraction })}`.compile()
        ).toEqual(['UPDATE t SET "N" = CAST(? AS DOUBLE)', [fraction]]);
      }).pipe(Effect.scoped)
  );

  it.effect("splits dotted identifiers and doubles embedded quotes", () =>
    Effect.gen(function* identifiers() {
      const sql = yield* client();

      expect(sql`SELECT * FROM ${sql("db.public.people")}`.compile()[0]).toBe(
        'SELECT * FROM "db"."public"."people"'
      );
      expect(sql`SELECT ${sql('we"ird')}`.compile()[0]).toBe(
        'SELECT "we""ird"'
      );
    }).pipe(Effect.scoped)
  );

  it.effect("compiles sql.in, including the empty list", () =>
    Effect.gen(function* inHelper() {
      const sql = yield* client();

      expect(
        sql`SELECT * FROM t WHERE id IN ${sql.in([1, 2, 3])}`.compile()
      ).toEqual(["SELECT * FROM t WHERE id IN (?,?,?)", [1, 2, 3]]);
      expect(sql`SELECT * FROM t WHERE ${sql.in("id", [1])}`.compile()).toEqual(
        ['SELECT * FROM t WHERE "id" IN (?)', [1]]
      );
      expect(sql`SELECT * FROM t WHERE id IN ${sql.in([])}`.compile()).toEqual([
        "SELECT * FROM t WHERE id IN (SELECT NULL WHERE 1=0)",
        [],
      ]);
      expect(sql`SELECT * FROM t WHERE ${sql.in("id", [])}`.compile()).toEqual([
        "SELECT * FROM t WHERE 1=0",
        [],
      ]);
    }).pipe(Effect.scoped)
  );

  it.effect("compiles a multi-row insert as one VALUES list", () =>
    Effect.gen(function* insert() {
      const sql = yield* client();

      expect(
        sql`INSERT INTO ${sql("people")} ${sql.insert(rows)}`.compile()
      ).toEqual([
        'INSERT INTO "people" ("age","name") VALUES (?,?),(?,?)',
        [30, "Tim", 31, "Ann"],
      ]);
      expect(
        sql`INSERT INTO people ${sql.insert({ name: "Tim" })}`.compile()
      ).toEqual(['INSERT INTO people ("name") VALUES (?)', ["Tim"]]);
    }).pipe(Effect.scoped)
  );

  it.effect("compiles sql.update with and without omitted columns", () =>
    Effect.gen(function* update() {
      const sql = yield* client();

      expect(
        sql`UPDATE people SET ${sql.update({ age: 30, id: 1, name: "Tim" }, ["id"])} WHERE id = ${1}`.compile()
      ).toEqual([
        'UPDATE people SET "age" = ?, "name" = ? WHERE id = ?',
        [30, "Tim", 1],
      ]);
    }).pipe(Effect.scoped)
  );

  it.effect(
    "compiles sql.updateValues as FROM (VALUES …) AS alias(columns)",
    () =>
      Effect.gen(function* updateValues() {
        const sql = yield* client();

        expect(
          sql`UPDATE people SET name = data.name FROM ${sql.updateValues(rows, "data")} WHERE people.age = data.age`.compile()
        ).toEqual([
          'UPDATE people SET name = data.name FROM (VALUES (?,?),(?,?)) AS "data"("age","name") WHERE people.age = data.age',
          [30, "Tim", 31, "Ann"],
        ]);
      }).pipe(Effect.scoped)
  );

  it.effect(
    "rejects RETURNING reached through SqlClient while compiling, before any I/O",
    () =>
      Effect.gen(function* returning() {
        const snowflake = yield* client();
        // `SnowflakeClient` hides `.returning`; the generic type still has it.
        const sql: SqlClient.SqlClient = snowflake;

        expect(() =>
          sql`INSERT INTO people ${sql.insert(rows).returning("*")}`.compile()
        ).toThrow(SnowflakeClient.ReturningNotSupportedError);
        expect(() =>
          sql`INSERT INTO people ${sql.insert(rows).returning("*")}`.compile()
        ).toThrow(/no RETURNING clause.*sql\.insert/u);
        expect(() =>
          sql`UPDATE people SET ${sql.update({ name: "Tim" }).returning("*")}`.compile()
        ).toThrow(/sql\.update\(\)/u);
        expect(() =>
          sql`UPDATE people SET name = d.name FROM ${sql.updateValues(rows, "d").returning("*")}`.compile()
        ).toThrow(/sql\.updateValues/u);
        expect(() =>
          sql`INSERT INTO people ${sql.insert(rows).returning(sql`${sql("id")}`)}`.compile()
        ).toThrow(/sql\.insert/u);

        // Running the statement surfaces the same programming error as a defect.
        const exit = yield* Effect.exit(
          sql`INSERT INTO people ${sql.insert(rows).returning("*")}`
        );

        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      }).pipe(Effect.scoped)
  );

  it.effect("types .returning away and onDialect as uncallable", () =>
    Effect.gen(function* types() {
      const sql = yield* client();

      // The helpers keep their upstream types otherwise, so they still work
      // as template arguments and the constructed value implements both clients.
      expectTypeOf(sql.insert(rows)).not.toBeNever();
      expectTypeOf(sql.insert(rows)).toExtend<Statement.RecordInsertHelper>();
      expectTypeOf(sql.insert(rows)).toExtend<Statement.Helper>();
      expectTypeOf(sql.update({ a: 1 })).toExtend<Statement.Helper>();
      expectTypeOf(sql.updateValues(rows, "d")).toExtend<Statement.Helper>();
      expectTypeOf(sql).toExtend<SqlClient.SqlClient>();
      expectTypeOf(sql.safe).toEqualTypeOf<typeof sql>();
      expectTypeOf(sql.withoutTransforms()).toEqualTypeOf<typeof sql>();
      expectTypeOf(
        sql.onDialectOrElse({ orElse: () => 1, snowflake: () => "s" })
      ).toEqualTypeOf<number | string>();
      expectTypeOf(
        sql.onDialectOrElse({ orElse: () => 1, pg: () => true })
      ).toEqualTypeOf<number>();

      // Each call below is a type error; the arrow functions are never called.
      const typeErrors = [
        // @ts-expect-error -- Snowflake has no RETURNING (insert).
        () => sql.insert(rows).returning("*"),
        // @ts-expect-error -- Snowflake has no RETURNING (update).
        () => sql.update({ a: 1 }).returning("*"),
        // @ts-expect-error -- Snowflake has no RETURNING (updateValues).
        () => sql.updateValues(rows, "d").returning("*"),
        () =>
          // @ts-expect-error -- Snowflake is none of onDialect's five dialects.
          sql.onDialect({
            clickhouse: f,
            mssql: f,
            mysql: f,
            pg: f,
            sqlite: f,
          }),
        // @ts-expect-error -- withoutTransforms() keeps the narrowing.
        () => sql.withoutTransforms().insert(rows).returning("*"),
        () =>
          // @ts-expect-error -- safe keeps the narrowing.
          sql.safe.onDialect({
            clickhouse: f,
            mssql: f,
            mysql: f,
            pg: f,
            sqlite: f,
          }),
      ];

      expect(typeErrors).toHaveLength(6);
    }).pipe(Effect.scoped)
  );

  it.effect("compiles and/or/csv/literal helpers", () =>
    Effect.gen(function* combinators() {
      const sql = yield* client();

      expect(
        sql`SELECT * FROM t WHERE ${sql.and([sql`a = ${1}`, sql.or([sql`b = ${2}`, sql`c = ${3}`])])}`.compile()
      ).toEqual([
        "SELECT * FROM t WHERE (a = ? AND (b = ? OR c = ?))",
        [1, 2, 3],
      ]);
      expect(sql`SELECT * FROM t WHERE ${sql.and([])}`.compile()[0]).toBe(
        "SELECT * FROM t WHERE 1=1"
      );
      expect(
        sql`SELECT * FROM t ${sql.csv("ORDER BY", [sql`${sql("a")}`, "b"])}`.compile()[0]
      ).toBe('SELECT * FROM t ORDER BY "a",b');
      expect(sql`SELECT ${sql.literal("CURRENT_DATE()")}`.compile()).toEqual([
        "SELECT CURRENT_DATE()",
        [],
      ]);
      expect(sql.unsafe("SELECT ?", [1]).compile()).toEqual(["SELECT ?", [1]]);
    }).pipe(Effect.scoped)
  );

  it.effect("applies transformQueryNames to identifiers, not values", () =>
    Effect.gen(function* transformQueryNames() {
      const sql = yield* client({
        transformQueryNames: (name) => Str.camelToSnake(name).toUpperCase(),
      });

      expect(
        sql`INSERT INTO ${sql("peopleTable")} ${sql.insert({ firstName: "firstName" })}`.compile()
      ).toEqual([
        'INSERT INTO "PEOPLE_TABLE" ("FIRST_NAME") VALUES (?)',
        ["firstName"],
      ]);

      // withoutTransforms drops the query transform even without a result transform.
      const plain = sql.withoutTransforms();
      expect(sql`${plain("peopleTable")}`.compile()[0]).toBe('"PEOPLE_TABLE"');
      expect(plain`SELECT * FROM ${plain("peopleTable")}`.compile()[0]).toBe(
        'SELECT * FROM "peopleTable"'
      );
      expect(plain.withoutTransforms()).toBe(plain);
      expect(plain.arrow).toBe(sql.arrow);
    }).pipe(Effect.scoped)
  );

  it.effect("binds typed params as SnowflakeTypes.param values", () =>
    Effect.gen(function* typedParam() {
      const sql = yield* client();
      const timestamp = new TimestampNanosecond();

      const [text, params] =
        sql`SELECT ${sql.param(new Utf8(), "2024-01-01 00:00:00.123456789")}::timestamp_ntz, ${sql.param(new Int64(), 5n)}`.compile();

      expect(text).toBe("SELECT ?::timestamp_ntz, ?");
      expect(params).toHaveLength(2);
      expect(params.every(SnowflakeTypes.isTypedParameter)).toBe(true);
      expect(params[0]).toMatchObject({
        value: "2024-01-01 00:00:00.123456789",
      });

      // Typed params also work inside insert helpers.
      const [insertText, insertParams] =
        sql`INSERT INTO t ${sql.insert({ at: sql.param(timestamp, null), id: 1 })}`.compile();

      expect(insertText).toBe('INSERT INTO t ("at","id") VALUES (?,?)');
      expect(SnowflakeTypes.isTypedParameter(insertParams[0])).toBe(true);
      expect(insertParams[1]).toBe(1);
    }).pipe(Effect.scoped)
  );

  it.effect("reports driver and dialect snowflake", () =>
    Effect.gen(function* dialect() {
      const sql = yield* client();

      expect(sql.driver).toBe("snowflake");
      expect(SnowflakeClient.SnowflakeDialect).toBe("snowflake");
      expect(SnowflakeClient.makeCompiler().dialect).toBe("snowflake");
      expect(SnowflakeClient.makeCompiler().withoutTransform.dialect).toBe(
        "snowflake"
      );
      expect(SqlClient.SqlClient.key).toBe("effect/sql/SqlClient");
    }).pipe(Effect.scoped)
  );

  it.effect(
    "runs only the snowflake or orElse branch, on every client face",
    () =>
      Effect.gen(function* branches() {
        const snowflake = yield* client({
          transformQueryNames: (name) => name.toUpperCase(),
          transformResultNames: (name) => name.toLowerCase(),
        });

        // Seen through the generic type, as code written for SqlClient sees them.
        const faces: readonly SqlClient.SqlClient[] = [
          snowflake,
          snowflake.safe,
          snowflake.withoutTransforms(),
          snowflake.withoutTransforms().safe,
        ];

        // Generic code can only pass a `snowflake` key through a variable.
        const snowflakeOrElse = {
          orElse: () => "orElse",
          snowflake: () => "snowflake",
          sqlite: () => "sqlite",
        };

        for (const sql of faces) {
          expect(
            sql.onDialectOrElse({
              clickhouse: () => "clickhouse",
              mssql: () => "mssql",
              mysql: () => "mysql",
              orElse: () => "orElse",
              pg: () => "pg",
              sqlite: () => "sqlite",
            })
          ).toBe("orElse");
          expect(sql.onDialectOrElse(snowflakeOrElse)).toBe("snowflake");
          expect(() =>
            sql.onDialect({
              clickhouse: () => "clickhouse",
              mssql: () => "mssql",
              mysql: () => "mysql",
              pg: () => "pg",
              sqlite: () => "sqlite",
            })
          ).toThrow(SnowflakeClient.DialectNotSupportedError);
          expect(() =>
            sql.onDialect({
              clickhouse: () => "clickhouse",
              mssql: () => "mssql",
              mysql: () => "mysql",
              pg: () => "pg",
              sqlite: () => "sqlite",
            })
          ).toThrow(/onDialectOrElse\(\{ snowflake, orElse \}\)/u);
          expect(() =>
            sql`INSERT INTO t ${sql.insert(rows).returning("*")}`.compile()
          ).toThrow(SnowflakeClient.ReturningNotSupportedError);
        }

        // A `snowflake` key reached through the generic type is honoured.
        const generic: SqlClient.SqlClient = snowflake;

        const withSnowflake = {
          clickhouse: () => "clickhouse",
          mssql: () => "mssql",
          mysql: () => "mysql",
          pg: () => "pg",
          snowflake: () => "snowflake",
          sqlite: () => "sqlite",
        };

        expect(generic.onDialect(withSnowflake)).toBe("snowflake");

        // Inside a transaction, the client found through the SqlClient tag is
        // the same narrowed client.
        const inside = yield* Effect.gen(function* transaction() {
          const sql = yield* SqlClient.SqlClient;

          return sql.onDialectOrElse({
            orElse: () => "orElse",
            sqlite: () => "sqlite",
          });
        }).pipe(
          snowflake.withTransaction,
          Effect.provideService(SqlClient.SqlClient, generic)
        );

        expect(inside).toBe("orElse");

        // A defect, not a SqlError, when it runs inside an Effect.
        const exit = yield* Effect.exit(
          Effect.sync(() =>
            generic.onDialect({
              clickhouse: () => 1,
              mssql: () => 1,
              mysql: () => 1,
              pg: () => 1,
              sqlite: () => 1,
            })
          )
        );

        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      }).pipe(Effect.scoped)
  );
});
