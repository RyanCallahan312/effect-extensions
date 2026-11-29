import assert from "node:assert/strict";
import { describe } from "node:test";

import { Int32, Utf8 } from "apache-arrow";
import { Effect } from "effect";
import { SqlSyntaxError } from "effect/sql/SqlError";

import { newerDriver, roundTrip } from "./binds.ts";
import {
  assertSanitized,
  causeOf,
  liveClient,
  liveLayer,
  liveTest,
  withTable,
  withSql,
  withSnowflake,
} from "./live.ts";

const db = liveClient();

describe("live: bind parameters", { concurrency: false }, () => {
  liveTest("binds text with SQL punctuation as a value", () =>
    Effect.gen(function* bindText() {
      assert.equal(
        yield* db(roundTrip("it's ? -- /* not SQL */", "varchar")),
        "it's ? -- /* not SQL */"
      );
    })
  );

  liveTest("binds safe and unsafe numbers", () =>
    db(
      Effect.gen(function* bindNumbers() {
        assert.equal(yield* roundTrip(42, "number(38, 0)"), "42");
        assert.equal(yield* roundTrip(-7, "number(38, 0)"), "-7");
        // Not a safe integer: bound as Float64, which holds this value exactly.
        assert.equal(
          yield* roundTrip(9_007_199_254_740_994, "number(38, 0)"),
          "9007199254740994"
        );
        assert.equal(yield* roundTrip(0.5, "float"), 0.5);
        assert.equal(yield* roundTrip(-1.25, "number(10, 2)"), "-1.25");
      })
    )
  );

  liveTest("binds bigints inside and outside the int64 range", () =>
    db(
      Effect.gen(function* bindBigInts() {
        assert.equal(yield* roundTrip(5n, "number(38, 0)"), "5");
        assert.equal(
          yield* roundTrip(9_223_372_036_854_775_807n, "number(38, 0)"),
          "9223372036854775807"
        );
        // Outside int64: bound as decimal text, cast by Snowflake.
        assert.equal(
          yield* roundTrip(2n ** 70n, "number(38, 0)"),
          "1180591620717411303424"
        );
      })
    )
  );

  liveTest("binds booleans and nulls", () =>
    db(
      Effect.gen(function* bindBooleansAndNulls() {
        assert.equal(yield* roundTrip(false, "boolean"), false);
        assert.equal(yield* roundTrip(true, "boolean"), true);
        assert.equal(yield* roundTrip(null, "number(38, 0)"), null);
        assert.equal(yield* roundTrip(null, "varchar"), null);
      })
    )
  );

  liveTest("binds a Date as a UTC millisecond timestamp", (context) =>
    newerDriver(
      context,
      db(
        Effect.gen(function* bindDate() {
          const value = yield* roundTrip(
            new Date("2024-01-02T03:04:05.678Z"),
            "timestamp_tz(3)"
          );

          assert.equal(value, "2024-01-02T03:04:05.678Z");
        })
      )
    )
  );

  liveTest("binds a Uint8Array as BINARY", (context) =>
    newerDriver(
      context,
      db(
        Effect.gen(function* bindBinary() {
          const value = yield* roundTrip(new Uint8Array([1, 2, 255]), "binary");

          assert.ok(value instanceof Uint8Array);
          assert.deepEqual([...value], [1, 2, 255]);
        })
      )
    )
  );

  liveTest("binds explicitly typed values with sql.param", () =>
    Effect.gen(function* bindTypedParameters() {
      const [row] = yield* db(
        withSnowflake(
          (sql) => sql`select
          ${sql.param(new Utf8(), "2024-01-01 00:00:00.123456789")}::timestamp_ntz(9) as "TS",
          ${sql.param(new Int32(), 7)}::number(38, 0) as "I"`
        )
      );

      assert.deepEqual(row, { I: "7", TS: "2024-01-01T00:00:00.123456789" });
    })
  );
});

describe("live: statement helpers", { concurrency: false }, () => {
  liveTest(
    "sql.insert writes several rows in one statement and sql.in filters them",
    () =>
      Effect.gen(function* checkInsertAndIn() {
        const result = yield* db(
          withTable(
            "ID number(38, 0), NAME varchar, AMOUNT number(10, 2)",
            (table) =>
              withSql((sql) =>
                Effect.gen(function* insertAndFilter() {
                  yield* sql`insert into ${sql(table)} ${sql.insert([
                    { AMOUNT: 1.5, ID: 1, NAME: "a" },
                    { AMOUNT: 2.25, ID: 2, NAME: "b" },
                    { AMOUNT: null, ID: 3, NAME: "c" },
                  ])}`;

                  return {
                    all: yield* sql`select ID, NAME, AMOUNT from ${sql(table)} order by ID`,
                    byColumn:
                      yield* sql`select ID from ${sql(table)} where ${sql.in("ID", [1, 3])} order by ID`,
                    byList:
                      yield* sql`select ID from ${sql(table)} where ID in ${sql.in([2])}`,
                    emptyColumn:
                      yield* sql`select ID from ${sql(table)} where ${sql.in("ID", [])}`,
                    // Compiles to IN (SELECT NULL WHERE 1=0): SELECT without FROM.
                    emptyList:
                      yield* sql`select ID from ${sql(table)} where ID in ${sql.in([])}`,
                  };
                })
              )
          )
        );

        assert.deepEqual(result, {
          all: [
            { AMOUNT: "1.50", ID: "1", NAME: "a" },
            { AMOUNT: "2.25", ID: "2", NAME: "b" },
            { AMOUNT: null, ID: "3", NAME: "c" },
          ],
          byColumn: [{ ID: "1" }, { ID: "3" }],
          byList: [{ ID: "2" }],
          emptyColumn: [],
          emptyList: [],
        });
      })
  );

  liveTest("sql.update sets columns of one row", () =>
    Effect.gen(function* checkUpdate() {
      const rows = yield* db(
        withTable("ID number(38, 0), NAME varchar", (table) =>
          withSql((sql) =>
            Effect.gen(function* update() {
              yield* sql`insert into ${sql(table)} ${sql.insert([
                { ID: 1, NAME: "a" },
                { ID: 2, NAME: "b" },
              ])}`;
              yield* sql`update ${sql(table)} set ${sql.update({ NAME: "z" })} where ID = ${1}`;

              return yield* sql`select ID, NAME from ${sql(table)} order by ID`;
            })
          )
        )
      );

      assert.deepEqual(rows, [
        { ID: "1", NAME: "z" },
        { ID: "2", NAME: "b" },
      ]);
    })
  );

  liveTest("sql.updateValues updates many rows from bound VALUES", () =>
    Effect.gen(function* checkUpdateValues() {
      const rows = yield* db(
        withTable("ID number(38, 0), NAME varchar", (table) =>
          withSql((sql) =>
            Effect.gen(function* updateValues() {
              yield* sql`insert into ${sql(table)} ${sql.insert([
                { ID: 1, NAME: "a" },
                { ID: 2, NAME: "b" },
                { ID: 3, NAME: "c" },
              ])}`;
              // (VALUES (?,?),(?,?)) AS "DATA"("ID","NAME")
              yield* sql`update ${sql(table)} set NAME = DATA.NAME
                from ${sql.updateValues(
                  [
                    { ID: 1, NAME: "x" },
                    { ID: 3, NAME: "y" },
                  ],
                  "DATA"
                )}
                where ${sql(table)}.ID = DATA.ID`;

              return yield* sql`select ID, NAME from ${sql(table)} order by ID`;
            })
          )
        )
      );

      assert.deepEqual(rows, [
        { ID: "1", NAME: "x" },
        { ID: "2", NAME: "b" },
        { ID: "3", NAME: "y" },
      ]);
    })
  );
});

describe("live: identifier case", { concurrency: false }, () => {
  const columns = `lower_col number(38, 0), "MixedCase" varchar`;

  liveTest(
    "quoted identifiers are case-sensitive; unquoted names fold to upper case",
    () =>
      Effect.gen(function* checkIdentifierCase() {
        const result = yield* db(
          withTable(columns, (table) =>
            withSql((sql) =>
              Effect.gen(function* identifiers() {
                yield* sql`insert into ${sql(table)} ${sql.insert({ LOWER_COL: 1, MixedCase: "m" })}`;

                return {
                  quotedLower: yield* Effect.flip(
                    sql`select ${sql("lower_col")} from ${sql(table)}`
                  ),
                  quotedUpper:
                    yield* sql`select ${sql("LOWER_COL")}, ${sql("MixedCase")} from ${sql(table)}`,
                  unquoted: yield* sql`select lower_col from ${sql(table)}`,
                };
              })
            )
          )
        );

        assert.deepEqual(result.quotedUpper, [
          { LOWER_COL: "1", MixedCase: "m" },
        ]);
        assert.deepEqual(result.unquoted, [{ LOWER_COL: "1" }]);
        // Invalid identifier: 000904 / 42000.
        assert.ok(result.quotedLower.reason instanceof SqlSyntaxError);
        assert.equal(causeOf(result.quotedLower).vendorCode, 904);
        assert.equal(causeOf(result.quotedLower).sqlState, "42000");
        assertSanitized(result.quotedLower, [
          "lower_col",
          "invalid identifier",
        ]);
      })
  );

  liveTest(
    "transformQueryNames and transformResultNames map application names",
    () =>
      Effect.gen(function* checkNameTransforms() {
        const result = yield* withTable(
          "ID number(38, 0), NAME varchar",
          (table) =>
            withSql((sql) =>
              Effect.gen(function* transformed() {
                // The table name goes through the transform too: lower-case it here.
                const name = sql(table.toLowerCase());
                yield* sql`insert into ${name} ${sql.insert({ id: 1, name: "a" })}`;

                return yield* sql`select ${sql("id")}, ${sql("name")} from ${name}`;
              })
            )
        ).pipe(
          Effect.provide(
            liveLayer({
              transformQueryNames: (name) => name.toUpperCase(),
              transformResultNames: (name) => name.toLowerCase(),
            })
          )
        );

        assert.deepEqual(result, [{ id: "1", name: "a" }]);
      })
  );
});
