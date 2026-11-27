import assert from "node:assert/strict";
import { after, describe } from "node:test";
import type { TestContext } from "node:test";

import { Int32, Utf8 } from "apache-arrow";
import { Effect } from "effect";
import { isSqlError, SqlSyntaxError } from "effect/sql/SqlError";

import {
  assertSanitized,
  causeOf,
  liveRuntime,
  liveTest,
  withTable,
  withSql,
  withSnowflake,
} from "./live.ts";

const runtime = liveRuntime();

// Same account, names mapped to upper case and back.
const transforming = liveRuntime({
  transformQueryNames: (name) => name.toUpperCase(),
  transformResultNames: (name) => name.toLowerCase(),
});

after(() => Promise.all([runtime.dispose(), transforming.dispose()]));

/** One bound value read back through `select ?::<cast> as "V"`. */
const roundTrip = <A>(value: A, cast: string) =>
  runtime.runPromise(
    withSql((sql) =>
      sql`select ${value}::${sql.literal(cast)} as "V"`.pipe(
        Effect.map(([row]) => row?.V)
      )
    )
  );

/**
 * Binds that need adbc-drivers/snowflake ≥ go/v1.11.0 (Date, binary) fail
 * with ADBC `NotImplemented` on older drivers: report that as a skip.
 */
const newerDriver = async <A>(context: TestContext, run: () => Promise<A>) => {
  try {
    return await run();
  } catch (error) {
    if (isSqlError(error) && causeOf(error).code === "NotImplemented") {
      context.skip("the loaded Snowflake ADBC driver predates go/v1.11.0");

      return;
    }

    throw error;
  }
};

describe("live: bind parameters", { concurrency: false }, () => {
  liveTest("binds text with SQL punctuation as a value", async () => {
    assert.equal(
      await roundTrip("it's ? -- /* not SQL */", "varchar"),
      "it's ? -- /* not SQL */"
    );
  });

  liveTest("binds safe and unsafe numbers", async () => {
    assert.equal(await roundTrip(42, "number(38, 0)"), "42");
    assert.equal(await roundTrip(-7, "number(38, 0)"), "-7");
    // Not a safe integer: bound as Float64, which holds this value exactly.
    assert.equal(
      await roundTrip(9_007_199_254_740_994, "number(38, 0)"),
      "9007199254740994"
    );
    assert.equal(await roundTrip(0.5, "float"), 0.5);
    assert.equal(await roundTrip(-1.25, "number(10, 2)"), "-1.25");
  });

  liveTest("binds bigints inside and outside the int64 range", async () => {
    assert.equal(await roundTrip(5n, "number(38, 0)"), "5");
    assert.equal(
      await roundTrip(9_223_372_036_854_775_807n, "number(38, 0)"),
      "9223372036854775807"
    );
    // Outside int64: bound as decimal text, cast by Snowflake.
    assert.equal(
      await roundTrip(2n ** 70n, "number(38, 0)"),
      "1180591620717411303424"
    );
  });

  liveTest("binds booleans and nulls", async () => {
    assert.equal(await roundTrip(false, "boolean"), false);
    assert.equal(await roundTrip(true, "boolean"), true);
    assert.equal(await roundTrip(null, "number(38, 0)"), null);
    assert.equal(await roundTrip(null, "varchar"), null);
  });

  liveTest("binds a Date as a UTC millisecond timestamp", async (context) => {
    const value = await newerDriver(context, () =>
      roundTrip(new Date("2024-01-02T03:04:05.678Z"), "timestamp_tz(3)")
    );

    if (value !== undefined) {
      assert.equal(value, "2024-01-02T03:04:05.678Z");
    }
  });

  liveTest("binds a Uint8Array as BINARY", async (context) => {
    const value = await newerDriver(context, () =>
      roundTrip(new Uint8Array([1, 2, 255]), "binary")
    );

    if (value !== undefined) {
      assert.ok(value instanceof Uint8Array);
      assert.deepEqual([...value], [1, 2, 255]);
    }
  });

  liveTest("binds explicitly typed values with sql.param", async () => {
    const [row] = await runtime.runPromise(
      withSnowflake(
        (sql) => sql`select
          ${sql.param(new Utf8(), "2024-01-01 00:00:00.123456789")}::timestamp_ntz(9) as "TS",
          ${sql.param(new Int32(), 7)}::number(38, 0) as "I"`
      )
    );

    assert.deepEqual(row, { I: "7", TS: "2024-01-01T00:00:00.123456789" });
  });
});

describe("live: statement helpers", { concurrency: false }, () => {
  liveTest(
    "sql.insert writes several rows in one statement and sql.in filters them",
    async () => {
      const result = await runtime.runPromise(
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
    }
  );

  liveTest("sql.update sets columns of one row", async () => {
    const rows = await runtime.runPromise(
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
  });

  liveTest("sql.updateValues updates many rows from bound VALUES", async () => {
    const rows = await runtime.runPromise(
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
  });
});

describe("live: identifier case", { concurrency: false }, () => {
  const columns = `lower_col number(38, 0), "MixedCase" varchar`;

  liveTest(
    "quoted identifiers are case-sensitive; unquoted names fold to upper case",
    async () => {
      const result = await runtime.runPromise(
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
      assertSanitized(result.quotedLower, ["lower_col", "invalid identifier"]);
    }
  );

  liveTest(
    "transformQueryNames and transformResultNames map application names",
    async () => {
      const result = await transforming.runPromise(
        withTable("ID number(38, 0), NAME varchar", (table) =>
          withSql((sql) =>
            Effect.gen(function* transformed() {
              // The table name goes through the transform too: lower-case it here.
              const name = sql(table.toLowerCase());
              yield* sql`insert into ${name} ${sql.insert({ id: 1, name: "a" })}`;

              return yield* sql`select ${sql("id")}, ${sql("name")} from ${name}`;
            })
          )
        )
      );

      assert.deepEqual(result, [{ id: "1", name: "a" }]);
    }
  );
});
