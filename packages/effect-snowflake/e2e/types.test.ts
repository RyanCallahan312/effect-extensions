import assert from "node:assert/strict";
import { describe } from "node:test";

import { SnowflakeArrow } from "@rc312/effect-snowflake";
import { Effect, Predicate, Stream } from "effect";

import { liveClient, liveTest, withSql } from "./live.ts";

// Expected values follow the SnowflakeTypes mapping table and the driver
// defaults read from adbc-drivers/snowflake (use_high_precision=true, so every
// NUMBER is Decimal128 → exact string; time units from the column scale).
const db = liveClient();

const decodeJson = (value: string | undefined) => {
  assert.ok(Predicate.isString(value), "semi-structured values arrive as text");

  return JSON.parse(value);
};

describe("live: type mapping", { concurrency: false }, () => {
  liveTest("decodes NUMBER, FLOAT, VARCHAR and BOOLEAN losslessly", () =>
    Effect.gen(function* decodeScalars() {
      const [row] = yield* db(
        withSql(
          (sql) => sql`select
          1234567890123456789012345678901234567::number(38, 0) as "N38",
          9007199254740993::number(38, 0) as "N_UNSAFE",
          -12.50::number(10, 2) as "N_SCALED",
          0.00::number(10, 2) as "N_ZERO",
          1.5::float as "F",
          'héllo ✓ ''quoted'''::varchar as "V",
          true as "B"`
        )
      );

      assert.deepEqual(row, {
        B: true,
        F: 1.5,
        N38: "1234567890123456789012345678901234567",
        N_SCALED: "-12.50",
        N_UNSAFE: "9007199254740993",
        N_ZERO: "0.00",
        V: "héllo ✓ 'quoted'",
      });
    })
  );

  liveTest("decodes DATE and TIME(0..9) with the scale's digits", () =>
    Effect.gen(function* decodeDateAndTime() {
      const [row] = yield* db(
        withSql(
          (sql) => sql`select
          '2024-02-29'::date as "D",
          '1969-12-31'::date as "D_PRE_EPOCH",
          '13:14:15'::time(0) as "T0",
          '13:14:15.123'::time(3) as "T3",
          '13:14:15.123456'::time(6) as "T6",
          '13:14:15.123456789'::time(9) as "T9"`
        )
      );

      assert.deepEqual(row, {
        D: "2024-02-29",
        D_PRE_EPOCH: "1969-12-31",
        T0: "13:14:15",
        T3: "13:14:15.123",
        T6: "13:14:15.123456",
        T9: "13:14:15.123456789",
      });
    })
  );

  liveTest(
    "decodes TIMESTAMP_NTZ as wall time and TIMESTAMP_LTZ/TZ as the UTC instant",
    () =>
      Effect.gen(function* decodeTimestamps() {
        const [row] = yield* db(
          withSql(
            (sql) => sql`select
            '2024-01-02 03:04:05.123456789'::timestamp_ntz(9) as "NTZ9",
            '2024-01-02 03:04:05.123'::timestamp_ntz(3) as "NTZ3",
            '2024-01-02 03:04:05'::timestamp_ntz(0) as "NTZ0",
            '1960-06-30 23:59:59.5'::timestamp_ntz(1) as "NTZ_PRE_EPOCH",
            '2024-01-02 03:04:05.123456789 +02:00'::timestamp_tz(9) as "TZ9",
            '2024-01-02 03:04:05.123456 +00:00'::timestamp_ltz(6) as "LTZ6"`
          )
        );

        assert.deepEqual(row, {
          LTZ6: "2024-01-02T03:04:05.123456Z",
          NTZ0: "2024-01-02T03:04:05",
          NTZ3: "2024-01-02T03:04:05.123",
          NTZ9: "2024-01-02T03:04:05.123456789",
          // Scale 1 → millisecond unit: (1 + 2) / 3 = 1.
          NTZ_PRE_EPOCH: "1960-06-30T23:59:59.500",
          TZ9: "2024-01-02T01:04:05.123456789Z",
        });
      })
  );

  liveTest("decodes BINARY as a Uint8Array copy", () =>
    Effect.gen(function* decodeBinary() {
      const [row] = yield* db(
        withSql((sql) => sql`select to_binary('DEADBEEF00', 'HEX') as "BIN"`)
      );

      assert.ok(row?.BIN instanceof Uint8Array);
      assert.deepEqual([...row.BIN], [0xde, 0xad, 0xbe, 0xef, 0x00]);
    })
  );

  liveTest("returns VARIANT, OBJECT and ARRAY as JSON text", () =>
    Effect.gen(function* decodeSemiStructured() {
      const [row] = yield* db(
        withSql(
          (sql) => sql<{
            readonly ARR: string;
            readonly OBJ: string;
            readonly VAR: string;
          }>`select
          parse_json('{"a":1,"b":[true,null]}') as "VAR",
          object_construct('k', 'v') as "OBJ",
          array_construct(1, 'two') as "ARR"`
        )
      );

      assert.deepEqual(decodeJson(row?.VAR), { a: 1, b: [true, null] });
      assert.deepEqual(decodeJson(row?.OBJ), { k: "v" });
      assert.deepEqual(decodeJson(row?.ARR), [1, "two"]);
    })
  );

  liveTest("decodes NULL of every type as null", () =>
    Effect.gen(function* decodeNulls() {
      const [row] = yield* db(
        withSql(
          (sql) => sql`select
          null as "UNTYPED", null::varchar as "V", null::number(38, 0) as "N",
          null::float as "F", null::boolean as "B", null::date as "D",
          null::time as "T", null::timestamp_ntz as "NTZ", null::timestamp_tz as "TZ",
          null::binary as "BIN", null::variant as "VAR"`
        )
      );

      assert.deepEqual(row, {
        B: null,
        BIN: null,
        D: null,
        F: null,
        N: null,
        NTZ: null,
        T: null,
        TZ: null,
        UNTYPED: null,
        V: null,
        VAR: null,
      });
    })
  );

  liveTest(
    "keeps every duplicate column by position and the last one by name",
    () =>
      Effect.gen(function* decodeDuplicateColumns() {
        const result = yield* db(
          withSql((sql) => {
            const statement = sql`select 1 as "A", 'x' as "A"`;

            return Effect.all({ rows: statement, values: statement.values });
          })
        );

        // Exercises the Arrow JS Schema.assign merge of same-named fields.
        assert.deepEqual(result.rows, [{ A: "x" }]);
        assert.deepEqual(result.values, [["1", "x"]]);
      })
  );

  liveTest(
    "decodes a large multi-batch result as rows and as Arrow batches",
    () =>
      Effect.gen(function* decodeManyBatches() {
        const text = `select seq8() as "N", randstr(64, random()) as "S" from table(generator(rowcount => 200000))`;

        const result = yield* db(
          withSql((sql) =>
            Effect.all({
              batches: Stream.runCollect(SnowflakeArrow.stream(text)),
              rows: Stream.runFold(
                sql.unsafe<{ readonly N: string; readonly S: string }>(text)
                  .stream,
                () => 0,
                (count, row) => {
                  assert.match(row.N, /^[0-9]+$/u);
                  assert.equal(row.S.length, 64);

                  return count + 1;
                }
              ),
            })
          )
        );

        assert.equal(result.rows, 200_000);
        assert.equal(
          result.batches.reduce((total, batch) => total + batch.numRows, 0),
          200_000
        );
        // Snowflake splits a result this size into several chunks. If this
        // fails, the result fit one chunk: raise the rowcount, not a bug.
        assert.ok(
          result.batches.length > 1,
          `expected several record batches, got ${result.batches.length}`
        );
      })
  );
});
