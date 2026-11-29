import assert from "node:assert/strict";
import { describe } from "node:test";

import { SnowflakeArrow, SnowflakeTypes } from "@rc312/effect-snowflake";
import { Table, tableFromArrays, Utf8, vectorFromArray } from "apache-arrow";
import { Data, Effect, Result, Stream } from "effect";

import { idsOf, liveClient, liveTest, withSql, withTable } from "./live.ts";

const db = liveClient();

class Abort extends Data.TaggedError("Abort") {}

const ids = (values: readonly bigint[]) =>
  tableFromArrays({ id: BigInt64Array.from(values) });

describe("live: SnowflakeArrow", { concurrency: false }, () => {
  liveTest(
    "query binds an Arrow table and returns a Table that decodes exactly",
    () =>
      Effect.gen(function* queryArrow() {
        const table = yield* db(
          SnowflakeArrow.query(
            'select ?::number(38, 0) as "N", ?::varchar as "S"',
            // tableFromArrays would infer Dictionary<Int32, Utf8> for strings.
            new Table({
              n: vectorFromArray(BigInt64Array.from([9_007_199_254_740_993n])),
              s: vectorFromArray(["x"], new Utf8()),
            })
          )
        );

        assert.equal(table.numRows, 1);
        assert.deepEqual(Result.getOrThrow(SnowflakeTypes.decodeTable(table)), [
          { N: "9007199254740993", S: "x" },
        ]);
      })
  );

  liveTest("execute reports affected rows for single and multi-row binds", () =>
    Effect.gen(function* executeArrow() {
      const result = yield* db(
        withTable("ID number(38, 0)", (table) =>
          Effect.gen(function* execute() {
            const single = yield* SnowflakeArrow.execute(
              `insert into ${table} (ID) values (?)`,
              ids([1n])
            );

            // Several parameter rows: whether the driver runs every row is what
            // this checks (unverified before the first live run).
            const multi = yield* SnowflakeArrow.execute(
              `insert into ${table} (ID) values (?)`,
              ids([2n, 3n, 4n])
            );

            return { ids: yield* idsOf(table), multi, single };
          })
        )
      );

      assert.equal(result.single, 1);
      assert.deepEqual(result.ids, ["1", "2", "3", "4"]);
      // -1 means the driver could not report a count.
      assert.ok(
        [3, -1].includes(result.multi),
        `multi-row count ${result.multi}`
      );
    })
  );

  liveTest("stream yields every record batch of a result", () =>
    Effect.gen(function* streamArrow() {
      const rows = yield* db(
        Stream.runFold(
          SnowflakeArrow.stream(
            'select seq8() as "N" from table(generator(rowcount => 50000))'
          ),
          () => 0,
          (total, batch) => total + batch.numRows
        )
      );

      assert.equal(rows, 50_000);
    })
  );

  liveTest(
    "Arrow calls join the active withTransaction and roll back with it",
    () =>
      Effect.gen(function* rollBackArrow() {
        const result = yield* db(
          withTable("ID number(38, 0)", (table) =>
            withSql((sql) =>
              Effect.gen(function* joined() {
                const error = yield* SnowflakeArrow.execute(
                  `insert into ${table} (ID) values (?)`,
                  ids([1n])
                ).pipe(
                  Effect.andThen(Effect.fail(new Abort())),
                  sql.withTransaction,
                  Effect.flip
                );

                return { error, ids: yield* idsOf(table) };
              })
            )
          )
        );

        assert.ok(result.error instanceof Abort);
        assert.deepEqual(result.ids, []);
      })
  );
});
