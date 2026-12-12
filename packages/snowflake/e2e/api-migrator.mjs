import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Option, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import { audit, latestMigration, run, fromRecord } from "../dist/migrator.js";
import { poolLayer } from "../dist/session-sql.js";

test("migration audit reads a Fakesnow ledger without applying migrations", async () => {
  const port = Number(process.env.FAKESNOW_PORT);
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);
  const origin = `http://127.0.0.1:${port}`;
  const table = "MIGRATOR_API_TEST.PUBLIC.HISTORY";
  const nativeFetch = globalThis.fetch;

  let calls = 0;

  const fetch = (input, init) => {
    calls += 1;
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    return nativeFetch(new URL(source.pathname + source.search, origin), init);
  };

  const inactive = Effect.die("The audit must not evaluate migration effects");

  const loader = Effect.succeed([
    [12, "pending", inactive],
    [10, "new", inactive],
    [5, "backfill", inactive],
    [9, "new_a", inactive],
    [9, "new_b", inactive],
  ]);

  await Effect.runPromise(
    Effect.gen(function* compareWithRealSql() {
      const client = yield* SqlClient;
      const sql = client.withoutTransforms();
      const ledger = sql(table);

      yield* sql`CREATE DATABASE IF NOT EXISTS MIGRATOR_API_TEST`;
      yield* sql`CREATE SCHEMA IF NOT EXISTS MIGRATOR_API_TEST.PUBLIC`;
      yield* sql`CREATE TABLE ${ledger} ("MIGRATION_ID" NUMBER(38,0) NOT NULL, "NAME" VARCHAR NOT NULL, "CREATED_AT" TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP())`;
      yield* sql`INSERT INTO ${ledger} ("MIGRATION_ID", "NAME") VALUES (10, 'old'), (9, 'old_b'), (3, 'removed'), (9, 'old_a')`;

      const report = yield* audit({ loader, table });
      assert.deepEqual(report, {
        backfilled: [{ id: 5, name: "backfill" }],
        duplicates: [
          { id: 9, names: ["old_a", "old_b"], source: "ledger" },
          { id: 9, names: ["new_a", "new_b"], source: "loader" },
        ],
        latestRecordedId: 10,
        missing: [{ id: 3, name: "removed" }],
        pending: [{ id: 12, name: "pending" }],
        renamed: [{ id: 10, loadedName: "new", recordedName: "old" }],
      });
      assert.equal(Option.getOrThrow(yield* latestMigration({ table })).id, 10);
      assert.deepEqual(yield* audit({ loader, table }), report);

      const appliedTable = "MIGRATOR_API_TEST.PUBLIC.APPLIED";
      const invalid = Effect.succeed([[1, null, inactive]]);
      const before = calls;

      const bad = yield* Effect.flip(
        run({ loader: invalid, table: appliedTable })
      );

      assert.equal(bad.kind, "BadState");
      assert.equal(calls, before);

      const plan = {
        loader: fromRecord({
          "10_second": sql`INSERT INTO MIGRATOR_API_TEST.PUBLIC.WORK VALUES (10)`,
          "2_first": sql`CREATE TABLE MIGRATOR_API_TEST.PUBLIC.WORK (ID INT)`,
        }),
        table: appliedTable,
      };

      assert.deepEqual(yield* run(plan), [
        [2, "first"],
        [10, "second"],
      ]);
      assert.deepEqual(yield* run(plan), []);
      assert.equal(Option.getOrThrow(yield* latestMigration(plan)).id, 10);
      assert.deepEqual((yield* audit(plan)).pending, []);
    }).pipe(
      Effect.provide(
        poolLayer({
          account: "emulator",
          resultCodecs: () => () => "application codec",
          resultFormat: "json",
          token: Redacted.make("local-test"),
          transformQueryNames: (name) => name.toLowerCase(),
          transformResultNames: (name) => name.toLowerCase(),
          username: "fixture",
        })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );
});
