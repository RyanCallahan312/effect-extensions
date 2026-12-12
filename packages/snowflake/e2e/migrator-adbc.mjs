import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Layer, Option, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import {
  SnowflakeClient as Adbc,
  SnowflakeMigrator as Legacy,
} from "../../effect-snowflake/dist/index.js";
import * as Current from "../dist/migrator.js";
import { poolLayer } from "../dist/session-sql.js";

const table = "MIGRATIONS.PUBLIC.HISTORY";
const port = Number(process.env.FAKESNOW_PORT);
const driver = process.env.MIGRATION_ADBC_LIBRARY;

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

assert.ok(driver);

const origin = `http://127.0.0.1:${port}`;

const connector = poolLayer({
  account: "emulator",
  resultFormat: "json",
  token: Redacted.make("local-test"),
  username: "fixture",
}).pipe(
  Layer.provide(
    Layer.succeed(FetchHttpClient.Fetch, (input, init) => {
      const source = new URL(input);
      assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

      return fetch(new URL(source.pathname + source.search, origin), init);
    })
  )
);

const adbc = Adbc.layer({
  account: "fake",
  databaseOptions: {
    uri: Redacted.make(
      `fake:fake@127.0.0.1:${port}/MIGRATIONS/PUBLIC?account=fake&protocol=http`
    ),
  },
  driver,
  maxConnections: 1,
});

const locked = (attempt) =>
  Effect.flip(attempt).pipe(
    Effect.map((error) => assert.equal(error.kind, "Locked"))
  );

test("the ADBC and connector migrators contend on one Fakesnow ledger", async () => {
  await Effect.runPromise(
    Effect.gen(function* interop() {
      const previous = yield* Layer.build(adbc);
      const current = yield* Layer.build(connector);
      const legacySql = yield* Effect.provide(SqlClient, previous);
      const sql = yield* Effect.provide(SqlClient, current);
      const lock = sql(`${table}_LOCK`);

      const migrate = (migrator, context) => (entries) =>
        migrator
          .run({ loader: migrator.fromRecord(entries), table })
          .pipe(Effect.provide(context));

      const oldRun = migrate(Legacy, previous);
      const run = migrate(Current, current);

      const conflict = {
        "12_conflict": Effect.die("second runner acquired the lease"),
      };

      // Start the competing runner inside the migration. Its owner's claim
      // is already committed and cannot be released until this body returns.
      const baseline = yield* oldRun({
        "9_baseline":
          legacySql`CREATE TABLE MIGRATIONS.PUBLIC.WORK (ID INT)`.pipe(
            Effect.andThen(locked(run(conflict)))
          ),
      });

      assert.deepEqual(baseline, [[9, "baseline"]]);

      const legacyLatest = Legacy.latestMigration({ table }).pipe(
        Effect.provide(previous)
      );

      assert.equal(Option.getOrThrow(yield* legacyLatest).id, 9);

      const expire = sql`UPDATE ${lock} SET "OWNER" = 'expired', "EXPIRES_AT" = DATEADD(SECOND, -60, CURRENT_TIMESTAMP())`;
      yield* expire;

      const upgrade = {
        "10_upgrade": locked(oldRun(conflict)).pipe(
          Effect.andThen(sql`INSERT INTO MIGRATIONS.PUBLIC.WORK VALUES (10)`)
        ),
        "9_baseline": Effect.die("replayed ADBC migration"),
      };

      assert.deepEqual(yield* run(upgrade), [[10, "upgrade"]]);
      assert.deepEqual(yield* run(upgrade), []);

      const latest = Current.latestMigration({ table }).pipe(
        Effect.provide(current)
      );

      assert.equal(Option.getOrThrow(yield* latest).id, 10);
      // Both runners must use the numeric watermark, including on a switch back.
      assert.equal(Option.getOrThrow(yield* legacyLatest).id, 10);
      assert.deepEqual(
        yield* oldRun({
          "10_upgrade": Effect.die("replayed upgrade"),
          "9_baseline": Effect.die("replayed baseline"),
        }),
        []
      );
      assert.deepEqual(
        yield* legacySql`SELECT TO_VARCHAR("MIGRATION_ID") AS "ID_TEXT", "NAME" FROM MIGRATIONS.PUBLIC.HISTORY ORDER BY "MIGRATION_ID"`
          .values,
        [
          ["9", "baseline"],
          ["10", "upgrade"],
        ]
      );

      // Replacing an owner during committed DDL must fence the old recorder.
      const replace = legacySql`UPDATE MIGRATIONS.PUBLIC.HISTORY_LOCK SET "OWNER" = 'successor', "EXPIRES_AT" = DATEADD(SECOND, 300, CURRENT_TIMESTAMP())`;
      yield* locked(
        run({
          "11_partial":
            sql`CREATE TABLE MIGRATIONS.PUBLIC.PARTIAL_DDL (ID INT)`.pipe(
              Effect.andThen(replace)
            ),
        })
      );
      assert.equal(Option.getOrThrow(yield* latest).id, 10);
      assert.deepEqual(yield* sql`SELECT "OWNER" FROM ${lock}`.values, [
        ["successor"],
      ]);
      assert.deepEqual(
        yield* sql`SELECT ID FROM MIGRATIONS.PUBLIC.PARTIAL_DDL`.values,
        []
      );
      assert.deepEqual(
        yield* sql`SELECT ID FROM MIGRATIONS.PUBLIC.WORK`.values,
        [[10n]]
      );
    }).pipe(Effect.scoped)
  );
});
