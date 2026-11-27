import assert from "node:assert/strict";
import { after, describe } from "node:test";

import { SnowflakeMigrator } from "@rc312/effect-snowflake";
import { Array as Arr, Effect, Exit, Option, Order } from "effect";
import type * as SqlClient from "effect/sql/SqlClient";

import { liveRuntime, liveTest, uniqueName, withSql } from "./live.ts";

const runtime = liveRuntime();

// A second client: its own pool, so its own Snowflake sessions.
const rival = liveRuntime();

after(() => Promise.all([runtime.dispose(), rival.dispose()]));

type Runtime = typeof runtime;

/** A migration that creates `table` (transient: nothing to keep). */
const createTable = (table: string) =>
  withSql(
    (sql) => sql`create transient table ${sql(table)} (ID number(38, 0))`
  );

/** A migration that counts its own executions in `counter`. */
const count = (counter: string, id: number) =>
  withSql((sql) => sql`insert into ${sql(counter)} ${sql.insert({ ID: id })}`);

/**
 * Run `use` with a unique migrations table name and the names of `extra`
 * transient tables, then drop all of them (the migrations table, its lock
 * table and every extra table), whatever happened.
 */
const withNames = async <A>(
  extra: number,
  use: (table: string, tables: readonly string[]) => Promise<A>
) => {
  const table = uniqueName("MIG");
  const tables = Array.from({ length: extra }, () => uniqueName("T"));

  try {
    return await use(table, tables);
  } finally {
    await runtime.runPromise(
      withSql((sql) =>
        Effect.forEach(
          [table, `${table}_LOCK`, ...tables],
          (name) => sql`drop table if exists ${sql(name)}`,
          { discard: true }
        )
      )
    );
  }
};

const recorded = (table: string) =>
  withSql((sql) =>
    sql<{
      readonly ID: string;
      readonly NAME: string;
    }>`select MIGRATION_ID::varchar as "ID", NAME as "NAME" from ${sql(table)} order by MIGRATION_ID`.pipe(
      Effect.map((rows) => rows.map((row) => [Number(row.ID), row.NAME]))
    )
  );

const lockOwner = (table: string) =>
  withSql((sql) =>
    sql<{
      readonly OWNER: string | null;
    }>`select OWNER as "OWNER" from ${sql(`${table}_LOCK`)}`.pipe(
      Effect.map((rows) => rows.map((row) => row.OWNER))
    )
  );

const migrate = (
  on: Runtime,
  table: string,
  migrations: Record<
    string,
    Effect.Effect<unknown, unknown, SqlClient.SqlClient>
  >
) =>
  on.runPromiseExit(
    SnowflakeMigrator.run({
      // `fromRecord` wants `void` results; the statements' rows are unused.
      loader: SnowflakeMigrator.fromRecord(
        Object.fromEntries(
          Object.entries(migrations).map(([key, effect]) => [
            key,
            Effect.asVoid(effect),
          ])
        )
      ),
      table,
    })
  );

const applied = <A, E>(exit: Exit.Exit<A, E>) => {
  assert.ok(Exit.isSuccess(exit), "the run succeeded");

  return exit.value;
};

/** The `MigrationError` kind of a failed run, or `undefined`. */
const failureKind = <A, E>(exit: Exit.Exit<A, E>) => {
  if (Exit.isSuccess(exit)) {
    return;
  }

  const error = Option.getOrUndefined(Exit.findErrorOption(exit));

  return error instanceof SnowflakeMigrator.MigrationError
    ? error.kind
    : "other";
};

describe("live: SnowflakeMigrator", { concurrency: false }, () => {
  liveTest(
    "applies all, applies nothing again, then only newer migrations",
    async () => {
      await withNames(
        3,
        async (table, [first = "", second = "", third = ""]) => {
          const started = Date.now();

          const one = await migrate(runtime, table, {
            "1_first": createTable(first),
            "2_second": createTable(second),
          });

          assert.deepEqual(applied(one), [
            [1, "first"],
            [2, "second"],
          ]);

          const again = await migrate(runtime, table, {
            "1_first": createTable(first),
            "2_second": createTable(second),
          });

          assert.deepEqual(applied(again), []);

          const newer = await migrate(runtime, table, {
            "1_first": createTable(first),
            "2_second": createTable(second),
            "3_third": createTable(third),
          });

          assert.deepEqual(applied(newer), [[3, "third"]]);

          const state = await runtime.runPromise(
            Effect.all({
              latest: SnowflakeMigrator.latestMigration({ table }),
              lock: lockOwner(table),
              rows: recorded(table),
            })
          );

          assert.deepEqual(state.rows, [
            [1, "first"],
            [2, "second"],
            [3, "third"],
          ]);
          // Released: the one lock row has no owner.
          assert.deepEqual(state.lock, [null]);

          const latest = Option.getOrThrow(state.latest);
          assert.equal(latest.id, 3);
          assert.equal(latest.name, "third");
          // CURRENT_TIMESTAMP() on the server: allow for clock skew.
          const skew = Math.abs(latest.createdAt.getTime() - started);
          assert.ok(skew < 10 * 60_000, `created_at is ${skew} ms from now`);
        }
      );
    }
  );

  liveTest(
    "lets exactly one of two concurrent runners apply each migration",
    async () => {
      await withNames(2, async (table, [counter = "", created = ""]) => {
        await runtime.runPromise(
          withSql(
            (sql) =>
              sql`create transient table ${sql(counter)} (ID number(38, 0))`
          )
        );

        // The first migration takes a few seconds, so the runs overlap.
        const migrations = {
          "1_slow": count(counter, 1).pipe(
            Effect.andThen(withSql((sql) => sql`select system$wait(5) as "W"`))
          ),
          "2_create": count(counter, 2).pipe(
            Effect.andThen(createTable(created))
          ),
        };

        const exits = await Promise.all([
          migrate(runtime, table, migrations),
          migrate(rival, table, migrations),
        ]);

        const successes = exits
          .filter(Exit.isSuccess)
          .map((exit) => exit.value);

        // Each migration applied by exactly one runner; a runner that did
        // not apply it either failed with Locked or found nothing to do.
        assert.deepEqual(
          Arr.sortWith(successes.flat(), ([id]) => id, Order.Number),
          [
            [1, "slow"],
            [2, "create"],
          ]
        );

        for (const exit of exits) {
          assert.ok([undefined, "Locked"].includes(failureKind(exit)));
        }

        const counted = await runtime.runPromise(
          withSql(
            (sql) =>
              sql<{
                readonly ID: string;
              }>`select ID::varchar as "ID" from ${sql(counter)} order by ID`
          )
        );

        assert.deepEqual(
          counted.map((row) => row.ID),
          ["1", "2"]
        );
        assert.deepEqual(await runtime.runPromise(recorded(table)), [
          [1, "slow"],
          [2, "create"],
        ]);
      });
    }
  );

  liveTest(
    "leaves earlier migrations recorded when one fails, and releases the lock",
    async () => {
      await withNames(2, async (table, [first = "", never = ""]) => {
        const exit = await migrate(runtime, table, {
          "1_first": createTable(first),
          "2_broken": withSql(
            (sql) => sql`select * from ${sql(never)} where no_such_column = 1`
          ),
          "3_never": createTable(never),
        });

        assert.equal(failureKind(exit), "Failed");

        const state = await runtime.runPromise(
          Effect.all({ lock: lockOwner(table), rows: recorded(table) })
        );

        assert.deepEqual(state.rows, [[1, "first"]]);
        assert.deepEqual(state.lock, [null]);
      });
    }
  );

  liveTest(
    "fails with Locked while the lock is held, and takes over an expired one",
    async () => {
      await withNames(1, async (table, [created = ""]) => {
        // Creates both tables and the (released) lock row.
        applied(await migrate(runtime, table, {}));

        const setOwner = (expires: string) =>
          runtime.runPromise(
            withSql(
              (sql) =>
                sql`update ${sql(`${table}_LOCK`)} set OWNER = 'other', EXPIRES_AT = dateadd(second, ${sql.literal(expires)}, current_timestamp())`
            )
          );

        await setOwner("600");

        const held = await migrate(runtime, table, {
          "1_created": createTable(created),
        });

        assert.equal(failureKind(held), "Locked");
        assert.deepEqual(await runtime.runPromise(lockOwner(table)), ["other"]);

        await setOwner("-1");

        const takenOver = await migrate(runtime, table, {
          "1_created": createTable(created),
        });

        assert.deepEqual(applied(takenOver), [[1, "created"]]);
        assert.deepEqual(await runtime.runPromise(lockOwner(table)), [null]);
      });
    }
  );
});
