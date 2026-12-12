import { inspect } from "node:util";

import { it } from "@effect/vitest";
import { Table, Utf8, vectorFromArray } from "apache-arrow";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Latch,
  Layer,
  Option,
} from "effect";
import * as Migrator from "effect/sql/Migrator";
import * as MigratorFileSystem from "effect/sql/MigratorFileSystem";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";
import { TestClock } from "effect/testing";
import { describe, expect } from "vitest";

import { SnowflakeClient, SnowflakeMigrator } from "../src/index.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  captureLogs,
  expectSanitized,
  fakeDriver,
  options,
  secret,
  textTable,
  until,
} from "./pool-fixture.ts";
import type { BoundValue } from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

interface LockRow {
  owner: string | null;
  expiresAt: number | null;
}

interface Recorded {
  readonly createdAt: string;
  readonly id: number;
  readonly name: string | null;
}

const M = '"EFFECT_SQL_MIGRATIONS"';
const L = '"EFFECT_SQL_MIGRATIONS_LOCK"';

const status = () => textTable("status", ["ok"]);

/**
 * An in-memory Snowflake for the migrator's statements, on top of the fake
 * driver. Statements run one at a time in JS, which is the serialisation the
 * lock relies on. `now` is the server clock in seconds.
 */
const simulate = (fake: Fake) => {
  const lock: LockRow[] = [];
  const migrations: Recorded[] = [];
  const ran: string[] = [];
  const statements: string[] = [];

  const state = {
    extends: 0,
    lock,
    lockCreated: false,
    migrations,
    now: 1_700_000_000,
    ran,
    statements,
  };

  const live = (row: LockRow) =>
    row.owner !== null && row.expiresAt !== null && row.expiresAt > state.now;

  const on = (
    pattern: RegExp,
    handle: (parameters: readonly BoundValue[]) => Table | null
  ) => {
    fake.match(pattern, (sql, parameters) => {
      state.statements.push(sql);

      return handle(parameters) ?? status();
    });
  };

  on(/^CREATE TABLE IF NOT EXISTS .* AS SELECT 1::NUMBER/u, () => {
    if (!state.lockCreated && state.lock.length === 0) {
      state.lock.push({ expiresAt: null, owner: null });
    }

    state.lockCreated = true;

    return null;
  });
  on(/^CREATE TABLE IF NOT EXISTS /u, () => null);

  on(/^UPDATE .* SET "OWNER" = \?/u, ([owner, ttl]) => {
    const claim = {
      expiresAt: state.now + Number(ttl),
      owner: String(owner),
    };

    for (const row of state.lock) {
      if (row.owner === null || (row.expiresAt ?? 0) <= state.now) {
        Object.assign(row, claim);
      }
    }

    return null;
  });

  on(
    /^SELECT TO_VARCHAR\("ID"\) AS "ID", IFF\(/u,
    () =>
      new Table({
        ID: vectorFromArray(
          state.lock.map(() => "1"),
          new Utf8()
        ),
        OWNER: vectorFromArray(
          state.lock.map((row) => (live(row) ? row.owner : null)),
          new Utf8()
        ),
      })
  );

  on(/^SELECT TO_VARCHAR\("MIGRATION_ID"\)/u, () => {
    const rows = state.migrations.toSorted((a, b) => b.id - a.id).slice(0, 1);

    return new Table({
      CREATED_AT: vectorFromArray(
        rows.map((row) => row.createdAt),
        new Utf8()
      ),
      MIGRATION_ID: vectorFromArray(
        rows.map((row) => String(row.id)),
        new Utf8()
      ),
      NAME: vectorFromArray(
        rows.map((row) => row.name),
        new Utf8()
      ),
    });
  });

  on(/^INSERT INTO /u, ([id, name]) => {
    state.migrations.push({
      createdAt: String(state.now * 1000),
      id: Number(id),
      name: String(name),
    });

    return null;
  });

  on(/^UPDATE .* SET "EXPIRES_AT" = /u, ([ttl, owner]) => {
    state.extends += 1;

    for (const row of state.lock) {
      if (row.owner === owner && live(row)) {
        row.expiresAt = state.now + Number(ttl);
      }
    }

    return null;
  });

  on(/^UPDATE .* SET "OWNER" = NULL/u, ([owner]) => {
    for (const row of state.lock) {
      if (row.owner === owner) {
        Object.assign(row, { expiresAt: null, owner: null });
      }
    }

    return null;
  });

  on(/^SELECT 'migration /u, () => null);

  return state;
};

type State = ReturnType<typeof simulate>;

/** A migration that runs a marker statement and records that it ran. */
const step = (state: State, label: string) =>
  Effect.gen(function* migration() {
    const sql = yield* SqlClient.SqlClient;
    state.ran.push(label);
    yield* sql.unsafe(`SELECT 'migration ${label}'`);
  });

const record = (state: State, labels: readonly string[]) =>
  SnowflakeMigrator.fromRecord(
    Object.fromEntries(
      labels.map((label, index) => [
        `${index + 1}_${label}`,
        step(state, label),
      ])
    )
  );

const provideClient =
  (fake: Fake, config: Partial<SnowflakeClientConfig> = {}) =>
  <A, E>(effect: Effect.Effect<A, E, SqlClient.SqlClient>) =>
    effect.pipe(
      Effect.provide(
        SnowflakeClient.layerWithDriver({ ...options, ...config }).pipe(
          Layer.provide(fake.layer)
        )
      )
    );

const setup = (config: Partial<SnowflakeClientConfig> = {}) => {
  const fake = fakeDriver();
  const state = simulate(fake);

  return { fake, provide: provideClient(fake, config), state };
};

const run = (
  state: State,
  labels: readonly string[],
  extra: Partial<SnowflakeMigrator.SnowflakeMigratorOptions> = {}
) => SnowflakeMigrator.run({ loader: record(state, labels), ...extra });

const holder = (state: State) => state.lock[0]?.owner ?? null;

const statementsFor = (migrations: string, lock: string) => ({
  claim: `UPDATE ${lock} SET "OWNER" = ?, "ACQUIRED_AT" = CURRENT_TIMESTAMP(), "EXPIRES_AT" = DATEADD(SECOND, ?, CURRENT_TIMESTAMP()) WHERE "ID" = 1 AND ("OWNER" IS NULL OR "EXPIRES_AT" <= CURRENT_TIMESTAMP())`,
  createLock: `CREATE TABLE IF NOT EXISTS ${lock} AS SELECT 1::NUMBER(38,0) AS "ID", NULL::VARCHAR AS "OWNER", NULL::TIMESTAMP_LTZ AS "ACQUIRED_AT", NULL::TIMESTAMP_LTZ AS "EXPIRES_AT"`,
  createMigrations: `CREATE TABLE IF NOT EXISTS ${migrations} ("MIGRATION_ID" NUMBER(38,0) NOT NULL, "CREATED_AT" TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(), "NAME" VARCHAR NOT NULL, PRIMARY KEY ("MIGRATION_ID"))`,
  extend: `UPDATE ${lock} SET "EXPIRES_AT" = DATEADD(SECOND, ?, CURRENT_TIMESTAMP()) WHERE "ID" = 1 AND "OWNER" = ? AND "EXPIRES_AT" > CURRENT_TIMESTAMP()`,
  insert: `INSERT INTO ${migrations} ("MIGRATION_ID", "NAME") VALUES (?, ?)`,
  latest: `SELECT TO_VARCHAR("MIGRATION_ID") AS "MIGRATION_ID", "NAME", TO_VARCHAR(DATE_PART(EPOCH_MILLISECOND, "CREATED_AT")) AS "CREATED_AT" FROM ${migrations} AS "LEDGER" ORDER BY "LEDGER"."MIGRATION_ID" DESC LIMIT 1`,
  owners: `SELECT TO_VARCHAR("ID") AS "ID", IFF("EXPIRES_AT" > CURRENT_TIMESTAMP(), "OWNER", NULL) AS "OWNER" FROM ${lock}`,
  release: `UPDATE ${lock} SET "OWNER" = NULL, "ACQUIRED_AT" = NULL, "EXPIRES_AT" = NULL WHERE "ID" = 1 AND "OWNER" = ?`,
});

const sqlText = statementsFor(M, L);

/** The full statement sequence of a run applying `labels` from scratch. */
const fullRun = (
  labels: readonly string[],
  sql: ReturnType<typeof statementsFor> = sqlText
) => [
  sql.createMigrations,
  sql.createLock,
  sql.claim,
  sql.owners,
  sql.latest,
  ...labels.flatMap((label) => [
    sql.extend,
    sql.owners,
    `SELECT 'migration ${label}'`,
    sql.insert,
  ]),
  ...(labels.length > 0 ? [sql.extend, sql.owners] : []),
  sql.release,
];

/** Log lines from the migrator (the client may warn about the threadpool). */
const migratorLines = (logs: ReturnType<typeof captureLogs>) =>
  logs.lines.filter((line) => !line.text.includes("UV_THREADPOOL_SIZE"));

/** Run one migration whose module is loaded by `load`. */
const loadOne = (load: Migrator.ResolvedMigration[2]) =>
  Effect.gen(function* loadOneMigration() {
    const { provide, state } = setup();

    const exit = yield* SnowflakeMigrator.run({
      loader: Effect.succeed([[1, "only", load]]),
    }).pipe(provide, Effect.exit);

    return { exit, state };
  });

const expectMigrationError = (
  error: SnowflakeMigrator.MigrationError | SqlError,
  kind: SnowflakeMigrator.MigrationError["kind"]
) => {
  expect(error).toBeInstanceOf(SnowflakeMigrator.MigrationError);

  if (error instanceof SnowflakeMigrator.MigrationError) {
    expect(error.kind).toBe(kind);
  }

  return error;
};

describe("SnowflakeMigrator", () => {
  it.effect(
    "applies every migration in order on a fresh database and records each",
    () =>
      Effect.gen(function* fresh() {
        const { provide, state } = setup();

        const applied = yield* run(state, ["a", "b", "c"]).pipe(provide);

        expect(applied).toStrictEqual([
          [1, "a"],
          [2, "b"],
          [3, "c"],
        ]);
        expect(state.ran).toStrictEqual(["a", "b", "c"]);
        expect(
          state.migrations.map(({ id, name }) => [id, name])
        ).toStrictEqual([
          [1, "a"],
          [2, "b"],
          [3, "c"],
        ]);
        expect(state.statements).toStrictEqual(fullRun(["a", "b", "c"]));
        expect(holder(state)).toBeNull();
      })
  );

  it.effect("sends exactly these statements with these binds", () =>
    Effect.gen(function* exact() {
      const { fake, provide, state } = setup();

      yield* run(state, ["a"], { lockTtl: "90 seconds" }).pipe(provide);

      const owner = fake.bound[0]?.getChildAt(0)?.get(0);
      expect(owner).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u
      );

      // Claim, extend, migration insert, final extend, release: in that order.
      expect(
        fake.bound.map((table) =>
          Array.from({ length: table.numCols }, (_, index) =>
            table.getChildAt(index)?.get(0)
          )
        )
      ).toStrictEqual([
        [owner, 90n],
        [90n, owner],
        [1n, "a"],
        [90n, owner],
        [owner],
      ]);
    })
  );

  it.effect(
    "claims the lock and reads the latest migration in one transaction",
    () =>
      Effect.gen(function* transaction() {
        const { fake, provide, state } = setup();

        yield* run(state, ["a"]).pipe(provide);

        const claimed = fake.connections.find((connection) =>
          connection.sql.includes(sqlText.claim)
        );

        const sql = claimed?.sql ?? [];
        const start = sql.indexOf(sqlText.claim);

        expect(sql.slice(start, start + 3)).toStrictEqual([
          sqlText.claim,
          sqlText.owners,
          sqlText.latest,
        ]);

        const events = fake.events.filter((event) =>
          event.startsWith(`${claimed?.id}:`)
        );

        const begin = events.indexOf(`${claimed?.id}:autocommit:false`);

        expect(begin).toBeGreaterThanOrEqual(0);
        expect(events.indexOf(`${claimed?.id}:commit`)).toBeGreaterThan(begin);
      })
  );

  it.effect("rejects an enclosing transaction before sending any SQL", () =>
    Effect.gen(function* enclosingTransaction() {
      const { fake, provide, state } = setup();
      const write = "INSERT INTO caller_table VALUES (1)";
      fake.results.set(write, status());

      const error = yield* Effect.gen(function* transact() {
        const sql = yield* SqlClient.SqlClient;

        yield* sql.withTransaction(
          Effect.gen(function* writeThenMigrate() {
            yield* sql.unsafe(write);
            expect(fake.connections[0]?.transaction).toBe("txn-1");
            yield* run(state, ["a"]);
          })
        );
      }).pipe(provide, Effect.flip);

      expectMigrationError(error, "BadState");
      expect(error.message).toContain("withTransaction");
      expect(fake.connections.flatMap((connection) => connection.sql)).toEqual([
        "SELECT CURRENT_SESSION()",
        write,
      ]);
      expect(fake.events).toContain("1:rollback");
      expect(fake.events).not.toContain("1:commit");
      expect(fake.connections[0]?.transaction).toBeNull();
    })
  );

  it.effect("applies nothing on a second run", () =>
    Effect.gen(function* again() {
      const { provide, state } = setup();

      yield* run(state, ["a", "b"]).pipe(provide);
      const second = yield* run(state, ["a", "b"]).pipe(provide);

      expect(second).toStrictEqual([]);
      expect(state.ran).toStrictEqual(["a", "b"]);
      expect(state.migrations).toHaveLength(2);
      expect(holder(state)).toBeNull();
    })
  );

  it.effect("continues after the concurrent create success notice", () =>
    Effect.gen(function* createRace() {
      for (const exposeRawCause of [false, true]) {
        const { fake, provide, state } = setup({ exposeRawCause });
        state.lockCreated = true;
        state.lock.push({ expiresAt: null, owner: null });

        for (const statement of [
          sqlText.createMigrations,
          sqlText.createLock,
        ]) {
          fake.fail(`query:${statement}`, adbcError({ vendorCode: 90_015 }));
        }

        expect(yield* run(state, ["a"]).pipe(provide)).toEqual([[1, "a"]]);
        expect(holder(state)).toBeNull();
      }
    })
  );

  it.effect("does not suppress other lock table creation failures", () =>
    Effect.gen(function* deniedCreate() {
      const { fake, provide, state } = setup();
      fake.fail(
        `query:${sqlText.createLock}`,
        adbcError({ sqlState: "42501" })
      );

      const error = yield* run(state, ["a"]).pipe(provide, Effect.flip);

      expect(error).toBeInstanceOf(SqlError);
      expect(state.ran).toEqual([]);
    })
  );

  it.effect("refuses a pre-existing lock table with no singleton row", () =>
    Effect.gen(function* emptyLock() {
      const { provide, state } = setup();
      state.lockCreated = true;

      const error = yield* run(state, ["a"]).pipe(provide, Effect.flip);

      expectMigrationError(error, "BadState");
      expect(state.ran).toEqual([]);
    })
  );

  it.effect("applies only migrations newer than the latest recorded one", () =>
    Effect.gen(function* newer() {
      const { provide, state } = setup();
      state.migrations.push({
        createdAt: "1767225600000",
        id: 2,
        name: "b",
      });

      const applied = yield* run(state, ["a", "b", "c", "d"]).pipe(provide);

      expect(applied).toStrictEqual([
        [3, "c"],
        [4, "d"],
      ]);
      expect(state.ran).toStrictEqual(["c", "d"]);
      expect(state.migrations.map(({ id }) => id)).toStrictEqual([2, 3, 4]);
    })
  );

  it.effect("fails with Duplicates before taking the lock", () =>
    Effect.gen(function* duplicates() {
      const { provide, state } = setup();

      const error = yield* SnowflakeMigrator.run({
        loader: Effect.succeed([
          [1, "a", Effect.succeed(step(state, "a"))],
          [1, "b", Effect.succeed(step(state, "b"))],
        ]),
      }).pipe(provide, Effect.flip);

      expectMigrationError(error, "Duplicates");
      expect(state.statements).toStrictEqual([
        sqlText.createMigrations,
        sqlText.createLock,
      ]);
      expect(state.ran).toStrictEqual([]);
    })
  );

  it.effect(
    "records the migrations before a failing one, not it, and releases the lock",
    () =>
      Effect.gen(function* failing() {
        const { provide, state } = setup();

        const error = yield* SnowflakeMigrator.run({
          loader: SnowflakeMigrator.fromRecord({
            "1_a": step(state, "a"),
            "2_b": Effect.andThen(step(state, "b"), Effect.fail("boom")),
            "3_c": step(state, "c"),
          }),
        }).pipe(provide, Effect.flip);

        expectMigrationError(error, "Failed");
        expect(error.message).toBe('Migration "2_b" failed');
        expect(error.cause).toBe("boom");
        expect(state.ran).toStrictEqual(["a", "b"]);
        expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
        expect(state.statements.at(-1)).toBe(sqlText.release);
        expect(holder(state)).toBeNull();
      })
  );

  it.effect("keeps a failing statement's SqlError as the sanitized cause", () =>
    Effect.gen(function* failingStatement() {
      const { fake, provide, state } = setup();
      fake.fail("query:SELECT 'migration b'", adbcError());

      const error = yield* run(state, ["a", "b"]).pipe(provide, Effect.flip);

      expectMigrationError(error, "Failed");
      expect(error.cause).toBeInstanceOf(SqlError);

      if (error.cause instanceof SqlError) {
        expectSanitized(error.cause);
      }

      expect(inspect(error, { depth: Number.POSITIVE_INFINITY })).not.toContain(
        secret
      );
      expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
    })
  );

  it.effect("passes a failing bookkeeping statement's SqlError through", () =>
    Effect.gen(function* bookkeeping() {
      const { fake, provide, state } = setup();
      fake.fail(`query:${sqlText.insert}`, adbcError(), 1);

      const error = yield* run(state, ["a", "b", "c"]).pipe(
        provide,
        Effect.flip
      );

      expect(error).toBeInstanceOf(SqlError);

      if (error instanceof SqlError) {
        expectSanitized(error);
      }

      expect(state.ran).toStrictEqual(["a", "b"]);
      expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
      expect(holder(state)).toBeNull();
    })
  );

  describe("loading", () => {
    it.effect(
      "reports a defect while importing as ImportError, cause kept",
      () =>
        Effect.gen(function* defect() {
          const { exit, state } = yield* loadOne(Effect.die(new Error(secret)));
          const error = yield* Effect.flip(exit);

          expectMigrationError(error, "ImportError");
          expect(error.message).toBe('Could not import migration "1_only"');
          expect(error.cause).toStrictEqual(new Error(secret));
          expect(state.migrations).toStrictEqual([]);
          expect(state.statements.at(-1)).toBe(sqlText.release);
          expect(holder(state)).toBeNull();
        })
    );

    it.effect("reports a module without a default export", () =>
      Effect.gen(function* missing() {
        const { exit } = yield* loadOne(Effect.succeed({ other: Effect.void }));
        const error = yield* Effect.flip(exit);

        expectMigrationError(error, "ImportError");
        expect(error.message).toBe(
          'Default export not found for migration "1_only"'
        );
      })
    );

    it.effect("reports a default export that is not an Effect", () =>
      Effect.gen(function* notEffect() {
        for (const module of [
          { default: 42 },
          // A nullish `default.default` falls back to `default` itself.
          { default: { default: null } },
        ]) {
          const { exit } = yield* loadOne(Effect.succeed(module));
          const error = yield* Effect.flip(exit);

          expectMigrationError(error, "ImportError");
          expect(error.message).toBe(
            'Default export was not an Effect for migration "1_only"'
          );
        }
      })
    );

    it.effect("runs `default` and `default.default` exports", () =>
      Effect.gen(function* exports() {
        const { provide, state } = setup();

        const applied = yield* SnowflakeMigrator.run({
          loader: Effect.succeed([
            [1, "plain", Effect.succeed({ default: step(state, "plain") })],
            [
              2,
              "nested",
              Effect.succeed({ default: { default: step(state, "nested") } }),
            ],
          ]),
        }).pipe(provide);

        expect(applied).toStrictEqual([
          [1, "plain"],
          [2, "nested"],
        ]);
        expect(state.ran).toStrictEqual(["plain", "nested"]);
      })
    );

    it.effect("loads with fromGlob and fromBabelGlob", () =>
      Effect.gen(function* globs() {
        const { provide, state } = setup();

        const glob = yield* SnowflakeMigrator.run({
          loader: SnowflakeMigrator.fromGlob({
            "./migrations/1_first.mjs": () =>
              Promise.resolve({ default: step(state, "first") }),
            "./migrations/2_second.ts": () =>
              Promise.resolve({ default: step(state, "second") }),
            "./migrations/README.md": () => Promise.resolve({}),
          }),
        }).pipe(provide);

        const babel = yield* SnowflakeMigrator.run({
          loader: SnowflakeMigrator.fromBabelGlob({
            _3_thirdTs: { default: step(state, "third") },
          }),
        }).pipe(provide);

        expect(glob).toStrictEqual([
          [1, "first"],
          [2, "second"],
        ]);
        expect(babel).toStrictEqual([[3, "third"]]);
        expect(state.ran).toStrictEqual(["first", "second", "third"]);
      })
    );

    it("re-exports upstream's loaders and error class", () => {
      expect(SnowflakeMigrator.MigrationError).toBe(Migrator.MigrationError);
      expect(SnowflakeMigrator.fromRecord).toBe(Migrator.fromRecord);
      expect(SnowflakeMigrator.fromFileSystem).toBe(
        MigratorFileSystem.fromFileSystem
      );
      expect(Object.keys(SnowflakeMigrator)).not.toContain("make");
    });
  });

  describe("lock", () => {
    it.effect(
      "fails with Locked while another runner holds it, untouched",
      () =>
        Effect.gen(function* held() {
          const { provide, state } = setup();
          state.lock.push({ expiresAt: state.now + 60, owner: "other" });

          const error = yield* run(state, ["a"]).pipe(provide, Effect.flip);

          expectMigrationError(error, "Locked");
          expect(error.message).toBe(
            "Another migrator holds the migrations lock"
          );
          expect(state.ran).toStrictEqual([]);
          expect(state.migrations).toStrictEqual([]);
          expect(state.lock).toStrictEqual([
            { expiresAt: state.now + 60, owner: "other" },
          ]);
          // The release only ever names this runner's token.
          expect(state.statements.at(-1)).toBe(sqlText.release);
        })
    );

    it.effect("takes over an expired lock", () =>
      Effect.gen(function* expired() {
        const { provide, state } = setup();
        state.lock.push({ expiresAt: state.now, owner: "crashed" });

        const applied = yield* run(state, ["a"]).pipe(provide);

        expect(applied).toStrictEqual([[1, "a"]]);
        expect(state.lock).toStrictEqual([{ expiresAt: null, owner: null }]);
      })
    );

    it.effect("lets exactly one of two concurrent runners apply", () =>
      Effect.gen(function* concurrent() {
        const { provide, state } = setup();
        const started = yield* Deferred.make<boolean>();
        const finish = yield* Deferred.make<boolean>();

        const loader = SnowflakeMigrator.fromRecord({
          "1_a": step(state, "a").pipe(
            Effect.andThen(Deferred.succeed(started, true)),
            Effect.andThen(Deferred.await(finish))
          ),
          "2_b": step(state, "b"),
        });

        const first = yield* SnowflakeMigrator.run({ loader }).pipe(
          provide,
          Effect.forkChild
        );

        yield* Deferred.await(started);
        const winner = holder(state);

        const second = yield* SnowflakeMigrator.run({ loader }).pipe(
          provide,
          Effect.flip
        );

        expectMigrationError(second, "Locked");
        expect(holder(state)).toBe(winner);

        yield* Deferred.succeed(finish, true);

        expect(yield* Fiber.join(first)).toStrictEqual([
          [1, "a"],
          [2, "b"],
        ]);
        expect(state.ran).toStrictEqual(["a", "b"]);
        expect(state.migrations.map(({ id }) => id)).toStrictEqual([1, 2]);
        expect(holder(state)).toBeNull();
      })
    );

    it.effect("releases the lock when the run is interrupted", () =>
      Effect.gen(function* interrupted() {
        const { provide, state } = setup();
        const started = yield* Deferred.make<boolean>();

        const fiber = yield* SnowflakeMigrator.run({
          loader: SnowflakeMigrator.fromRecord({
            "1_a": step(state, "a").pipe(
              Effect.andThen(Deferred.succeed(started, true)),
              Effect.andThen(Effect.never)
            ),
          }),
        }).pipe(provide, Effect.forkChild);

        yield* Deferred.await(started);
        expect(holder(state)).not.toBeNull();

        yield* Fiber.interrupt(fiber);

        expect(state.statements.at(-1)).toBe(sqlText.release);
        expect(holder(state)).toBeNull();
        expect(state.migrations).toStrictEqual([]);
      })
    );

    it.effect(
      "joins a held heartbeat before releasing the interrupted migration's lock",
      () => {
        const fake = fakeDriver({ seamCancel: "statement" });
        const state = simulate(fake);

        return Effect.gen(function* interruptHeartbeat() {
          const migrating = yield* Latch.make();
          const order: string[] = [];

          const observe: Statement.Transformer = (statement, _sql, fiber) => {
            const [text] = statement.compile();

            if (text === sqlText.extend && migrating.isOpen()) {
              order.push("heartbeat refresh");
              fiber.addObserver((exit) => {
                order.push(
                  Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
                    ? "heartbeat interrupted"
                    : "unexpected heartbeat exit"
                );
              });
            } else if (text === sqlText.release) {
              order.push("lock release");
            }

            return Effect.succeed(statement);
          };

          const migration = yield* SnowflakeMigrator.run({
            loader: SnowflakeMigrator.fromRecord({
              "1_a": Effect.andThen(migrating.open, Effect.never),
            }),
            lockTtl: "5 seconds",
          }).pipe(
            Effect.provideService(Statement.CurrentTransformer, observe),
            Effect.forkChild
          );

          // The foreground ownership check is over; the next extension is the heartbeat.
          yield* migrating.await;
          const beforeHeartbeat = state.statements.length;
          const refresh = fake.hold(`query:${sqlText.extend}`);
          yield* TestClock.adjust("1 second");
          yield* refresh.entered;
          const stopping = yield* Effect.forkChild(Fiber.interrupt(migration));
          yield* Effect.gen(function* whileHeld() {
            yield* until(
              () =>
                fake.started("cancel") ||
                fake.started(`query:${sqlText.release}`)
            );
            expect(order).toEqual(["heartbeat refresh"]);
            expect(fake.started("cancel")).toBe(true);
            expect(holder(state)).not.toBeNull();
            expect(stopping.pollUnsafe()).toBeUndefined();
          }).pipe(Effect.ensuring(refresh.release));

          yield* Fiber.join(stopping);
          const exit = yield* Fiber.await(migration);
          expect(
            Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
          ).toBe(true);
          // Leave the client open across several heartbeat periods to expose a surviving worker.
          yield* TestClock.adjust("5 seconds");
          expect(order).toEqual([
            "heartbeat refresh",
            "heartbeat interrupted",
            "lock release",
          ]);
          expect(state.statements.slice(beforeHeartbeat)).toEqual([
            sqlText.extend,
            sqlText.release,
          ]);
          expect(holder(state)).toBeNull();
          expect(state.migrations).toEqual([]);
        }).pipe(provideClient(fake, { maxConnections: 2 }));
      }
    );

    it.effect(
      "stops before the next migration when the lock was taken over",
      () =>
        Effect.gen(function* lost() {
          const { provide, state } = setup();

          const error = yield* SnowflakeMigrator.run({
            loader: SnowflakeMigrator.fromRecord({
              "1_a": step(state, "a").pipe(
                Effect.andThen(
                  Effect.sync(() => {
                    state.lock[0] = {
                      expiresAt: state.now + 60,
                      owner: "thief",
                    };
                  })
                )
              ),
              "2_b": step(state, "b"),
            }),
          }).pipe(provide, Effect.flip);

          expectMigrationError(error, "Locked");
          expect(error.message).toBe(
            "The migrations lock was lost to another migrator"
          );
          expect(state.ran).toStrictEqual(["a"]);
          expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
          expect(holder(state)).toBe("thief");
        })
    );

    it.effect("stops when its own lock expired, even if nobody took it", () =>
      Effect.gen(function* lapsed() {
        const { provide, state } = setup();

        const error = yield* SnowflakeMigrator.run({
          loader: SnowflakeMigrator.fromRecord({
            "1_a": step(state, "a").pipe(
              Effect.andThen(
                Effect.sync(() => {
                  state.now += 3600;
                })
              )
            ),
            "2_b": step(state, "b"),
          }),
        }).pipe(provide, Effect.flip);

        expectMigrationError(error, "Locked");
        expect(state.ran).toStrictEqual(["a"]);
      })
    );

    it.effect(
      "fails with Locked when the lock was taken during the last migration, which stays recorded",
      () =>
        Effect.gen(function* lostDuringLast() {
          const { provide, state } = setup();

          const error = yield* SnowflakeMigrator.run({
            loader: SnowflakeMigrator.fromRecord({
              "1_a": step(state, "a").pipe(
                Effect.andThen(
                  Effect.sync(() => {
                    state.lock[0] = {
                      expiresAt: state.now + 60,
                      owner: "thief",
                    };
                  })
                )
              ),
            }),
          }).pipe(provide, Effect.flip);

          expectMigrationError(error, "Locked");
          expect(state.ran).toStrictEqual(["a"]);
          expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
          expect(holder(state)).toBe("thief");
        })
    );

    it.effect(
      "can expire when a running migration holds the only connection",
      () =>
        Effect.gen(function* lapsedDuringLast() {
          const { fake, provide, state } = setup({ maxConnections: 1 });
          const statement = fake.hold("query:SELECT 'migration a'");

          const fiber = yield* run(state, ["a"], {
            lockTtl: "5 seconds",
          }).pipe(provide, Effect.forkChild);

          yield* Effect.gen(function* expireWhileBlocked() {
            yield* statement.entered;
            const expiresAt = state.lock[0]?.expiresAt;

            yield* TestClock.adjust("1 second");
            state.now += 6;
            yield* TestClock.adjust("5 seconds");

            expect(state.extends).toBe(1);
            expect(state.lock[0]?.expiresAt).toBe(expiresAt);
          }).pipe(Effect.ensuring(statement.release));

          const error = yield* Fiber.join(fiber).pipe(Effect.flip);
          expectMigrationError(error, "Locked");
          expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
        })
    );

    it.effect("fails with BadState when the lock table has two live rows", () =>
      Effect.gen(function* inconsistent() {
        const { fake, provide, state } = setup();
        // The claim takes the expired row, so this runner's row is one of two.
        state.lock.push(
          { expiresAt: state.now - 1, owner: "crashed" },
          { expiresAt: state.now + 60, owner: "other" }
        );

        const error = yield* run(state, ["a"]).pipe(provide, Effect.flip);

        expectMigrationError(error, "BadState");
        expect(error.message).toBe("The migrations lock table is inconsistent");
        expect(state.ran).toStrictEqual([]);
        // The claim is rolled back with the transaction.
        expect(fake.events).toContain("1:rollback");
      })
    );

    it.effect("extends the lock in the background while a migration runs", () =>
      Effect.gen(function* heartbeat() {
        const { provide, state } = setup();
        const started = yield* Deferred.make<boolean>();
        const finish = yield* Deferred.make<boolean>();

        const fiber = yield* SnowflakeMigrator.run({
          loader: SnowflakeMigrator.fromRecord({
            "1_a": step(state, "a").pipe(
              Effect.andThen(Deferred.succeed(started, true)),
              Effect.andThen(Deferred.await(finish))
            ),
          }),
          lockTtl: "50 seconds",
        }).pipe(provide, Effect.forkChild);

        yield* Deferred.await(started);
        // One extension before the migration.
        expect(state.extends).toBe(1);
        const before = state.lock[0]?.expiresAt;

        state.now += 10;
        yield* TestClock.adjust("10 seconds");
        yield* until(() => state.extends === 2);

        expect(state.lock[0]?.expiresAt).toBe((before ?? 0) + 10);

        yield* Deferred.succeed(finish, true);
        yield* Fiber.join(fiber);

        expect(holder(state)).toBeNull();
      })
    );

    it.effect(
      "retries a failed background extension but stops after confirmed loss",
      () =>
        Effect.gen(function* heartbeatWarnings() {
          const { fake, provide, state } = setup();
          const logs = captureLogs();
          const started = yield* Deferred.make<boolean>();
          const finish = yield* Deferred.make<boolean>();

          const fiber = yield* SnowflakeMigrator.run({
            loader: SnowflakeMigrator.fromRecord({
              "1_a": step(state, "a").pipe(
                Effect.andThen(Deferred.succeed(started, true)),
                Effect.andThen(Deferred.await(finish))
              ),
            }),
            lockTtl: "5 seconds",
          }).pipe(provide, Effect.provide(logs.layer), Effect.forkChild);

          yield* Deferred.await(started);

          fake.fail(`query:${sqlText.extend}`, adbcError());
          yield* TestClock.adjust("1 second");
          yield* until(() =>
            logs.lines.some((line) =>
              line.text.includes(
                "Could not extend the Snowflake migrations lock"
              )
            )
          );

          state.lock[0] = { expiresAt: state.now + 60, owner: "thief" };
          yield* TestClock.adjust("1 second");
          yield* until(() =>
            logs.lines.some((line) =>
              line.text.includes("The Snowflake migrations lock was lost")
            )
          );

          const extensions = state.extends;
          yield* TestClock.adjust("2 seconds");
          expect(state.extends).toBe(extensions);
          expect(
            logs.lines.filter((line) =>
              line.text.includes("The Snowflake migrations lock was lost")
            )
          ).toHaveLength(1);

          yield* Deferred.succeed(finish, true);

          // The migration that was already running finishes and is recorded;
          // the run then fails because the lock is gone.
          const error = yield* Fiber.join(fiber).pipe(Effect.flip);

          expectMigrationError(error, "Locked");
          expect(state.ran).toStrictEqual(["a"]);
          expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
          expect(
            migratorLines(logs).every(
              (line) => line.level === "Warn" && !line.text.includes(secret)
            )
          ).toBe(true);
        })
    );

    it.effect("logs a failed release and keeps the result", () =>
      Effect.gen(function* releaseFails() {
        const { fake, provide, state } = setup();
        const logs = captureLogs();
        fake.fail(`query:${sqlText.release}`, adbcError());

        const applied = yield* run(state, ["a"]).pipe(
          provide,
          Effect.provide(logs.layer)
        );

        expect(applied).toStrictEqual([[1, "a"]]);
        expect(migratorLines(logs).map((line) => line.level)).toStrictEqual([
          "Warn",
        ]);
        expect(migratorLines(logs)[0]?.text).toContain(
          "Could not release the Snowflake migrations lock"
        );
      })
    );
  });

  describe("tables", () => {
    it.effect("upper-cases and quotes a schema-qualified table", () =>
      Effect.gen(function* qualified() {
        const { provide, state } = setup();

        yield* run(state, ["a"], { table: "ops.schema_Migrations" }).pipe(
          provide
        );

        expect(state.statements).toStrictEqual(
          fullRun(
            ["a"],
            statementsFor(
              '"OPS"."SCHEMA_MIGRATIONS"',
              '"OPS"."SCHEMA_MIGRATIONS_LOCK"'
            )
          )
        );
      })
    );

    it.effect("accepts database.schema.table", () =>
      Effect.gen(function* threeParts() {
        const { provide, state } = setup();

        yield* run(state, [], { table: "db.ops.m$1" }).pipe(provide);

        expect(state.statements[0]).toBe(
          statementsFor('"DB"."OPS"."M$1"', "").createMigrations
        );
        expect(state.statements[1]).toBe(
          statementsFor("", '"DB"."OPS"."M$1_LOCK"').createLock
        );
      })
    );

    it.effect("rejects a table name that is not an unquoted identifier", () =>
      Effect.gen(function* invalid() {
        for (const table of [
          'x"; DROP TABLE y; --',
          "a.b.c.d",
          "1st",
          "",
          "a..b",
          "a".repeat(251),
        ]) {
          const { provide, state } = setup();

          const error = yield* run(state, ["a"], { table }).pipe(
            provide,
            Effect.flip
          );

          expectMigrationError(error, "BadState");
          expect(error.message).not.toContain(table || "\u0000");
          expect(state.statements).toStrictEqual([]);
        }
      })
    );

    it.effect("rounds lockTtl up to whole seconds", () =>
      Effect.gen(function* roundsUp() {
        const { fake, provide, state } = setup();

        yield* run(state, [], { lockTtl: "1500 millis" }).pipe(provide);

        expect(fake.bound[0]?.getChildAt(1)?.get(0)).toBe(2n);
      })
    );

    it.effect("rejects a lockTtl that is not positive or is infinite", () =>
      Effect.gen(function* ttl() {
        for (const lockTtl of [
          "0 seconds",
          -1000,
          Number.POSITIVE_INFINITY,
        ] as const) {
          const { provide, state } = setup();

          const error = yield* run(state, ["a"], { lockTtl }).pipe(
            provide,
            Effect.flip
          );

          expectMigrationError(error, "BadState");
          expect(state.statements).toStrictEqual([]);
        }
      })
    );

    it.effect("sends the same SQL whatever the client's name transforms", () =>
      Effect.gen(function* transforms() {
        const { provide, state } = setup({
          transformQueryNames: (name) => name.toLowerCase(),
          transformResultNames: (name) => name.toLowerCase(),
        });

        state.migrations.push({
          createdAt: "1767225600000",
          id: 1,
          name: "a",
        });

        const applied = yield* run(state, ["a", "b"]).pipe(provide);

        expect(applied).toStrictEqual([[2, "b"]]);
        expect(state.statements).toStrictEqual(fullRun(["b"]));
      })
    );

    it.effect("fails with BadState for an unreadable recorded row", () =>
      Effect.gen(function* unreadable() {
        for (const row of [
          { createdAt: "1767225600000", id: Number.NaN, name: "x" },
          { createdAt: "2026-01-01 00:00:00", id: 1, name: "x" },
          { createdAt: "8640000000000001", id: 1, name: "x" },
          { createdAt: "1767225600000", id: 2 ** 60, name: "x" },
          { createdAt: "1767225600000", id: 1, name: null },
        ]) {
          const { provide, state } = setup();
          state.migrations.push(row);

          const error = yield* run(state, ["a"]).pipe(provide, Effect.flip);

          expectMigrationError(error, "BadState");
          expect(holder(state)).toBeNull();
        }
      })
    );
  });

  describe("latestMigration", () => {
    it.effect("decodes epoch milliseconds into the exact instant", () =>
      Effect.gen(function* latest() {
        const { provide, state } = setup();
        state.migrations.push(
          { createdAt: "1795770123456", id: 7, name: "seven" },
          { createdAt: "1795651200000", id: 3, name: "three" }
        );

        const migration =
          yield* SnowflakeMigrator.latestMigration().pipe(provide);

        expect(Option.getOrThrow(migration)).toStrictEqual({
          createdAt: new Date("2026-11-27T09:02:03.456Z"),
          id: 7,
          name: "seven",
        });
        expect(state.statements).toStrictEqual([sqlText.latest]);
      })
    );

    it.effect("is None for an empty table and reads a custom table", () =>
      Effect.gen(function* empty() {
        const { provide, state } = setup();

        const migration = yield* SnowflakeMigrator.latestMigration({
          table: "ops.migrations",
        }).pipe(provide);

        expect(migration).toStrictEqual(Option.none());
        expect(state.statements).toStrictEqual([
          statementsFor('"OPS"."MIGRATIONS"', "").latest,
        ]);
      })
    );

    it.effect("rejects an invalid table name", () =>
      Effect.gen(function* invalid() {
        const { provide, state } = setup();

        const error = yield* SnowflakeMigrator.latestMigration({
          table: "a-b",
        }).pipe(provide, Effect.flip);

        expectMigrationError(error, "BadState");
        expect(state.statements).toStrictEqual([]);
      })
    );
  });

  it.effect("runs the migrations when the layer is built", () =>
    Effect.gen(function* layer() {
      const { provide, state } = setup();

      yield* Effect.scoped(
        Layer.build(SnowflakeMigrator.layer({ loader: record(state, ["a"]) }))
      ).pipe(provide);

      expect(state.ran).toStrictEqual(["a"]);
      expect(state.migrations.map(({ id }) => id)).toStrictEqual([1]);
    })
  );

  it.effect(
    "warns that schemaDirectory is ignored once something applied",
    () =>
      Effect.gen(function* schema() {
        const { provide, state } = setup();
        const logs = captureLogs();

        yield* run(state, ["a"], { schemaDirectory: "migrations" }).pipe(
          provide,
          Effect.provide(logs.layer)
        );
        yield* run(state, ["a"], { schemaDirectory: "migrations" }).pipe(
          provide,
          Effect.provide(logs.layer)
        );

        expect(migratorLines(logs).map((line) => line.text)).toStrictEqual([
          expect.stringContaining(
            "Schema dumps are not supported on Snowflake"
          ),
        ]);
      })
  );
});
