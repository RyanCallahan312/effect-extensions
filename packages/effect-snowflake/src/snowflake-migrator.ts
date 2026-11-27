/**
 * Runs `effect/sql` migrations on Snowflake.
 *
 * Effect's generic `Migrator.make` does not work on Snowflake (unquoted
 * columns folded to upper case, a single transaction that DDL commits
 * implicitly, and no lock), so this module keeps upstream's loaders, models
 * and `MigrationError` and replaces only the runner. Migration files are
 * unchanged: `<id>_<name>` modules whose default export is an
 * `Effect<void, unknown, SqlClient>`.
 *
 * - **Tables.** `table` (default `effect_sql_migrations`) is read like an
 *   unquoted Snowflake identifier: each dot-separated part must match
 *   `[A-Za-z_][A-Za-z0-9_$]*` and is upper-cased, so the default table is
 *   `EFFECT_SQL_MIGRATIONS` and `ops.migrations` is `OPS.MIGRATIONS`. Columns
 *   are `MIGRATION_ID NUMBER(38,0)`, `CREATED_AT TIMESTAMP_LTZ` (default
 *   `CURRENT_TIMESTAMP()`) and `NAME VARCHAR`. A second table, `<table>_LOCK`,
 *   holds the advisory lock. Both are created with `CREATE TABLE IF NOT
 *   EXISTS`. Statements run through `sql.withoutTransforms()`, so the client's
 *   name transforms never apply.
 * - **No enclosing transaction.** Snowflake DDL commits implicitly, so each
 *   migration runs on its own and is recorded right after it succeeds. A
 *   failed migration leaves earlier ones recorded and is not recorded itself;
 *   any DDL it already ran is **not** rolled back.
 * - **Lock.** One lock row, claimed by a `MERGE` inside a transaction and read
 *   back on the same connection; it carries a random owner token and an
 *   expiry (`lockTtl`, default 5 minutes) that a background fiber extends while
 *   the run lasts and that is re-checked before every migration and after the
 *   last. A migration running when the lock is lost is not interrupted (its
 *   DDL has already committed in part): it finishes and is recorded, and the
 *   run then fails with `MigrationError` kind `Locked`. A run that
 *   finds the lock held fails with `MigrationError` kind `Locked` (upstream
 *   returns `[]` instead); retry it if another runner may be migrating. The
 *   lock is released when the run ends, however it ends; a crashed runner's
 *   lock expires. The lock relies on Snowflake serialising `MERGE`/`UPDATE`
 *   statements on a standard table until their transaction ends
 *   (https://docs.snowflake.com/en/sql-reference/transactions#label-txn-locking)
 *   and on a blocked `MERGE` then seeing the committed row; neither has been
 *   verified against a live account. The latest migration is read in the
 *   lock's transaction because another session may briefly miss committed
 *   rows under the default `READ_CONSISTENCY_MODE`
 *   (https://docs.snowflake.com/en/sql-reference/transactions#label-read-consistency-across-sessions).
 * - **Not supported:** `schemaDirectory` (no schema dump; a warning is logged).
 *
 * Requires only `SqlClient.SqlClient`, so it runs on any client whose
 * statements reach Snowflake (normally a `SnowflakeClient`).
 *
 * @since 0.4.0
 */
import { randomUUID } from "node:crypto";

import { Duration, Effect, Layer, Option, Predicate } from "effect";
import type { Scope } from "effect";
import { MigrationError } from "effect/sql/Migrator";
import type {
  Migration,
  MigratorOptions,
  ResolvedMigration,
} from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

/**
 * @since 0.4.0
 */
export {
  fromBabelGlob,
  fromGlob,
  fromRecord,
  MigrationError,
} from "effect/sql/Migrator";

/**
 * @since 0.4.0
 */
export type {
  Loader,
  Migration,
  MigratorOptions,
  ResolvedMigration,
} from "effect/sql/Migrator";

/**
 * @since 0.4.0
 */
export { fromFileSystem } from "effect/sql/MigratorFileSystem";

/**
 * Upstream `MigratorOptions` plus the lock's time to live.
 * @since 0.4.0
 */
export interface SnowflakeMigratorOptions<
  R = never,
> extends MigratorOptions<R> {
  /**
   * How long the lock stays valid without being extended (default 5 minutes;
   * positive and finite, rounded up to whole seconds). It is extended every
   * fifth of this while migrations run, so it only lapses when the runner
   * stops; a crashed runner blocks others for at most this long.
   */
  readonly lockTtl?: Duration.Input;
}

/** The default migrations table, as upstream. */
const defaultTable = "effect_sql_migrations";

const defaultLockTtl = Duration.minutes(5);

// Snowflake's rules for an unquoted identifier part; 250 leaves room for `_LOCK`
// within the 255-character limit.
const unquotedPart = /^[A-Za-z_][A-Za-z0-9_$]{0,249}$/u;

const integerText = /^-?[0-9]+$/u;

// What `TO_VARCHAR` with the format in `readLatest` produces: an ECMAScript
// date-time string with an explicit UTC offset, which `Date` parses exactly.
const createdAtText =
  /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}[+-][0-9]{2}:[0-9]{2}$/u;

interface Tables {
  readonly lock: string;
  readonly migrations: string;
}

interface OwnerRow {
  readonly OWNER: string | null;
}

interface MigrationRow {
  readonly CREATED_AT: string;
  readonly MIGRATION_ID: string;
  readonly NAME: string;
}

const badState = (message: string) =>
  new MigrationError({ kind: "BadState", message });

const lockHeld = new MigrationError({
  kind: "Locked",
  message: "Another migrator holds the migrations lock",
});

const lockLost = new MigrationError({
  kind: "Locked",
  message: "The migrations lock was lost to another migrator",
});

/** Upper-cased table names, or `undefined` when `table` is not unquoted-style. */
const resolveTables = (table: string): Tables | undefined => {
  const parts = table.split(".");

  if (parts.length > 3 || !parts.every((part) => unquotedPart.test(part))) {
    return;
  }

  const names = parts.map((part) => part.toUpperCase());

  return {
    lock: [...names.slice(0, -1), `${names.at(-1)}_LOCK`].join("."),
    migrations: names.join("."),
  };
};

const resolveLockTtl = (input: Duration.Input | undefined) => {
  const ttl = Option.getOrUndefined(
    Duration.fromInput(input ?? defaultLockTtl)
  );

  const seconds =
    ttl === undefined || !Duration.isFinite(ttl)
      ? Number.NaN
      : Math.ceil(Duration.toSeconds(ttl));

  return Number.isSafeInteger(seconds) && seconds >= 1 ? seconds : undefined;
};

const toMigration = (row: MigrationRow) => {
  const id = integerText.test(row.MIGRATION_ID)
    ? Number(row.MIGRATION_ID)
    : Number.NaN;

  const createdAt = new Date(
    createdAtText.test(row.CREATED_AT) ? row.CREATED_AT : Number.NaN
  );

  return Number.isSafeInteger(id) && !Number.isNaN(createdAt.getTime())
    ? Effect.succeed<Migration>({ createdAt, id, name: row.NAME })
    : Effect.fail(badState("The migrations table holds an unreadable row"));
};

/**
 * The highest recorded migration. Both values are read as text, so neither the
 * client's `typeMapping` nor the session time zone changes them.
 */
const readLatest = (sql: SqlClient.SqlClient, table: string) =>
  sql<MigrationRow>`SELECT TO_VARCHAR("MIGRATION_ID") AS "MIGRATION_ID", "NAME", TO_VARCHAR("CREATED_AT", 'YYYY-MM-DD"T"HH24:MI:SS.FF3TZH:TZM') AS "CREATED_AT" FROM ${sql(table)} ORDER BY "MIGRATION_ID" DESC LIMIT 1`.pipe(
    Effect.flatMap(([row]) =>
      row === undefined ? Effect.succeedNone : Effect.asSome(toMigration(row))
    )
  );

/** Every statement the runner sends; `sql` must not transform names. */
const makeStatements = (
  sql: SqlClient.SqlClient,
  tables: Tables,
  owner: string,
  ttlSeconds: number
) => {
  const migrations = sql(tables.migrations);
  const lock = sql(tables.lock);

  const liveOwners = sql<OwnerRow>`SELECT "OWNER" FROM ${lock} WHERE "EXPIRES_AT" > CURRENT_TIMESTAMP()`;

  // Held only when this runner's row is the one live row.
  const isHeld = (rows: readonly OwnerRow[]) =>
    rows.length === 1 && rows[0]?.OWNER === owner;

  const latest = readLatest(sql, tables.migrations);

  // Claims the lock row when it is free or expired, or creates it. Snowflake
  // serialises MERGE statements on a standard table, and the transaction
  // holds the table lock until the read below has run on the same session.
  const claim = sql`MERGE INTO ${lock} AS "TARGET" USING (SELECT 1 AS "ID") AS "SOURCE" ON "TARGET"."ID" = "SOURCE"."ID" WHEN MATCHED AND ("TARGET"."OWNER" IS NULL OR "TARGET"."EXPIRES_AT" <= CURRENT_TIMESTAMP()) THEN UPDATE SET "OWNER" = ${owner}, "ACQUIRED_AT" = CURRENT_TIMESTAMP(), "EXPIRES_AT" = DATEADD(SECOND, ${ttlSeconds}, CURRENT_TIMESTAMP()) WHEN NOT MATCHED THEN INSERT ("ID", "OWNER", "ACQUIRED_AT", "EXPIRES_AT") VALUES ("SOURCE"."ID", ${owner}, CURRENT_TIMESTAMP(), DATEADD(SECOND, ${ttlSeconds}, CURRENT_TIMESTAMP()))`;

  const acquire = Effect.gen(function* acquireLock() {
    yield* claim;

    const owners = yield* liveOwners;

    if (isHeld(owners)) {
      // Read on the session that saw the previous holder's release.
      return yield* latest;
    }

    return yield* owners.length === 1
      ? Effect.fail(lockHeld)
      : Effect.fail(badState("The migrations lock table is inconsistent"));
  }).pipe(sql.withTransaction);

  // Extends the expiry only while this runner still holds the lock.
  const refresh = Effect.gen(function* refreshLock() {
    yield* sql`UPDATE ${lock} SET "EXPIRES_AT" = DATEADD(SECOND, ${ttlSeconds}, CURRENT_TIMESTAMP()) WHERE "OWNER" = ${owner} AND "EXPIRES_AT" > CURRENT_TIMESTAMP()`;

    return isHeld(yield* liveOwners);
  }).pipe(sql.withTransaction);

  return {
    acquire,
    createLockTable: sql`CREATE TABLE IF NOT EXISTS ${lock} ("ID" NUMBER(38,0) NOT NULL, "OWNER" VARCHAR, "ACQUIRED_AT" TIMESTAMP_LTZ, "EXPIRES_AT" TIMESTAMP_LTZ)`,
    createMigrationsTable: sql`CREATE TABLE IF NOT EXISTS ${migrations} ("MIGRATION_ID" NUMBER(38,0) NOT NULL, "CREATED_AT" TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(), "NAME" VARCHAR NOT NULL, PRIMARY KEY ("MIGRATION_ID"))`,
    latest,
    record: (id: number, name: string) =>
      sql`INSERT INTO ${migrations} ("MIGRATION_ID", "NAME") VALUES (${id}, ${name})`,
    refresh,
    release: sql`UPDATE ${lock} SET "OWNER" = NULL, "ACQUIRED_AT" = NULL, "EXPIRES_AT" = NULL WHERE "OWNER" = ${owner}`,
  };
};

const importError = (id: number, name: string, message: string) =>
  new MigrationError({
    kind: "ImportError",
    message: `${message} for migration "${id}_${name}"`,
  });

/**
 * Upstream's module resolution: the loaded value itself, its `default`, or
 * `default.default`, which must be an Effect. A defect while importing is
 * kept as the cause, not in the message.
 */
const loadMigration = ([id, name, load]: ResolvedMigration) =>
  load.pipe(
    Effect.catchDefect((defect) =>
      Effect.fail(
        new MigrationError({
          cause: defect,
          kind: "ImportError",
          message: `Could not import migration "${id}_${name}"`,
        })
      )
    ),
    Effect.flatMap((loaded) => {
      if (Effect.isEffect(loaded)) {
        return Effect.succeed(loaded);
      }

      const exported = Predicate.hasProperty(loaded, "default")
        ? loaded.default
        : undefined;

      // Upstream treats any falsy `default` as missing.
      if (!Predicate.isTruthy(exported)) {
        return Effect.fail(importError(id, name, "Default export not found"));
      }

      const effect = Predicate.hasProperty(exported, "default")
        ? (exported.default ?? exported)
        : exported;

      return Effect.isEffect(effect)
        ? Effect.succeed(effect)
        : Effect.fail(
            importError(id, name, "Default export was not an Effect")
          );
    }),
    // SAFETY: a migration's default export is an Effect requiring at most
    // `SqlClient` (the loader contract, which upstream's runner assumes too).
    Effect.map(
      (effect) => effect as Effect.Effect<unknown, unknown, SqlClient.SqlClient>
    )
  );

const runner = <R>(
  options: SnowflakeMigratorOptions<R>
): Effect.Effect<
  readonly (readonly [id: number, name: string])[],
  MigrationError | SqlError,
  SqlClient.SqlClient | R | Scope.Scope
> =>
  Effect.gen(function* runMigrations() {
    const tables = resolveTables(options.table ?? defaultTable);

    if (tables === undefined) {
      return yield* badState(
        "The migrations table name is not a valid unquoted Snowflake identifier"
      );
    }

    const ttlSeconds = resolveLockTtl(options.lockTtl);

    if (ttlSeconds === undefined) {
      return yield* badState("lockTtl must be a positive, finite duration");
    }

    const sql = yield* SqlClient.SqlClient;

    const statements = makeStatements(
      sql.withoutTransforms(),
      tables,
      randomUUID(),
      ttlSeconds
    );

    yield* statements.createMigrationsTable;
    yield* statements.createLockTable;

    const current = yield* options.loader;

    if (new Set(current.map(([id]) => id)).size !== current.length) {
      return yield* new MigrationError({
        kind: "Duplicates",
        message: "Found duplicate migration id's",
      });
    }

    // Registered before claiming, so a claim whose outcome is unknown (a
    // failed COMMIT, an interruption) is released too; releasing a lock this
    // runner does not hold changes nothing.
    yield* Effect.addFinalizer(() =>
      statements.release.pipe(
        Effect.catch((error) =>
          Effect.logWarning(
            "Could not release the Snowflake migrations lock; it expires on its own",
            error
          )
        )
      )
    );

    const latest = yield* statements.acquire;

    yield* Effect.forkScoped(
      Effect.sleep(Duration.seconds(ttlSeconds / 5)).pipe(
        Effect.andThen(statements.refresh),
        Effect.flatMap((held) =>
          held
            ? Effect.void
            : Effect.logWarning("The Snowflake migrations lock was lost")
        ),
        Effect.catch((error) =>
          Effect.logWarning(
            "Could not extend the Snowflake migrations lock",
            error
          )
        ),
        Effect.forever
      )
    );

    const latestId = Option.match(latest, {
      onNone: () => 0,
      onSome: (migration) => migration.id,
    });

    const required: (readonly [
      id: number,
      name: string,
      effect: Effect.Effect<unknown, unknown, SqlClient.SqlClient>,
    ])[] = [];

    for (const resolved of current) {
      const [id, name] = resolved;

      if (id > latestId) {
        required.push([id, name, yield* loadMigration(resolved)]);
      }
    }

    const stillHeld = statements.refresh.pipe(
      Effect.flatMap((held) => (held ? Effect.void : Effect.fail(lockLost)))
    );

    yield* Effect.forEach(
      required,
      ([id, name, effect]) =>
        stillHeld.pipe(
          Effect.andThen(Effect.logDebug("Running migration")),
          Effect.andThen(
            Effect.mapError(
              effect,
              (error) =>
                new MigrationError({
                  cause: error,
                  kind: "Failed",
                  message: `Migration "${id}_${name}" failed`,
                })
            )
          ),
          Effect.andThen(statements.record(id, name)),
          Effect.annotateLogs("migration_id", String(id)),
          Effect.annotateLogs("migration_name", name),
          Effect.withSpan(`Migrator ${id}_${name}`)
        ),
      { discard: true }
    );

    // A migration running when the lock is lost is not interrupted: its DDL
    // has committed piecemeal, so it finishes and is recorded. The run still
    // fails, here or before the next migration, so a lost lock is never
    // reported as success.
    if (required.length > 0) {
      yield* stillHeld;
    }

    const [lastId, lastName] = required.at(-1) ?? [
      latestId,
      Option.getOrUndefined(latest)?.name,
    ];

    yield* lastName === undefined
      ? Effect.logDebug("Migrations complete")
      : Effect.logDebug("Migrations complete").pipe(
          Effect.annotateLogs("latest_migration_id", String(lastId)),
          Effect.annotateLogs("latest_migration_name", lastName)
        );

    if (options.schemaDirectory !== undefined && required.length > 0) {
      yield* Effect.logWarning(
        "Schema dumps are not supported on Snowflake; schemaDirectory is ignored"
      );
    }

    return required.map(([id, name]) => [id, name] as const);
  });

/**
 * Apply pending migrations and return the ids and names applied, in order.
 *
 * Fails with `MigrationError` `Locked` when another runner holds the lock or
 * this run loses it (migrations it finished stay recorded), `Duplicates` for repeated ids, `ImportError` when a migration cannot be
 * loaded, `Failed` (cause: the migration's error) when one fails, and
 * `BadState` for an invalid `table`/`lockTtl` or unreadable bookkeeping rows.
 * @since 0.4.0
 */
export const run = <R = never>(
  options: SnowflakeMigratorOptions<R>
): Effect.Effect<
  readonly (readonly [id: number, name: string])[],
  MigrationError | SqlError,
  SqlClient.SqlClient | R
> => Effect.scoped(runner(options));

/**
 * A layer that runs {@link run} when it is built and provides nothing.
 * @since 0.4.0
 */
export const layer = <R = never>(
  options: SnowflakeMigratorOptions<R>
): Layer.Layer<never, MigrationError | SqlError, SqlClient.SqlClient | R> =>
  Layer.effectDiscard(run(options));

/**
 * The most recently applied migration, read without taking the lock.
 * `createdAt` is the exact instant to the millisecond (the column is
 * `TIMESTAMP_LTZ`; it is read with its UTC offset, so the session time zone
 * does not matter). `None` when the table is empty; fails like the database
 * does when it does not exist.
 * @since 0.4.0
 */
export const latestMigration = (
  options: Pick<MigratorOptions, "table"> = {}
): Effect.Effect<
  Option.Option<Migration>,
  MigrationError | SqlError,
  SqlClient.SqlClient
> =>
  Effect.gen(function* latestRecorded() {
    const tables = resolveTables(options.table ?? defaultTable);

    if (tables === undefined) {
      return yield* badState(
        "The migrations table name is not a valid unquoted Snowflake identifier"
      );
    }

    const sql = yield* SqlClient.SqlClient;

    return yield* readLatest(sql.withoutTransforms(), tables.migrations);
  });
