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
 * - **No enclosing transaction.** A run inside this client's `withTransaction`
 *   fails with `MigrationError` kind `BadState` before sending any SQL.
 *   Snowflake DDL commits implicitly, so each migration runs on its own and
 *   is recorded right after it succeeds. A failed migration leaves earlier
 *   ones recorded and is not recorded itself; any DDL it already ran is
 *   **not** rolled back.
 * - **Lock.** The lock table is created with its singleton row; an `UPDATE`
 *   claims that row inside a transaction and reads it back on the same
 *   connection. The row carries a random owner token and an
 *   expiry (`lockTtl`, default 5 minutes) that a background fiber attempts
 *   to extend and that is re-checked before every migration and after the
 *   last. If renewal is delayed past expiry, another runner may start the
 *   same migration. A migration running when the lock is lost is not
 *   interrupted (its DDL may already have committed in part). If it succeeds,
 *   it stays recorded and the run fails with `MigrationError` kind `Locked`.
 *   A run that finds the lock held fails with `MigrationError` kind `Locked`
 *   (upstream returns `[]` instead); retry it if another runner may be migrating.
 *   The runner attempts to release the lock when the run ends; otherwise the
 *   lock expires. The lock relies on Snowflake serialising `UPDATE`
 *   statements on a standard table until their transaction ends
 *   (https://docs.snowflake.com/en/sql-reference/transactions#label-txn-locking)
 *   and on a blocked `UPDATE` then seeing the committed row. The latest
 *   migration is read in the lock's transaction because another session may
 *   briefly miss committed rows under the default `READ_CONSISTENCY_MODE`
 *   (https://docs.snowflake.com/en/sql-reference/transactions#label-read-consistency-across-sessions).
 * - **Not supported:** `schemaDirectory` (no schema dump; a warning is logged).
 *
 * Requires only `SqlClient.SqlClient`, so it runs on any client whose
 * statements reach Snowflake (normally a `SnowflakeClient`).
 *
 * @since 0.4.0
 */
import { Duration, Effect, Layer, Option, Predicate, Schema } from "effect";
import type { Scope } from "effect";
import { SecureRandom } from "effect/crypto";
import { MigrationError } from "effect/sql/Migrator";
import type {
  Migration,
  MigratorOptions,
  ResolvedMigration,
} from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import { SnowflakeOperation } from "./operations.ts";
import { fromNativeFailure } from "./snowflake-error.ts";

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
   * positive and finite, rounded up to whole seconds). The runner waits one
   * fifth of this between background renewal attempts. A live runner can
   * lose the lock if it cannot renew in time, for example if a migration
   * holds the only connection. Set this above the longest expected migration;
   * it does not guarantee exclusion after expiry.
   */
  readonly lockTtl?: Duration.Input;
}

/** The default migrations table, as upstream. */
const defaultTable = "effect_sql_migrations";

const defaultLockTtl = Duration.minutes(5);

// Snowflake's rules for an unquoted identifier part; 250 leaves room for `_LOCK`
// within the 255-character limit.
const unquotedPart = /^[A-Za-z_][A-Za-z0-9_$]{0,249}$/u;

interface Tables {
  readonly lock: string;
  readonly migrations: string;
}

const integerText = Schema.String.check(Schema.isPattern(/^-?[0-9]+$/u)).pipe(
  Schema.decodeTo(Schema.FiniteFromString),
  Schema.check(Schema.isInt())
);

const decodeMigration = Schema.decodeUnknownEffect(
  Schema.Struct({
    createdAt: integerText.pipe(Schema.decodeTo(Schema.DateFromMillis)),
    id: integerText,
    name: Schema.String,
  }).pipe(
    Schema.encodeKeys({
      createdAt: "CREATED_AT",
      id: "MIGRATION_ID",
      name: "NAME",
    })
  )
);

const decodeLock = Schema.decodeUnknownEffect(
  Schema.Tuple([
    Schema.Struct({
      ID: Schema.Literal("1"),
      OWNER: Schema.NullOr(Schema.String),
    }),
  ])
);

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

// When concurrent IF NOT EXISTS statements race, Snowflake can report
// "already exists, statement succeeded" as an ADBC error instead of a row.
const ignoreCreateRace = (error: SqlError) =>
  fromNativeFailure(error.reason.cause, SnowflakeOperation.Query).vendorCode ===
  90_015
    ? Effect.void
    : Effect.fail(error);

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

/**
 * The highest recorded migration. Both values are read as text, so neither the
 * client's `typeMapping` nor the session time zone changes them. Qualify the
 * numeric column in ORDER BY so the text alias cannot put 9 ahead of 10.
 */
const readLatest = (sql: SqlClient.SqlClient, table: string) =>
  sql`SELECT TO_VARCHAR("MIGRATION_ID") AS "MIGRATION_ID", "NAME", TO_VARCHAR(DATE_PART(EPOCH_MILLISECOND, "CREATED_AT")) AS "CREATED_AT" FROM ${sql(table)} AS "LEDGER" ORDER BY "LEDGER"."MIGRATION_ID" DESC LIMIT 1`.pipe(
    Effect.flatMap(([row]) =>
      row === undefined
        ? Effect.succeedNone
        : decodeMigration(row).pipe(
            Effect.asSome,
            Effect.mapError(() =>
              badState("The migrations table holds an unreadable row")
            )
          )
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

  const lockRow =
    sql`SELECT TO_VARCHAR("ID") AS "ID", IFF("EXPIRES_AT" > CURRENT_TIMESTAMP(), "OWNER", NULL) AS "OWNER" FROM ${lock}`.pipe(
      Effect.flatMap((rows) =>
        decodeLock(rows).pipe(
          Effect.map(([row]) => row),
          Effect.mapError(() =>
            badState("The migrations lock table is inconsistent")
          )
        )
      )
    );

  const latest = readLatest(sql, tables.migrations);

  // Claim only an existing row: concurrent MERGEs against an empty standard
  // table can both insert because Snowflake does not enforce its primary keys.
  const claim = sql`UPDATE ${lock} SET "OWNER" = ${owner}, "ACQUIRED_AT" = CURRENT_TIMESTAMP(), "EXPIRES_AT" = DATEADD(SECOND, ${ttlSeconds}, CURRENT_TIMESTAMP()) WHERE "ID" = 1 AND ("OWNER" IS NULL OR "EXPIRES_AT" <= CURRENT_TIMESTAMP())`;

  const acquire = Effect.gen(function* acquireLock() {
    yield* claim;

    if ((yield* lockRow).OWNER === owner) {
      // Read on the session that saw the previous holder's release.
      return yield* latest;
    }

    return yield* lockHeld;
  }).pipe(sql.withTransaction);

  // Extends the expiry only while this runner still holds the lock.
  const refresh = Effect.gen(function* refreshLock() {
    yield* sql`UPDATE ${lock} SET "EXPIRES_AT" = DATEADD(SECOND, ${ttlSeconds}, CURRENT_TIMESTAMP()) WHERE "ID" = 1 AND "OWNER" = ${owner} AND "EXPIRES_AT" > CURRENT_TIMESTAMP()`;

    return (yield* lockRow).OWNER === owner;
  }).pipe(sql.withTransaction);

  return {
    acquire,
    createLockTable: sql`CREATE TABLE IF NOT EXISTS ${lock} AS SELECT 1::NUMBER(38,0) AS "ID", NULL::VARCHAR AS "OWNER", NULL::TIMESTAMP_LTZ AS "ACQUIRED_AT", NULL::TIMESTAMP_LTZ AS "EXPIRES_AT"`,
    createMigrationsTable: sql`CREATE TABLE IF NOT EXISTS ${migrations} ("MIGRATION_ID" NUMBER(38,0) NOT NULL, "CREATED_AT" TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(), "NAME" VARCHAR NOT NULL, PRIMARY KEY ("MIGRATION_ID"))`,
    latest,
    record: (id: number, name: string) =>
      sql`INSERT INTO ${migrations} ("MIGRATION_ID", "NAME") VALUES (${id}, ${name})`,
    refresh,
    release: sql`UPDATE ${lock} SET "OWNER" = NULL, "ACQUIRED_AT" = NULL, "EXPIRES_AT" = NULL WHERE "ID" = 1 AND "OWNER" = ${owner}`,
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

    if (Option.isSome(yield* Effect.serviceOption(sql.transactionService))) {
      return yield* badState(
        "Snowflake migrations cannot run inside this client's withTransaction"
      );
    }

    const statements = makeStatements(
      sql.withoutTransforms(),
      tables,
      yield* SecureRandom.SecureRandom.use((random) => random.uuidV4()).pipe(
        Effect.provide(SecureRandom.layerWebCrypto)
      ),
      ttlSeconds
    );

    yield* statements.createMigrationsTable.pipe(
      Effect.catch(ignoreCreateRace)
    );
    yield* statements.createLockTable.pipe(Effect.catch(ignoreCreateRace));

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
        Effect.tap((held) =>
          held
            ? Effect.void
            : Effect.logWarning("The Snowflake migrations lock was lost")
        ),
        Effect.catch((error) =>
          Effect.logWarning(
            "Could not extend the Snowflake migrations lock",
            error
          ).pipe(Effect.as(true))
        ),
        Effect.repeat({ while: (held) => held })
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
 * this run loses it (migrations it finished stay recorded), `Duplicates` for
 * repeated ids, `ImportError` when a migration cannot be loaded, `Failed`
 * (cause: the migration's error) when one fails, and
 * `BadState` for an enclosing transaction on this client, an invalid
 * `table`/`lockTtl`, or unreadable bookkeeping rows.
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
