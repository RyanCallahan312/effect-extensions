/**
 * Snowflake migrations for Effect SQL. Adapted from the ADBC driver's
 * generic SqlClient migrator. Use a transaction-capable connector layer.
 *
 * Snowflake DDL commits independently. Retry a failed migration only after
 * checking its partial changes, and use replay-safe DDL where possible.
 * An expired lease can allow another runner to start while an earlier
 * migration is still executing. Only a current owner can record completion.
 * On an ambiguous recording error, inspect the ledger before retrying.
 */
import {
  Array as Arr,
  Duration,
  Effect,
  Layer,
  Option,
  Order,
  Predicate,
  Schema,
} from "effect";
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

import { withoutResultCodecs } from "./internal/values.ts";

export {
  fromBabelGlob,
  fromGlob,
  fromRecord,
  MigrationError,
} from "effect/sql/Migrator";

export type {
  Loader,
  Migration,
  MigratorOptions,
  ResolvedMigration,
} from "effect/sql/Migrator";

export { fromFileSystem } from "effect/sql/MigratorFileSystem";

/**
 * Upstream `MigratorOptions` plus the lock's time to live.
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

export type MigrationAuditEntry = Pick<Migration, "id" | "name">;

/** Results of comparing an existing ledger with a migration loader. */
export interface MigrationAudit {
  /** The watermark used by `run`, or null for an empty ledger. */
  readonly latestRecordedId: number | null;
  /** Unique loader entries with IDs greater than the watermark. */
  readonly pending: readonly MigrationAuditEntry[];
  /** Unique ledger entries that the loader no longer offers. */
  readonly missing: readonly MigrationAuditEntry[];
  /** Unique loader entries below the watermark that were never recorded. */
  readonly backfilled: readonly MigrationAuditEntry[];
  readonly renamed: readonly {
    readonly id: number;
    readonly recordedName: string;
    readonly loadedName: string;
  }[];
  /** An ID duplicated in either source appears here instead of the other lists. */
  readonly duplicates: readonly {
    readonly id: number;
    readonly source: "ledger" | "loader";
    readonly names: readonly string[];
  }[];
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

const migrationId = integerText.check(
  Schema.isGreaterThan(0),
  Schema.isLessThanOrEqualTo(Number.MAX_SAFE_INTEGER)
);

const identityFields = { id: migrationId, name: Schema.String };
const identityColumns = { id: "MIGRATION_ID", name: "NAME" } as const;

const decodeMigration = Schema.decodeUnknownEffect(
  Schema.Struct({
    ...identityFields,
    createdAt: integerText.pipe(Schema.decodeTo(Schema.DateFromMillis)),
  }).pipe(
    Schema.encodeKeys({
      ...identityColumns,
      createdAt: "CREATED_AT",
    })
  )
);

const decodeLedger = Schema.decodeUnknownEffect(
  Schema.Array(
    Schema.Struct(identityFields).pipe(Schema.encodeKeys(identityColumns))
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
  message: "The migrations lock expired or changed owners",
});

// Snowflake can report a concurrent CREATE IF NOT EXISTS as a statement
// error even though another runner has already created the table.
const ignoreCreateRace = (error: SqlError) => {
  const { cause } = error.reason;

  return Predicate.hasProperty(cause, "code") &&
    (cause.code === "090015" || cause.code === "90015")
    ? Effect.void
    : Effect.fail(error);
};

/** Upper-cased table names, or `undefined` when `table` is not unquoted-style. */
const resolveTables = (table: string): Tables | undefined => {
  if (!Predicate.isString(table)) {
    return;
  }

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

const migrationTables = (table: string | undefined) => {
  const tables = resolveTables(table ?? defaultTable);

  return tables === undefined
    ? Effect.fail(
        badState(
          "The migrations table name is not a valid unquoted Snowflake identifier"
        )
      )
    : Effect.succeed(tables);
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
 * Read the ID and epoch time as exact text. Order by the numeric source column
 * so the exported text alias cannot change which migration is newest.
 */
const readLatest = (sql: SqlClient.SqlClient, table: string) =>
  sql`SELECT TO_VARCHAR("MIGRATION_ID") AS "MIGRATION_ID", "NAME", TO_VARCHAR(DATE_PART(EPOCH_MILLISECOND, "CREATED_AT")) AS "CREATED_AT" FROM ${sql(table)} AS "LEDGER" ORDER BY "LEDGER"."MIGRATION_ID" DESC LIMIT 1`.pipe(
    withoutResultCodecs,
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

  const transaction = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(sql.withTransaction, withoutResultCodecs);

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
  }).pipe(transaction);

  // Extends the expiry only while this runner still holds the lock.
  const refresh = Effect.gen(function* refreshLock() {
    yield* sql`UPDATE ${lock} SET "EXPIRES_AT" = DATEADD(SECOND, ${ttlSeconds}, CURRENT_TIMESTAMP()) WHERE "ID" = 1 AND "OWNER" = ${owner} AND "EXPIRES_AT" > CURRENT_TIMESTAMP()`;

    return (yield* lockRow).OWNER === owner;
  });

  const refreshLease = refresh.pipe(transaction);

  const record = (id: number, name: string) =>
    Effect.gen(function* recordMigration() {
      if (!(yield* refresh)) {
        return yield* lockLost;
      }

      // Hold the lock-row write through the ledger insert and commit.
      yield* sql`INSERT INTO ${migrations} ("MIGRATION_ID", "NAME") VALUES (${id}, ${name})`;
    }).pipe(transaction);

  return {
    acquire,
    createLockTable:
      sql`CREATE TABLE IF NOT EXISTS ${lock} AS SELECT 1::NUMBER(38,0) AS "ID", NULL::VARCHAR AS "OWNER", NULL::TIMESTAMP_LTZ AS "ACQUIRED_AT", NULL::TIMESTAMP_LTZ AS "EXPIRES_AT"`.pipe(
        withoutResultCodecs
      ),
    createMigrationsTable:
      sql`CREATE TABLE IF NOT EXISTS ${migrations} ("MIGRATION_ID" NUMBER(38,0) NOT NULL, "CREATED_AT" TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(), "NAME" VARCHAR NOT NULL, PRIMARY KEY ("MIGRATION_ID"))`.pipe(
        withoutResultCodecs
      ),
    record,
    refresh: refreshLease,
    release:
      sql`UPDATE ${lock} SET "OWNER" = NULL, "ACQUIRED_AT" = NULL, "EXPIRES_AT" = NULL WHERE "ID" = 1 AND "OWNER" = ${owner}`.pipe(
        transaction
      ),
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

const validateMetadata = (entries: readonly ResolvedMigration[]) => {
  if (!Array.isArray(entries)) {
    return Effect.fail(badState("Migration loader must return an array"));
  }

  for (const entry of entries) {
    if (
      !Array.isArray(entry) ||
      !Number.isSafeInteger(entry[0]) ||
      entry[0] <= 0 ||
      !Predicate.isString(entry[1]) ||
      !Effect.isEffect(entry[2])
    ) {
      return Effect.fail(
        badState(
          "Migration metadata requires a positive safe integer ID, string name and loader effect"
        )
      );
    }
  }

  return Effect.void;
};

const runner = <R>(
  options: SnowflakeMigratorOptions<R>
): Effect.Effect<
  readonly (readonly [id: number, name: string])[],
  MigrationError | SqlError,
  SqlClient.SqlClient | R | Scope.Scope
> =>
  Effect.gen(function* runMigrations() {
    const tables = yield* migrationTables(options.table);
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

    const current = yield* options.loader;
    yield* validateMetadata(current);

    if (new Set(current.map(([id]) => id)).size !== current.length) {
      return yield* new MigrationError({
        kind: "Duplicates",
        message: "Found duplicate migration ids",
      });
    }

    // Verify the client can reserve a session before performing any DDL.
    yield* Effect.scoped(sql.reserve);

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

    for (const resolved of Arr.sortWith(current, ([id]) => id, Order.Number)) {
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
          Effect.withSpan("Snowflake.Migrator.apply", {
            attributes: { "snowflake.migration.id": id },
          })
        ),
      { discard: true }
    );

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
 * this run loses it, `Duplicates` for repeated ids, `ImportError` when a migration cannot be loaded, `Failed`
 * (cause: the migration's error) when one fails, and
 * `BadState` for invalid ids, an enclosing transaction on this client, an invalid
 * `table`/`lockTtl`, or unreadable bookkeeping rows.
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
 */
export const layer = <R = never>(
  options: SnowflakeMigratorOptions<R>
): Layer.Layer<never, MigrationError | SqlError, SqlClient.SqlClient | R> =>
  Layer.effectDiscard(run(options));

/**
 * The most recently applied migration, read without taking the lock.
 * `createdAt` is the exact instant to the millisecond (the column is
 * `TIMESTAMP_LTZ`, read as epoch milliseconds). Returns `None` for an empty
 * table and propagates the database error if the table is missing.
 */
export const latestMigration = (
  options: Pick<MigratorOptions, "table"> = {}
): Effect.Effect<
  Option.Option<Migration>,
  MigrationError | SqlError,
  SqlClient.SqlClient
> =>
  Effect.gen(function* latestRecorded() {
    const tables = yield* migrationTables(options.table);
    const sql = yield* SqlClient.SqlClient;

    return yield* readLatest(sql.withoutTransforms(), tables.migrations);
  });

const groupById = (entries: readonly MigrationAuditEntry[]) => {
  const grouped = new Map<number, MigrationAuditEntry[]>();

  for (const entry of entries) {
    const group = grouped.get(entry.id);

    if (group === undefined) {
      grouped.set(entry.id, [entry]);
    } else {
      group.push(entry);
    }
  }

  return grouped;
};

const compareMigrations = (
  recorded: readonly MigrationAuditEntry[],
  available: readonly MigrationAuditEntry[]
): MigrationAudit => {
  const ledger = groupById(recorded);
  const loader = groupById(available);

  const ids = Arr.sort(
    new Set([...ledger.keys(), ...loader.keys()]),
    Order.Number
  );

  const latestRecordedId = Option.getOrNull(
    Arr.findLast<number>((id) => ledger.has(id))(ids)
  );

  const pending: MigrationAuditEntry[] = [];
  const missing: MigrationAuditEntry[] = [];
  const backfilled: MigrationAuditEntry[] = [];
  const renamed: MigrationAudit["renamed"][number][] = [];
  const duplicates: MigrationAudit["duplicates"][number][] = [];

  for (const id of ids) {
    const rows = ledger.get(id) ?? [];
    const files = loader.get(id) ?? [];

    if (rows.length > 1 || files.length > 1) {
      for (const [source, entries] of [
        ["ledger", rows],
        ["loader", files],
      ] as const) {
        if (entries.length > 1) {
          duplicates.push({
            id,
            names: Arr.sortWith(entries, ({ name }) => name, Order.String).map(
              ({ name }) => name
            ),
            source,
          });
        }
      }

      continue;
    }

    const [row] = rows;
    const [file] = files;

    if (file === undefined) {
      if (row !== undefined) {
        missing.push(row);
      }
    } else if (row === undefined) {
      (latestRecordedId === null || id > latestRecordedId
        ? pending
        : backfilled
      ).push(file);
    } else if (row.name !== file.name) {
      renamed.push({ id, loadedName: file.name, recordedName: row.name });
    }
  }

  return {
    backfilled,
    duplicates,
    latestRecordedId,
    missing,
    pending,
    renamed,
  };
};

/**
 * Compare the loader's migration IDs and names with an existing ledger.
 * The ledger is read once, without locks. The loader resolves metadata and its
 * migration effects are left unevaluated. A missing ledger propagates the SQL error.
 */
export const audit = <R = never>(
  options: Pick<MigratorOptions<R>, "loader" | "table">
): Effect.Effect<
  MigrationAudit,
  MigrationError | SqlError,
  SqlClient.SqlClient | R
> =>
  Effect.gen(function* auditMigrations() {
    const tables = yield* migrationTables(options.table);
    const available = yield* options.loader;

    yield* validateMetadata(available);

    const client = yield* SqlClient.SqlClient;
    const sql = client.withoutTransforms();

    const recorded =
      yield* sql`SELECT TO_VARCHAR("MIGRATION_ID") AS "MIGRATION_ID", "NAME" FROM ${sql(tables.migrations)}`.pipe(
        withoutResultCodecs,
        Effect.flatMap((rows) =>
          decodeLedger(rows).pipe(
            Effect.mapError(() =>
              badState("The migrations table holds an unreadable row")
            )
          )
        )
      );

    return compareMigrations(
      recorded,
      available.map(([id, name]) => ({ id, name }))
    );
  });
