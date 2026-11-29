/**
 * `withTransaction` over `SqlClient.makeWithTransaction` with ADBC's
 * transaction primitives instead of SQL `BEGIN`/`COMMIT`/`SAVEPOINT` text.
 *
 * - begin: `setAutoCommit(false)`. A provided `SqlClient.BeginTransaction`
 *   statement is ignored, as by the other drivers that do not start
 *   transactions with SQL (mssql, libsql). A failed begin retires the
 *   connection: whether the session's AUTOCOMMIT changed is unknown.
 * - commit: ADBC `commit()`. A failed COMMIT has an unknown outcome, so
 *   `onCommitFailure` attempts a rollback and then retires the connection
 *   **even when the rollback succeeded**: it is closed when the lease ends
 *   and never goes back to the pool. The caller sees an `UnknownError`
 *   (`outcomeUnknown`: never retryable, whatever the native failure); if the
 *   rollback failed too, `makeWithTransaction` turns both into defects.
 *   COMMIT waits for the connection like any statement, so a stream left
 *   open on it by a fiber forked inside the body holds COMMIT until that
 *   stream ends; closing the client ends the wait, and the COMMIT fails
 *   (cause operation `closed`) without running.
 * - rollback: ADBC `rollback()`. A failed rollback retires the connection and
 *   becomes a defect (`makeWithTransaction` runs it under `orDie`). After a
 *   successful rollback the connection is reused (revalidated first if a native
 *   call failed during the transaction). On a connection whose interrupted
 *   call never settled, whose sent cancel may still land, or that was closed
 *   by client shutdown, no ROLLBACK is sent: the transaction is abandoned (Snowflake rolls it back when the
 *   session ends), the connection is retired, and the rollback succeeds, so an
 *   interruption stays an interruption rather than a defect.
 * - nested levels: Snowflake has no savepoints. `savepoint` fails with
 *   operation `transaction.nested` before the nested body runs; nothing was
 *   started, so the outer transaction is untouched and can still commit if the
 *   caller catches the error.
 * - autocommit is restored when the transaction's lease ends, before the
 *   connection goes back to the pool; a failed restore retires it.
 */
import { Effect, Option } from "effect";
import type { Scope } from "effect";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import type { SqlError } from "effect/sql/SqlError";

import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakePool } from "./pool.ts";
import * as PooledConnection from "./pooled-connection.ts";
import { driverError } from "./sql-error.ts";

const nested = Effect.fail(
  driverError(SnowflakeOperation.TransactionNested, "unknown")
);

const retireOnFailure = <A>(
  pooled: PooledConnection.PooledConnection,
  effect: Effect.Effect<A, SqlError>
) => Effect.tapError(effect, () => pooled.retire);

// Runs when the transaction's lease scope closes: after COMMIT or ROLLBACK,
// before the connection goes back to the pool. A retired connection is never
// lent again, so its autocommit does not matter.
const restoreAutoCommit = (pooled: PooledConnection.PooledConnection) =>
  Effect.suspend(() =>
    pooled.state.autoCommit || pooled.state.status === "retired"
      ? Effect.void
      : pooled.transaction.restoreAutoCommit.pipe(
          Effect.tapError((failure) =>
            Effect.andThen(
              pooled.retire,
              Effect.logWarning(
                "Snowflake transaction.autocommit restore failed; connection retired",
                failure
              )
            )
          ),
          Effect.ignore
        )
  );

const run =
  (
    step: (
      pooled: PooledConnection.PooledConnection
    ) => Effect.Effect<void, SqlError>
  ) =>
  (connection: Connection) =>
    Effect.flatMap(PooledConnection.internalsOf(connection), step);

/** Look up a user operation's connection, never borrowing past a transaction. */
export const connection = (
  acquire: Effect.Effect<Connection, SqlError, Scope.Scope>,
  service: SqlClient.SqlClient["transactionService"]
) =>
  Effect.flatMap(
    Effect.serviceOption(service),
    Option.match({
      onNone: () => acquire,
      onSome: SqlClient.activeTransactionConnection,
    })
  );

/** `withTransaction` for one client, leasing from `pool`. */
export const make = (
  pool: SnowflakePool,
  transactionService: SqlClient.SqlClient["transactionService"],
  spanAttributes: readonly (readonly [string, unknown])[]
) =>
  SqlClient.makeWithTransaction({
    acquireConnection: (restore) =>
      Effect.gen(function* acquireTransactionConnection() {
        const pooled = yield* restore(pool.acquire);
        // Registered after the lease, so it runs before the lease is released.
        yield* Effect.addFinalizer(() => restoreAutoCommit(pooled));

        return yield* PooledConnection.lease(
          pooled,
          Effect.flatMap(
            Effect.serviceOption(transactionService),
            Option.match({
              onNone: () => Effect.void,
              onSome: (current) =>
                Effect.asVoid(SqlClient.activeTransactionConnection(current)),
            })
          )
        );
      }),
    begin: run((pooled) => retireOnFailure(pooled, pooled.transaction.begin)),
    commit: run((pooled) => pooled.transaction.commit),
    onCommitFailure: run((pooled) =>
      Effect.ensuring(pooled.transaction.rollback, pooled.retire)
    ),
    rollback: run((pooled) =>
      retireOnFailure(pooled, pooled.transaction.rollback)
    ),
    // Never reached: `savepoint` fails first, so no nested level starts. Fail
    // as well rather than pretend a savepoint was rolled back.
    rollbackSavepoint: () => nested,
    savepoint: () => nested,
    spanAttributes,
    transactionService,
  });
