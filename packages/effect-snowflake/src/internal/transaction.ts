/**
 * `withTransaction` over `SqlClient.makeWithTransaction` with ADBC's
 * transaction primitives instead of SQL `BEGIN`/`COMMIT`/`SAVEPOINT` text:
 *
 * - begin: `setAutoCommit(false)`. A provided `SqlClient.BeginTransaction`
 *   statement is ignored, as by the other drivers that do not start
 *   transactions with SQL (mssql, libsql).
 * - commit / rollback: ADBC `commit()` / `rollback()`.
 * - nested levels: Snowflake has no savepoints, so `savepoint` fails with
 *   operation `transaction.nested` before the nested body runs.
 * - autocommit is restored before the lease returns the connection; a failed
 *   restore retires it.
 */
import { Context, Effect } from "effect";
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

// Runs when the transaction's lease scope closes: after COMMIT or ROLLBACK,
// before the connection goes back to the pool.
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

let transactionIds = 0;

/** A transaction service private to one client. */
export const makeService = () =>
  Context.Service<
    SqlClient.TransactionConnection,
    SqlClient.TransactionConnection.Service
  >(
    `@rc312/effect-snowflake/SnowflakeClient/TransactionConnection/${(transactionIds += 1)}`
  );

/** `withTransaction` for one client, leasing from `pool`. */
export const make = (
  pool: SnowflakePool,
  transactionService: ReturnType<typeof makeService>,
  spanAttributes: readonly (readonly [string, unknown])[]
) =>
  SqlClient.makeWithTransaction({
    acquireConnection: (restore) =>
      Effect.gen(function* acquireTransactionConnection() {
        const pooled = yield* restore(pool.acquire);
        // Registered after the lease, so it runs before the lease is released.
        yield* Effect.addFinalizer(() => restoreAutoCommit(pooled));

        return yield* PooledConnection.lease(pooled);
      }),
    begin: run((pooled) => pooled.transaction.begin),
    commit: run((pooled) => pooled.transaction.commit),
    rollback: run((pooled) => pooled.transaction.rollback),
    // Never reached: `savepoint` fails first. Fail as well rather than
    // pretend a savepoint was rolled back.
    rollbackSavepoint: () => nested,
    savepoint: () => nested,
    spanAttributes,
    transactionService,
  });
