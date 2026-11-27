/**
 * Cancelling a running statement. The ADBC Node binding has no cancel, so the
 * standard path is server-side: `SELECT SYSTEM$CANCEL_ALL_QUERIES(<session>)`
 * on a client-level control connection. That connection is outside the pool
 * (not counted in `maxConnections`), opened on the first cancel, used by one
 * cancel at a time, dropped and reopened after any failure, and closed with
 * the client. A pooled connection runs one statement at a time, so cancelling
 * every query of its session cancels exactly the interrupted statement.
 *
 * A driver seam `cancel` (statement first, then connection) is used instead
 * when the driver provides one; the standard driver does not.
 *
 * Every request runs in the background, bounded by the cancel timeout. A
 * failure is logged at warning level as a sanitized `SqlError` with operation
 * `statement.cancel` and never reaches the interrupted caller.
 *
 * Unverified against a live account: that a second session of the same user
 * may cancel the first without extra grants, how quickly the cancelled call
 * then returns, and that it fails with 000604 / SQLSTATE 57014.
 */
import type { RecordBatchReader } from "apache-arrow";
import { Config, Deferred, Duration, Effect, Semaphore } from "effect";
import type { Scope } from "effect";

import type { Connection, Database } from "../adbc-driver.ts";
import { SnowflakeOperation } from "../operations.ts";
import {
  acquireInterruptible,
  callNative,
  initialState,
  release,
  shutdown,
} from "./native.ts";
import type {
  CancelTarget,
  Cancellation,
  Cleanup,
  ConnectionState,
} from "./native.ts";
import { classifyError, driverError } from "./sql-error.ts";
import type { ClassifyOptions } from "./sql-error.ts";

/** Default bound on waiting for an interrupted statement. */
export const defaultCancelTimeout = Duration.seconds(5);

export interface Canceller extends Cancellation {
  /** Await requests still running (each bounded), then close the control connection. */
  readonly close: Effect.Effect<void>;
}

const sessionIdPattern = /^[0-9]+$/u;

// The session id was validated at connect; check again so nothing but digits
// can reach the statement text.
const cancelSql = (sessionId: string) =>
  sessionIdPattern.test(sessionId)
    ? `SELECT SYSTEM$CANCEL_ALL_QUERIES(${sessionId})`
    : undefined;

// The control connection's own calls are never cancelled: an interrupted call
// is abandoned at once and the connection replaced.
const abandonAtOnce: Cancellation = {
  request: () => Effect.void,
  timeout: Duration.zero,
};

interface Control {
  readonly native: Connection;
  readonly state: ConnectionState;
}

const closeReader = async (reader: RecordBatchReader) => {
  await reader.cancel();
};

const cancelFailed = () =>
  driverError(SnowflakeOperation.StatementCancel, "unknown");

/**
 * The client's canceller. Without a `database` only the driver seam can
 * cancel (pooled connections made on their own, in tests).
 */
export const make = Effect.fnUntraced(function* makeCanceller(
  database: Database | undefined,
  timeout: Duration.Duration,
  classify: ClassifyOptions
): Effect.fn.Return<Canceller, never, Scope.Scope> {
  const permit = yield* Semaphore.make(1);
  const pending = new Set<Deferred.Deferred<undefined>>();
  let control: Control | undefined;
  let closed = false;

  const operation = SnowflakeOperation.StatementCancel;

  const cleanup = (
    label: Cleanup["operation"],
    run: () => Promise<void>
  ): Cleanup => ({ operation: label, options: classify, run });

  const open = (source: Database) =>
    Effect.gen(function* openControl() {
      const state = initialState(abandonAtOnce, classify);

      const native = yield* callNative(
        state,
        operation,
        () => source.connect(),
        classify,
        {
          orphan: {
            operation: SnowflakeOperation.ConnectionClose,
            run: (connection) => connection.close(),
          },
        }
      );

      return { native, state } satisfies Control;
    });

  const discard = (entry: Control) =>
    shutdown(
      entry.state,
      cleanup(SnowflakeOperation.ConnectionClose, () => entry.native.close())
    );

  const dropControl = Effect.suspend(() => {
    const entry = control;
    control = undefined;

    return entry === undefined ? Effect.void : discard(entry);
  });

  const runStatement = (entry: Control, sql: string) =>
    Effect.scoped(
      Effect.gen(function* cancelStatement() {
        const { native, state } = entry;

        const statement = yield* acquireInterruptible(
          callNative(
            state,
            operation,
            () => native.createStatement(),
            classify,
            {
              orphan: {
                operation: SnowflakeOperation.StatementClose,
                run: (value) => value.close(),
              },
            }
          ),
          (value) =>
            release(
              state,
              cleanup(SnowflakeOperation.StatementClose, () => value.close())
            )
        );

        yield* callNative(
          state,
          operation,
          () => statement.setSqlQuery(sql),
          classify
        );

        const reader = yield* acquireInterruptible(
          callNative(
            state,
            operation,
            () => statement.executeQuery(),
            classify,
            {
              orphan: {
                operation: SnowflakeOperation.ReaderClose,
                run: closeReader,
              },
            }
          ),
          (value) =>
            release(
              state,
              cleanup(SnowflakeOperation.ReaderClose, () => closeReader(value))
            )
        );

        let done = false;

        while (!done) {
          const result = yield* callNative(
            state,
            operation,
            async () => await reader.next(),
            classify
          );

          done = result.done === true;
        }
      })
    );

  const cancelSession = (source: Database, sessionId: string) => {
    const sql = cancelSql(sessionId);

    if (sql === undefined) {
      return Effect.fail(cancelFailed());
    }

    return permit.withPermit(
      Effect.gen(function* cancelOnControl() {
        const entry = control ?? (yield* open(source));
        control = entry;

        yield* runStatement(entry, sql);
      }).pipe(Effect.onError(() => dropControl))
    );
  };

  // `false` when nothing can cancel: no seam, and no session id (still
  // connecting) or no database.
  const canCancel = (target: CancelTarget) =>
    !closed &&
    (target.cancel !== undefined ||
      (target.sessionId !== undefined && database !== undefined));

  const job = (target: CancelTarget) => {
    const { cancel, sessionId } = target;

    if (cancel !== undefined) {
      return Effect.tryPromise({
        catch: (cause) => classifyError(cause, operation, classify),
        try: () => cancel(),
      });
    }

    return sessionId === undefined || database === undefined
      ? Effect.void
      : cancelSession(database, sessionId);
  };

  const request = (target: CancelTarget) =>
    Effect.suspend(() => {
      if (!canCancel(target)) {
        return Effect.void;
      }

      const done = Deferred.makeUnsafe<undefined>();
      pending.add(done);

      return job(target).pipe(
        Effect.timeoutOrElse({
          duration: timeout,
          orElse: () => Effect.fail(cancelFailed()),
        }),
        Effect.tapError((failure) =>
          Effect.logWarning("Snowflake statement.cancel failed", failure)
        ),
        Effect.ignore,
        Effect.ensuring(
          Effect.sync(() => {
            pending.delete(done);
            Deferred.doneUnsafe(done, Effect.undefined);
          })
        ),
        // Detached so a starved or slow cancel never holds up the caller.
        Effect.forkDetach,
        Effect.asVoid
      );
    });

  const close = Effect.gen(function* closeCanceller() {
    closed = true;

    for (const done of pending) {
      yield* Deferred.await(done);
    }

    yield* permit.withPermit(dropControl);
  });

  return { close, request, timeout } satisfies Canceller;
});

/** libuv's default when `UV_THREADPOOL_SIZE` is unset. */
const defaultThreadpoolSize = 4;

/**
 * `UV_THREADPOOL_SIZE` as Node read it at start (through `Config`, so tests
 * can provide it); 4 when unset or not an integer.
 */
export const threadpoolSize = Config.Int("UV_THREADPOOL_SIZE").pipe(
  Config.withDefault(defaultThreadpoolSize),
  Effect.orElseSucceed(() => defaultThreadpoolSize)
);

/**
 * Every native call holds a libuv threadpool thread until it returns, so with
 * `maxConnections` statements running a cancel (control connection) can queue
 * behind the statements it must cancel. Warn once per client when the pool,
 * the control connection and one spare do not fit.
 */
export const warnIfThreadpoolSmall = (maxConnections: number) =>
  Effect.gen(function* threadpoolWarning() {
    const size = yield* threadpoolSize;
    const needed = maxConnections + 2;

    if (needed > size) {
      yield* Effect.logWarning(
        `Snowflake maxConnections + 2 (${needed}) exceeds the libuv threadpool size (${size}); set UV_THREADPOOL_SIZE to at least ${needed} before Node starts, or cancels can queue behind running statements`
      );
    }
  });
