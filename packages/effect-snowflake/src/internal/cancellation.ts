/**
 * Cancelling a running statement. The ADBC Node binding has no cancel, so the
 * standard path is server-side: `SELECT SYSTEM$CANCEL_ALL_QUERIES(<session>)`
 * on a client-level control connection. That connection is outside the pool
 * (not counted in `maxConnections`), opened on the first cancel (or at client
 * start with `warmUpControlConnection`), used by one cancel at a time,
 * dropped and reopened after any failure, and closed with the client.
 *
 * Its login runs in its own fiber: a request waits for it at most the cancel
 * timeout, but a login slower than that is not abandoned. The connection is
 * kept for later requests.
 *
 * `SYSTEM$CANCEL_ALL_QUERIES` cancels whatever the session runs when it
 * executes, so a cancel must never meet a later statement on the same
 * session:
 *
 * - nothing is sent once the interrupted call settled (checked in the same
 *   synchronous step that sends it), and a request still waiting for the
 *   control connection or its turn stops as soon as the call settles;
 * - `awaitCancelRequest` waits for the request's result before the session
 *   starts another native call or is lent to anyone. A sent cancel must be
 *   acknowledged before reuse. If it did not complete in time it may still
 *   reach the server, so the connection is retired instead.
 *
 * A driver seam `cancel` (statement first, then connection) is used instead
 * when the driver provides one; the standard driver does not. The same rules
 * apply to it.
 *
 * Every request runs in the background, bounded by the cancel timeout. A
 * failure is logged at warning level as a sanitized `SqlError` with operation
 * `statement.cancel` and never reaches the interrupted caller.
 *
 * Unverified against a live account: that a second session of the same user
 * may cancel the first without extra grants, how quickly the cancelled call
 * then returns, that it fails with 000604 / SQLSTATE 57014, and that
 * `SYSTEM$CANCEL_ALL_QUERIES` only affects statements running when it
 * executes (so a completed cancel cannot hit a statement started after it).
 */
import type { RecordBatchReader } from "apache-arrow";
import {
  Cause,
  Config,
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  FiberHandle,
  FiberSet,
  Option,
  Scope,
  Semaphore,
} from "effect";
import type { SqlError } from "effect/sql/SqlError";

import type { Connection, Database } from "../adbc-driver.ts";
import { SnowflakeOperation } from "../operations.ts";
import { callNative, initialState, shutdown } from "./native.ts";
import type {
  CancelTarget,
  Cancellation,
  Cleanup,
  ConnectionState,
  NativeRun,
} from "./native.ts";
import { driverError } from "./sql-error.ts";
import type { ClassifyOptions } from "./sql-error.ts";

/** Default bound on waiting for an interrupted statement. */
export const defaultCancelTimeout = Duration.seconds(5);

export interface Canceller extends Cancellation {
  /**
   * Open the control connection now and wait for it (unbounded: the driver's
   * login timeout applies). A failure is logged; the next cancel tries again.
   */
  readonly warmUp: Effect.Effect<void>;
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
  request: () => Effect.undefined,
  timeout: Duration.zero,
};

interface Control {
  readonly native: Connection;
  readonly state: ConnectionState;
}

/** Whether a cancel was sent and whether it completed; see `Cancellation.request`. */
interface Progress {
  sent: boolean;
  completed: boolean;
}

type Reader = RecordBatchReader | undefined;

const closeReader = (reader: Reader) => reader?.cancel();

const cancelFailed = () =>
  driverError(SnowflakeOperation.StatementCancel, "unknown");

// `None` once the call settled: a request still waiting for the control
// connection has nothing left to cancel, so it stops holding the session.
const untilSettled = <A, E>(
  effect: Effect.Effect<A, E>,
  settled: Deferred.Deferred<undefined>
) =>
  Effect.raceFirst(
    Effect.asSome(effect),
    Effect.as(Deferred.await(settled), Option.none<A>())
  );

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
  const registration = yield* Semaphore.make(1);
  const workerScope = yield* Scope.make();

  const opening = yield* Scope.provide(
    FiberHandle.make<Control, SqlError>(),
    workerScope
  );

  const pending = yield* Scope.provide(
    FiberSet.make<boolean, never>(),
    workerScope
  );

  let control: Control | undefined;
  let closed = false;

  const operation = SnowflakeOperation.StatementCancel;

  const cleanup = (
    label: Cleanup["operation"],
    run: NativeRun<void>
  ): Cleanup => ({ operation: label, options: classify, run });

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

  // The login's own fiber; requests only await it, so a request that
  // times out does not abandon a slow login. Closing the canceller
  // interrupts it (the connection is then closed once `connect` returns).
  const openControl = (source: Database) =>
    Effect.suspend(() => {
      const state = initialState(abandonAtOnce, classify);

      return callNative(state, operation, () => source.connect(), classify, {
        // Transfer ownership before the fiber can be interrupted. If closing,
        // the finalizer joins this fiber before dropping the control connection.
        onDeliver: (native) => {
          control = { native, state };
        },
        orphan: {
          operation: SnowflakeOperation.ConnectionClose,
          run: (connection) => connection.close(),
        },
      }).pipe(
        Effect.flatMap((native) =>
          closed
            ? Effect.fail(cancelFailed())
            : Effect.succeed({ native, state })
        )
      );
    });

  const findOrStart = Effect.fnUntraced(function* findOrStartLogin(
    source: Database
  ) {
    const current = yield* FiberHandle.get(opening);

    if (closed) {
      return yield* cancelFailed();
    }

    if (control !== undefined) {
      return control;
    }

    if (Option.isSome(current)) {
      return current.value;
    }

    return yield* FiberHandle.run(opening, openControl(source), {
      startImmediately: false,
    });
  }, registration.withPermit);

  const controlConnection = Effect.fnUntraced(function* controlConnection(
    source: Database
  ) {
    const entry = yield* findOrStart(source);

    if (!Fiber.isFiber(entry)) {
      return entry;
    }

    const exit = yield* Fiber.await(entry);

    if (Exit.isSuccess(exit)) {
      return exit.value;
    }

    return yield* Option.getOrElse(
      Cause.findErrorOption(exit.cause),
      cancelFailed
    );
  });

  const runStatement = (
    entry: Control,
    sql: string,
    wanted: () => boolean,
    progress: Progress
  ) =>
    Effect.scoped(
      Effect.gen(function* cancelStatement() {
        const { native, state } = entry;
        const scope = yield* Effect.scope;

        const acquire = <A>(
          label: Cleanup["operation"],
          run: NativeRun<A>,
          close: (value: A) => void | PromiseLike<void>
        ) =>
          callNative(state, operation, run, classify, {
            orphan: {
              operation: label,
              owner: {
                cleanup: (value) => cleanup(label, () => close(value)),
                scope,
              },
              run: close,
            },
          });

        const statement = yield* acquire(
          SnowflakeOperation.StatementClose,
          () => native.createStatement(),
          (value) => value.close()
        );

        yield* callNative(
          state,
          operation,
          () => statement.setSqlQuery(sql),
          classify
        );

        // Check in the step that sends it: once the call settled, the
        // session may be about to run someone else's statement.
        const send: NativeRun<Reader> = () => {
          if (!wanted()) {
            return;
          }

          progress.sent = true;

          return statement.executeQuery();
        };

        const reader = yield* acquire(
          SnowflakeOperation.ReaderClose,
          send,
          closeReader
        );

        if (reader === undefined) {
          return;
        }

        // `executeQuery` returns once the statement ran on the server.
        progress.completed = true;

        let done = false;

        while (!done) {
          const result = yield* callNative(
            state,
            operation,
            () => reader.next(),
            classify
          );

          done = result.done === true;
        }
      })
    );

  const cancelSession = (
    source: Database,
    sessionId: string,
    target: CancelTarget,
    progress: Progress
  ) => {
    const sql = cancelSql(sessionId);

    if (sql === undefined) {
      return Effect.fail(cancelFailed());
    }

    const wanted = () => !Deferred.isDoneUnsafe(target.settled);

    return permit.withPermit(
      Effect.gen(function* cancelOnControl() {
        const entry = yield* untilSettled(
          controlConnection(source),
          target.settled
        );

        if (Option.isSome(entry)) {
          yield* runStatement(entry.value, sql, wanted, progress).pipe(
            Effect.onError(() => dropControl)
          );
        }
      })
    );
  };

  // `false` when nothing can cancel: no seam, and no session id (still
  // connecting) or no database.
  const canCancel = (target: CancelTarget) =>
    !closed &&
    (target.cancel !== undefined ||
      (target.sessionId !== undefined && database !== undefined));

  const job = (target: CancelTarget, progress: Progress) => {
    const { cancel, sessionId } = target;

    if (cancel !== undefined) {
      return cancel(() => {
        progress.sent = true;
      }).pipe(
        Effect.tap(() =>
          Effect.sync(() => {
            progress.completed = true;
          })
        )
      );
    }

    return sessionId === undefined || database === undefined
      ? Effect.void
      : cancelSession(database, sessionId, target, progress);
  };

  const request = (target: CancelTarget) =>
    Effect.suspend(() => {
      if (!canCancel(target)) {
        return Effect.undefined;
      }

      const progress: Progress = { completed: false, sent: false };

      return Effect.suspend(() => job(target, progress)).pipe(
        Effect.timeoutOrElse({
          duration: timeout,
          orElse: () => Effect.fail(cancelFailed()),
        }),
        Effect.tapError((failure) =>
          Effect.logWarning("Snowflake statement.cancel failed", failure)
        ),
        // The worker's exit is not proof of delivery: only send/acknowledgment determines reuse.
        Effect.exit,
        Effect.map(() => !progress.sent || progress.completed),
        FiberSet.run(pending, { startImmediately: false }),
        Effect.map(Fiber.join)
      );
    }).pipe(registration.withPermit, Effect.uninterruptible);

  const warmUp = Effect.suspend(() =>
    database === undefined || closed ? Effect.void : controlConnection(database)
  ).pipe(
    Effect.tapError((failure) =>
      Effect.logWarning(
        "Snowflake control connection warm-up failed; opening it on the next cancel",
        failure
      )
    ),
    Effect.ignore
  );

  const close = Effect.gen(function* closeCanceller() {
    yield* registration.withPermit(
      Effect.sync(() => {
        closed = true;
      })
    );
    yield* FiberSet.awaitEmpty(pending);
    yield* Scope.close(workerScope, Exit.void);
    yield* permit.withPermit(dropControl);
  });

  yield* Effect.addFinalizer(() => close);

  return { request, timeout, warmUp } satisfies Canceller;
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
