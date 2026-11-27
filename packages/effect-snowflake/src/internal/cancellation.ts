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
 * - every request returns a latch (see `native.ts` `awaitCancelRequest`): the
 *   session starts no native call, and the pool lends it to nobody, until no
 *   cancel can still reach the server. A cancel that was sent completes
 *   before the latch opens, so one sent just before the call settled finds
 *   nothing to cancel. A cancel sent and not completed in time may still
 *   land: the latch reports it, and the connection is retired.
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
  Option,
  Semaphore,
} from "effect";
import type { Scope } from "effect";
import type { SqlError } from "effect/sql/SqlError";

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

interface Opening {
  readonly result: Deferred.Deferred<Control, SqlError>;
  fiber: Fiber.Fiber<void> | undefined;
}

/** Whether a cancel was sent and whether it completed; see `Cancellation.request`. */
interface Progress {
  sent: boolean;
  completed: boolean;
}

type Reader = RecordBatchReader | undefined;

const closeReader = async (reader: Reader) => {
  await reader?.cancel();
};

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
  const pending = new Set<Deferred.Deferred<boolean>>();
  let control: Control | undefined;
  let opening: Opening | undefined;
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

  // The login's own fiber; requests only wait on `result`, so a request that
  // times out does not abandon a slow login. Closing the canceller
  // interrupts it (the connection is then closed once `connect` returns).
  const startOpening = (source: Database, entry: Opening) =>
    open(source).pipe(
      Effect.flatMap((opened) => {
        if (closed) {
          return Effect.andThen(discard(opened), Effect.fail(cancelFailed()));
        }

        control = opened;

        return Effect.succeed(opened);
      }),
      Effect.onExit((exit) =>
        Effect.sync(() => {
          if (opening === entry) {
            opening = undefined;
          }

          Deferred.doneUnsafe(
            entry.result,
            Exit.isSuccess(exit)
              ? exit
              : Exit.fail(
                  Option.getOrElse(
                    Cause.findErrorOption(exit.cause),
                    cancelFailed
                  )
                )
          );
        })
      ),
      // The outcome is delivered through `entry.result`.
      Effect.ignore,
      Effect.forkDetach,
      Effect.tap((fiber) =>
        Effect.sync(() => {
          entry.fiber = fiber;
        })
      )
    );

  const controlConnection = (source: Database) =>
    Effect.suspend(() => {
      if (control !== undefined) {
        return Effect.succeed(control);
      }

      const existing = opening;

      if (existing !== undefined) {
        return Deferred.await(existing.result);
      }

      const entry: Opening = {
        fiber: undefined,
        result: Deferred.makeUnsafe<Control, SqlError>(),
      };

      opening = entry;

      return Effect.andThen(
        startOpening(source, entry),
        Deferred.await(entry.result)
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

        // Checked in the step that sends it (an async function runs
        // synchronously up to its first await): once the call settled, the
        // session may be about to run someone else's statement.
        const send = async (): Promise<Reader> => {
          if (!wanted()) {
            return;
          }

          progress.sent = true;

          return await statement.executeQuery();
        };

        const reader = yield* acquireInterruptible(
          callNative(state, operation, send, classify, {
            orphan: {
              operation: SnowflakeOperation.ReaderClose,
              run: closeReader,
            },
          }),
          (value) =>
            release(
              state,
              cleanup(SnowflakeOperation.ReaderClose, () => closeReader(value))
            )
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
            async () => await reader.next(),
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
      // As `send` below: checked in the step that calls the seam.
      const send = async () => {
        if (Deferred.isDoneUnsafe(target.settled)) {
          return;
        }

        progress.sent = true;
        await cancel();
      };

      return Effect.tryPromise({
        catch: (cause) => classifyError(cause, operation, classify),
        try: send,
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

      const done = Deferred.makeUnsafe<boolean>();
      const progress: Progress = { completed: false, sent: false };
      pending.add(done);

      return job(target, progress).pipe(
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
            Deferred.doneUnsafe(
              done,
              Effect.succeed(!progress.sent || progress.completed)
            );
          })
        ),
        // Detached so a starved or slow cancel never holds up the caller.
        Effect.forkDetach,
        Effect.as(done)
      );
    });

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
    closed = true;

    for (const done of pending) {
      yield* Deferred.await(done);
    }

    const { fiber } = opening ?? {};

    if (fiber !== undefined) {
      yield* Fiber.interrupt(fiber);
    }

    yield* permit.withPermit(dropControl);
  });

  return { close, request, timeout, warmUp } satisfies Canceller;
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
