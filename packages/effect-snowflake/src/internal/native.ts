/**
 * Native call tracking shared by pooled connections and the control
 * connection: the in-flight latch, cancellation on interruption with a bounded
 * wait, and cleanup deferred until an abandoned call settles.
 *
 * The ADBC Node binding (0.24.0, 0.25.0) cannot cancel a running call, and
 * closing a connection or statement while a call runs does not interrupt it.
 * Its synchronous methods (`setAutoCommit`, `setSqlQuery`) lock the native
 * object on the JS main thread, so calling one while an async call holds the
 * lock freezes the event loop until that call returns. Hence the rules here:
 *
 * - One native call at a time per connection. A connection whose call was
 *   abandoned (still running after the cancel timeout) gets no further native
 *   calls except the deferred cleanup that runs once the call settles.
 * - An interrupted caller asks for a cancel (`Cancellation.request`), waits at
 *   most `Cancellation.timeout` for the call to settle, and then returns either
 *   way. A result that arrives for nobody (a statement, reader, or connection)
 *   is released.
 * - Closing a connection fails callers still waiting on it with operation
 *   `closed`, cancels and waits (bounded) for a call in flight, releases open
 *   statements and readers, then closes it — after the call settles if it
 *   never did within the wait.
 */
import { Deferred, Duration, Effect, Option } from "effect";
import type { Scope } from "effect";
import type { SqlError } from "effect/sql/SqlError";

import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakeOperationLabel } from "../operations.ts";
import { classifyError, driverError } from "./sql-error.ts";
import type { ClassifyOptions } from "./sql-error.ts";

/** Reuse state of a pooled connection; `retired` is terminal. */
export type ConnectionStatus = "healthy" | "quarantined" | "retired";

type NativeCancel = () => Promise<void>;

/** One native async call. */
export interface InFlight {
  /** Settles when the native promise settles, whoever is still waiting. */
  readonly settled: Deferred.Deferred<undefined>;
  /** Close calls are never cancelled, only waited for. */
  readonly cancellable: boolean;
  /** The driver seam's statement cancel, preferred over everything else. */
  readonly cancel: NativeCancel | undefined;
  /** The caller stopped waiting: it was interrupted, or the connection closed. */
  detached: boolean;
  cancelRequested: boolean;
  /** Still running after the cancel timeout; the connection is retired. */
  abandoned: boolean;
  /** Releases a result that arrived for nobody. */
  late: Cleanup | undefined;
}

/** A native release (`statement.close`, `reader.close`, `connection.close`). */
export interface Cleanup {
  readonly operation: SnowflakeOperationLabel;
  readonly options: ClassifyOptions;
  readonly run: () => Promise<void>;
}

/** What a cancel request may use, in order of preference. */
export interface CancelTarget {
  /** Driver seam cancel for the statement or connection in flight. */
  readonly cancel: NativeCancel | undefined;
  /** `CURRENT_SESSION()` for a server-side `SYSTEM$CANCEL_ALL_QUERIES`. */
  readonly sessionId: string | undefined;
  /** The call to cancel; once it settles nothing is sent any more. */
  readonly settled: Deferred.Deferred<undefined>;
}

export interface Cancellation {
  /** Bound on waiting for an interrupted call to settle. */
  readonly timeout: Duration.Duration;
  /**
   * Ask for the call to stop; runs in the background, bounded, never fails.
   * Returns a latch, or `undefined` when nothing was requested. The latch
   * completes once no cancel for the target can reach the server any more:
   * `true` when none was sent or the one sent completed, `false` when one was
   * sent and did not complete (it may still land, so the session must run
   * nothing again).
   */
  readonly request: (
    target: CancelTarget
  ) => Effect.Effect<Deferred.Deferred<boolean> | undefined>;
}

/** Mutable per-connection state; owned by this module and the connection. */
export interface ConnectionState {
  status: ConnectionStatus;
  /** The native call in flight; absent when idle. */
  inFlight: InFlight | undefined;
  /** Snowflake's AUTOCOMMIT as last set through this connection. */
  autoCommit: boolean;
  /** Set once close starts; later operations fail with operation `closed`. */
  closed: boolean;
  /** A call was abandoned: only deferred cleanup may touch the connection. */
  abandoned: boolean;
  /**
   * A cancel request for this session that may still reach the server. No
   * native call starts (and the pool lends nothing) until it ends.
   */
  cancelPending: Deferred.Deferred<boolean> | undefined;
  /** A cancel was sent and never completed: it may still land, so no call runs. */
  cancelUncertain: boolean;
  /** A stream holds the connection; other statements fail with `connection.busy`. */
  streaming: boolean;
  /** `CURRENT_SESSION()`, once known; digits only. */
  sessionId: string | undefined;
  /** The driver seam's connection cancel, if it provides one. */
  cancel: NativeCancel | undefined;
  readonly cancellation: Cancellation;
  readonly classify: ClassifyOptions;
  /** Open statements and readers, in acquisition order. */
  readonly handles: Set<Cleanup>;
  /** Callers waiting on a native promise; woken with `closed` on close. */
  readonly waiters: Set<() => void>;
  /** Cleanups waiting for a call in flight to settle, in order. */
  readonly deferred: Cleanup[];
  /** Completes when the running drain of `deferred` finishes. */
  drained: Deferred.Deferred<undefined> | undefined;
}

export const initialState = (
  cancellation: Cancellation,
  classify: ClassifyOptions
): ConnectionState => ({
  abandoned: false,
  autoCommit: true,
  cancel: undefined,
  cancelPending: undefined,
  cancelUncertain: false,
  cancellation,
  classify,
  closed: false,
  deferred: [],
  drained: undefined,
  handles: new Set(),
  inFlight: undefined,
  sessionId: undefined,
  status: "healthy",
  streaming: false,
  waiters: new Set(),
});

/** Quarantine unless already retired. */
export const quarantineUnsafe = (state: ConnectionState) => {
  if (state.status === "healthy") {
    state.status = "quarantined";
  }
};

export const retireUnsafe = (state: ConnectionState) => {
  state.status = "retired";
};

const closedError = () => driverError(SnowflakeOperation.Closed, "unknown");

/** `false` once closed, abandoned, or while another call is in flight. */
const usable = (state: ConnectionState) =>
  !(
    state.closed ||
    state.abandoned ||
    state.cancelUncertain ||
    state.inFlight !== undefined
  );

/**
 * Wait until no cancel for this session can still reach the server, so it
 * cannot cancel the next statement instead of the interrupted one. Bounded by
 * the request's own cancel timeout. A cancel that was sent and never
 * completed may still land: the connection is retired and runs nothing again.
 */
export const awaitCancelRequest = (state: ConnectionState) =>
  Effect.suspend(() => {
    const pending = state.cancelPending;

    if (pending === undefined) {
      return Effect.void;
    }

    return Effect.flatMap(Deferred.await(pending), (completed) =>
      Effect.sync(() => {
        if (state.cancelPending === pending) {
          state.cancelPending = undefined;
        }

        if (!completed) {
          state.cancelUncertain = true;
          retireUnsafe(state);
        }
      })
    );
  });

interface StartOptions<A> {
  readonly cancellable: boolean;
  readonly cancel: NativeCancel | undefined;
  readonly orphan: Orphan<A> | undefined;
}

// Marks a native promise handled; consumers that care attach their own
// handler (and classify the failure).
const markHandled = async <A>(promise: Promise<A>) => {
  try {
    await promise;
  } catch {
    // Nobody may be waiting any more; see `start`.
  }
};

// The latch settles from the native promise itself (this `finally`), so it
// reports the call's real end even after the calling fiber has moved on.
const start = <A>(
  state: ConnectionState,
  run: () => Promise<A>,
  options: StartOptions<A>
) => {
  const call: InFlight = {
    abandoned: false,
    cancel: options.cancel,
    cancelRequested: false,
    cancellable: options.cancellable,
    detached: false,
    late: undefined,
    settled: Deferred.makeUnsafe<undefined>(),
  };

  state.inFlight = call;

  const settle = async () => {
    try {
      const value = await run();
      const { orphan } = options;

      // Kept until a live caller takes the value; otherwise released.
      if (orphan !== undefined) {
        call.late = {
          operation: orphan.operation,
          options: state.classify,
          run: () => orphan.run(value),
        };
      }

      return value;
    } finally {
      // Cleared first: completing the latch can resume waiters synchronously.
      if (state.inFlight === call) {
        state.inFlight = undefined;
      }

      Deferred.doneUnsafe(call.settled, Effect.undefined);
    }
  };

  const promise = settle();

  // Handled at creation: the caller may stop waiting before it attaches its
  // own handler (interrupted, or the connection closed), and an unhandled
  // rejection would crash the process with the raw native message.
  void markHandled(promise);

  return { call, promise };
};

// Resumes with the value or the classified failure, or with `closed` when the
// connection closes first. Interruption only stops the wait; the native call
// keeps running and is handled by `interrupted`.
const awaitCall = <A>(
  state: ConnectionState,
  call: InFlight,
  promise: Promise<A>,
  operation: SnowflakeOperationLabel,
  options: ClassifyOptions
) =>
  Effect.callback<A, SqlError>((resume) => {
    const wake = () => {
      call.detached = true;
      resume(Effect.fail(closedError()));
    };

    // Closed between starting the call and this registration.
    if (state.closed) {
      wake();

      return;
    }

    state.waiters.add(wake);

    const deliver = async () => {
      try {
        const value = await promise;

        if (!call.detached) {
          call.late = undefined;
          resume(Effect.succeed(value));
        }
      } catch (error) {
        // A failure nobody waits for (e.g. the 000604 of our own cancel) is
        // dropped, not logged.
        if (!call.detached) {
          resume(Effect.fail(classifyError(error, operation, options)));
        }
      } finally {
        state.waiters.delete(wake);
      }
    };

    void deliver();

    return Effect.sync(() => {
      call.detached = true;
      state.waiters.delete(wake);
    });
  });

const requestCancel = (state: ConnectionState, call: InFlight) =>
  Effect.suspend(() => {
    if (call.cancelRequested || !call.cancellable) {
      return Effect.void;
    }

    call.cancelRequested = true;

    return Effect.flatMap(
      state.cancellation.request({
        cancel: call.cancel ?? state.cancel,
        sessionId: state.sessionId,
        settled: call.settled,
      }),
      (latch) =>
        Effect.sync(() => {
          if (latch !== undefined) {
            state.cancelPending = latch;
          }
        })
    );
  });

// `true` when the call settled within the cancel timeout.
const awaitBounded = (state: ConnectionState, call: InFlight) => {
  const { timeout } = state.cancellation;

  return Duration.isZero(timeout)
    ? Effect.sync(() => Deferred.isDoneUnsafe(call.settled))
    : Deferred.await(call.settled).pipe(
        Effect.timeoutOption(timeout),
        Effect.map(Option.isSome)
      );
};

// The operation's outcome stands; a failed release retires the connection.
// Starts the native release at once: call it only in the synchronous step
// that found nothing in flight, so two native calls never overlap.
const startCleanup = (state: ConnectionState, cleanup: Cleanup) => {
  const { promise } = start(state, cleanup.run, {
    cancel: undefined,
    cancellable: false,
    orphan: undefined,
  });

  return Effect.tryPromise({
    catch: (cause) => classifyError(cause, cleanup.operation, cleanup.options),
    try: () => promise,
  }).pipe(
    Effect.tapError((failure) =>
      Effect.sync(() => retireUnsafe(state)).pipe(
        Effect.andThen(
          Effect.logWarning(
            `Snowflake ${cleanup.operation} failed; connection retired`,
            failure
          )
        )
      )
    ),
    Effect.ignore,
    Effect.uninterruptible
  );
};

// Takes the result that arrived for nobody, if any.
const takeLate = (call: InFlight) => {
  const { late } = call;
  call.late = undefined;

  return late;
};

type DrainStep =
  | { readonly kind: "wait"; readonly call: InFlight }
  | { readonly kind: "run"; readonly job: Effect.Effect<void> }
  | { readonly kind: "done" };

// One synchronous step, so the drain ends in the same step that finds
// nothing left to do, and a release starts in the step that found nothing
// in flight.
const nextStep = (state: ConnectionState): DrainStep => {
  if (state.inFlight !== undefined) {
    return { call: state.inFlight, kind: "wait" };
  }

  const cleanup = state.deferred.shift();

  if (cleanup === undefined) {
    const { drained } = state;
    state.drained = undefined;

    if (drained !== undefined) {
      Deferred.doneUnsafe(drained, Effect.undefined);
    }

    return { kind: "done" };
  }

  return { job: startCleanup(state, cleanup), kind: "run" };
};

const drainLoop = (state: ConnectionState) =>
  Effect.gen(function* drain() {
    while (true) {
      const step = nextStep(state);

      if (step.kind === "done") {
        return;
      }

      if (step.kind === "wait") {
        yield* Deferred.await(step.call.settled);

        // Released next, before anything queued behind it.
        const late = takeLate(step.call);

        if (late !== undefined) {
          state.deferred.unshift(late);
        }
      } else {
        yield* step.job;
      }
    }
  });

// Detached, not scoped to the client: the release must still happen when the
// call settles after the client's scope closed, and nothing waits on it.
const drain = (state: ConnectionState) =>
  Effect.suspend(() => {
    if (state.drained !== undefined) {
      return Effect.void;
    }

    state.drained = Deferred.makeUnsafe<undefined>();

    return Effect.asVoid(Effect.forkDetach(drainLoop(state)));
  });

/**
 * Run a native release now, or after the call in flight settles. Allowed on a
 * closed connection: releasing handles is what closing does.
 */
export const release = (state: ConnectionState, cleanup: Cleanup) =>
  Effect.uninterruptible(
    Effect.suspend(() => {
      if (state.inFlight === undefined && state.drained === undefined) {
        return startCleanup(state, cleanup);
      }

      state.deferred.push(cleanup);

      return drain(state);
    })
  );

const runLate = (state: ConnectionState, call: InFlight) =>
  Effect.suspend(() => {
    const late = takeLate(call);

    return late === undefined ? Effect.void : release(state, late);
  });

const abandon = (state: ConnectionState, call: InFlight) =>
  Effect.sync(() => {
    call.abandoned = true;
    state.abandoned = true;
    retireUnsafe(state);
  }).pipe(Effect.andThen(drain(state)));

/**
 * Request a cancel and wait at most the cancel timeout for `call`. Settled:
 * a result nobody took is released. Still running: the call is abandoned, the
 * connection retired, and its late result released once it settles.
 */
const settleOrAbandon = (state: ConnectionState, call: InFlight) =>
  Effect.suspend(() => {
    if (call.abandoned) {
      return Effect.void;
    }

    if (Deferred.isDoneUnsafe(call.settled)) {
      return runLate(state, call);
    }

    return requestCancel(state, call).pipe(
      Effect.andThen(awaitBounded(state, call)),
      Effect.flatMap((inTime) =>
        inTime ? runLate(state, call) : abandon(state, call)
      )
    );
  });

const interrupted = (state: ConnectionState, call: InFlight) =>
  Effect.suspend(() => {
    quarantineUnsafe(state);

    return settleOrAbandon(state, call);
  });

/** A result to release when it arrives for nobody. */
export interface Orphan<A> {
  readonly operation: SnowflakeOperationLabel;
  readonly run: (value: A) => Promise<void>;
}

export interface NativeCallOptions<A> {
  /** The driver seam's statement cancel for this call. */
  readonly cancel?: NativeCancel | undefined;
  readonly orphan?: Orphan<A> | undefined;
}

/**
 * The wrapper for native async calls. Marks the call in flight, classifies a
 * failure into a sanitized `SqlError`, and quarantines the connection on
 * failure. Interruptible: an interrupted caller quarantines the connection,
 * requests a cancel, and waits at most the cancel timeout for the call to
 * settle; a call still running then is abandoned and the connection retired.
 * Fails with operation `closed`, without a native call, once the connection
 * closed, a call was abandoned, or a cancel sent for it may still land. Waits
 * first while a cancel for this session is pending (see
 * {@link awaitCancelRequest}).
 */
export const callNative = <A>(
  state: ConnectionState,
  operation: SnowflakeOperationLabel,
  run: () => Promise<A>,
  options: ClassifyOptions,
  extra: NativeCallOptions<A> = {}
): Effect.Effect<A, SqlError> =>
  Effect.andThen(
    awaitCancelRequest(state),
    Effect.uninterruptibleMask((restore) =>
      Effect.suspend(() => {
        if (!usable(state)) {
          return Effect.fail(closedError());
        }

        const { call, promise } = start(state, run, {
          cancel: extra.cancel,
          cancellable: true,
          orphan: extra.orphan,
        });

        return restore(
          awaitCall(state, call, promise, operation, options)
        ).pipe(
          Effect.onInterrupt(() => interrupted(state, call)),
          Effect.tapError(() => Effect.sync(() => quarantineUnsafe(state)))
        );
      })
    )
  );

/** Synchronous native calls (`setAutoCommit`). Same guards, classification and quarantine. */
export const callNativeSync = <A>(
  state: ConnectionState,
  operation: SnowflakeOperationLabel,
  run: () => A,
  options: ClassifyOptions
): Effect.Effect<A, SqlError> =>
  Effect.andThen(
    awaitCancelRequest(state),
    Effect.suspend(() =>
      usable(state)
        ? Effect.try({
            catch: (cause) => classifyError(cause, operation, options),
            try: run,
          })
        : Effect.fail(closedError())
    )
  ).pipe(Effect.tapError(() => Effect.sync(() => quarantineUnsafe(state))));

/** Track an open statement or reader so closing the connection releases it. */
export const register = (state: ConnectionState, cleanup: Cleanup) => {
  state.handles.add(cleanup);

  return cleanup;
};

/** Release a handle from {@link register} once, whoever gets there first. */
export const releaseHandle = (state: ConnectionState, handle: Cleanup) =>
  Effect.suspend(() =>
    state.handles.delete(handle) ? release(state, handle) : Effect.void
  );

/**
 * Close a connection in bounded time: fail waiting callers with `closed`,
 * cancel and wait (bounded) for a call in flight, release open handles (newest
 * first), then the connection itself. A call still running after the wait is
 * abandoned and every release waits for it in the background.
 */
export const shutdown = (state: ConnectionState, connection: Cleanup) =>
  Effect.gen(function* closeConnection() {
    state.closed = true;
    retireUnsafe(state);

    const waiters = [...state.waiters];
    state.waiters.clear();

    for (const wake of waiters) {
      wake();
    }

    const pending = state.inFlight;

    if (pending !== undefined) {
      yield* settleOrAbandon(state, pending);
    }

    const handles = [...state.handles];

    for (let index = handles.length - 1; index >= 0; index -= 1) {
      const handle = handles[index];

      if (handle !== undefined) {
        yield* releaseHandle(state, handle);
      }
    }

    yield* release(state, connection);

    // Nothing is left running: the queued releases finish promptly, so wait
    // for them. After an abandoned call they wait for it in the background.
    const { drained } = state;

    if (!state.abandoned && drained !== undefined) {
      yield* Deferred.await(drained);
    }
  });

/**
 * `acquireRelease` with an interruptible acquisition, so a native acquisition
 * (connect, executeQuery, createStatement) can be cancelled. The release is
 * registered in the same uninterruptible step that receives the value.
 */
export const acquireInterruptible = <A, E, R>(
  acquire: Effect.Effect<A, E, R>,
  releaseValue: (value: A) => Effect.Effect<void>
): Effect.Effect<A, E, R | Scope.Scope> =>
  Effect.uninterruptibleMask((restore) =>
    Effect.tap(restore(acquire), (value) =>
      Effect.addFinalizer(() => releaseValue(value))
    )
  );
