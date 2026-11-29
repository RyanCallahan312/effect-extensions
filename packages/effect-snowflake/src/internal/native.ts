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
import {
  Deferred,
  Duration,
  Effect,
  Exit,
  Latch,
  MutableList,
  Option,
  Result,
  Scope,
} from "effect";
import { PreventSchedulerYield } from "effect/Scheduler";
import type { SqlError } from "effect/sql/SqlError";

import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakeOperationLabel } from "../operations.ts";
import { classifyError, driverError } from "./sql-error.ts";
import type { ClassifyOptions } from "./sql-error.ts";

/** Reuse state of a pooled connection; `retired` is terminal. */
export type ConnectionStatus = "healthy" | "quarantined" | "retired";

type NativeCancel = () => Promise<void>;

export type NativeRun<A> = () => A | PromiseLike<A>;

/** One native async call. */
export interface InFlight {
  /** Settles when the native promise settles, whoever is still waiting. */
  readonly settled: Deferred.Deferred<undefined>;
  /** Close calls are never cancelled, only waited for. */
  readonly cancellable: boolean;
  /** The driver seam's statement cancel, preferred over everything else. */
  readonly cancel: NativeCancel | undefined;
  /** The caller was interrupted before taking the result. */
  detached: boolean;
  cancelRequested: boolean;
  /** Still running after the cancel timeout; the connection is retired. */
  abandoned: boolean;
  /** Release owned by this acquisition until handed off, queued, or finalized. */
  cleanup: Cleanup | undefined;
}

/** A native release (`statement.close`, `reader.close`, `connection.close`). */
export interface Cleanup {
  readonly operation: SnowflakeOperationLabel;
  readonly options: ClassifyOptions;
  readonly run: NativeRun<void>;
}

/** What a cancel request may use, in order of preference. */
export interface CancelTarget {
  /** Driver seam cancel for the statement or connection in flight. */
  readonly cancel:
    | ((onSend: () => void) => Effect.Effect<void, SqlError>)
    | undefined;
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
   * Returns an effect that awaits this request, or `undefined` when none was
   * admitted. Its result determines whether the target can be reused:
   * `true` when none was sent or the one sent completed, `false` when one was
   * sent and did not complete (it may still land, so the session must run
   * nothing again).
   */
  readonly request: (
    target: CancelTarget
  ) => Effect.Effect<Effect.Effect<boolean> | undefined>;
}

/** Mutable per-connection state; owned by this module and the connection. */
export interface ConnectionState {
  status: ConnectionStatus;
  /** The native call in flight; absent when idle. */
  inFlight: InFlight | undefined;
  /** Snowflake's AUTOCOMMIT as last set through this connection. */
  autoCommit: boolean;
  /** Set once close starts; later operations fail with operation `closed`. */
  readonly closed: boolean;
  readonly closing: Latch.Latch;
  /** A call was abandoned: only deferred cleanup may touch the connection. */
  abandoned: boolean;
  /**
   * A cancel request for this session that may still reach the server. No
   * native call starts (and the pool lends nothing) until it ends.
   */
  cancelPending: Effect.Effect<boolean> | undefined;
  /** A cancel was sent and never completed: it may still land, so no call runs. */
  cancelUncertain: boolean;
  /** A stream holds the connection; other statements fail with `connection.busy`. */
  streaming: boolean;
  /** `CURRENT_SESSION()`, once known; digits only. */
  sessionId: string | undefined;
  /** The driver seam's connection cancel, if it provides one. */
  cancel: NativeCancel | undefined;
  /** Each call requests at most one cancel; the next call waits for it or the connection retires. */
  readonly seamIdle: Latch.Latch;
  readonly cancellation: Cancellation;
  readonly classify: ClassifyOptions;
  /** Native handles owned by the connection, including results not yet delivered. */
  readonly handles: Scope.Closeable;
  /** FIFO releases; a late acquisition goes ahead of its already queued parents. */
  readonly releases: MutableList.MutableList<Cleanup>;
  /** Open between batches; closing it gives one worker ownership of the releases. */
  readonly releasesIdle: Latch.Latch;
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
  get closed() {
    return this.closing.isOpen();
  },
  closing: Latch.makeUnsafe(),
  handles: Scope.makeUnsafe("sequential"),
  inFlight: undefined,
  releases: MutableList.make(),
  releasesIdle: Latch.makeUnsafe(true),
  seamIdle: Latch.makeUnsafe(true),
  sessionId: undefined,
  status: "healthy",
  streaming: false,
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

/**
 * Mark a validated connection healthy, unless something retired it (or made
 * it unusable) meanwhile, e.g. a failed release of the validation statement:
 * retirement is terminal. `true` when it may be lent.
 */
export const promoteUnsafe = (state: ConnectionState) => {
  if (
    state.status === "retired" ||
    state.closed ||
    state.abandoned ||
    state.cancelUncertain
  ) {
    retireUnsafe(state);

    return false;
  }

  state.status = "healthy";

  return true;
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
export const awaitCancelRequest = (
  state: ConnectionState
): Effect.Effect<void> =>
  Effect.suspend(() => {
    const pending = state.cancelPending;

    if (pending === undefined) {
      return Effect.void;
    }

    return pending.pipe(
      Effect.flatMap((completed) =>
        Effect.sync(() => {
          if (state.cancelPending === pending) {
            state.cancelPending = undefined;
          }

          if (!completed) {
            state.cancelUncertain = true;
            retireUnsafe(state);
          }
        })
      )
    );
  });

const usableAfterCancel = (state: ConnectionState) =>
  !(state.closed || state.abandoned || state.cancelUncertain);

// Decide whether to wait or start the driver in one step. Waking up is not permission to dispatch.
const dispatchWhenReady = <A>(
  state: ConnectionState,
  startNow: () => Effect.Effect<A, SqlError>,
  restore: (wait: Effect.Effect<void>) => Effect.Effect<void> = (wait) => wait,
  guard?: Effect.Effect<void, SqlError>
): Effect.Effect<A, SqlError> =>
  Effect.suspend(function attempt(): Effect.Effect<A, SqlError> {
    const dispatch = () => {
      if (state.cancelPending !== undefined) {
        return Effect.andThen(restore(awaitCancelRequest(state)), attempt);
      }

      if (!state.releasesIdle.isOpen() && usableAfterCancel(state)) {
        return Effect.andThen(restore(state.releasesIdle.await), attempt);
      }

      return startNow();
    };

    // Recheck the lease on each attempt; only the guard and dispatch decision need one turn.
    return guard === undefined
      ? dispatch()
      : guard.pipe(
          Effect.map(dispatch),
          Effect.provideService(PreventSchedulerYield, true),
          Effect.flatten
        );
  });

const takeCleanup = (call: InFlight) => {
  const { cleanup } = call;
  call.cleanup = undefined;

  return cleanup;
};

// A result that arrived for nobody joins the front of the release queue in
// the same synchronous step that makes it late (a detached call settles, or
// a settled call is detached), so no release queued after it (its statement,
// the connection) can overtake it, and none is lost.
const queueLateUnsafe = (state: ConnectionState, call: InFlight) => {
  const late = takeCleanup(call);

  if (late !== undefined) {
    MutableList.prepend(state.releases, late);
  }
};

// The native promise must be handled in the step that starts it. Its
// settlement also cannot wait for a fiber to run: a cancel or a queued release
// may otherwise act on stale ownership. No Effect runtime runs here.
const observeNative = <A>(
  run: NativeRun<A>,
  finish: (exit: Exit.Exit<A, unknown>) => void
) => {
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Promise rejection reasons have no guaranteed shape.
  const failed = (cause: unknown) => finish(Exit.fail(cause));

  const registration = Result.try(() => {
    // oxlint-disable-next-line promise/prefer-await-to-then -- Observe settlement directly, including after the waiting fiber is interrupted.
    void Promise.resolve(run()).then(
      (value) => finish(Exit.succeed(value)),
      failed
    );
  });

  if (Result.isFailure(registration)) {
    // Even Promise-returning driver methods can throw before returning.
    failed(registration.failure);
  }
};

const makeCall = (cancellable: boolean, cancel?: NativeCancel): InFlight => ({
  abandoned: false,
  cancel,
  cancelRequested: false,
  cancellable,
  cleanup: undefined,
  detached: false,
  settled: Deferred.makeUnsafe<undefined>(),
});

const start = <A>(
  state: ConnectionState,
  call: InFlight,
  run: NativeRun<A>,
  orphan?: Orphan<A>
) => {
  const result = Deferred.makeUnsafe<Exit.Exit<A, unknown>>();
  state.inFlight = call;

  observeNative(run, (exit) => {
    // Shutdown owns an undelivered handle even between settlement and caller resumption.
    if (Exit.isSuccess(exit) && orphan !== undefined) {
      call.cleanup = {
        operation: orphan.operation,
        options: state.classify,
        run: () => orphan.run(exit.value),
      };
    }

    if (call.detached || state.closed) {
      queueLateUnsafe(state, call);
    }

    // Cleared first: completing the latch can resume waiters synchronously.
    state.inFlight = undefined;
    Deferred.doneUnsafe(call.settled, Effect.undefined);
    Deferred.doneUnsafe(result, Effect.succeed(exit));
  });

  return result;
};

// A seam cancel works on this connection's native handles: track it from the
// moment it is invoked until its promise settles, whatever its caller's bound.
const trackSeam =
  (state: ConnectionState, call: InFlight, cancel: NativeCancel) =>
  (onSend: () => void): Effect.Effect<void, SqlError> =>
    Effect.callback((resume) => {
      // Check and send in one synchronous step.
      if (Deferred.isDoneUnsafe(call.settled)) {
        return resume(Effect.void);
      }

      state.seamIdle.closeUnsafe();
      onSend();

      observeNative(cancel, (exit) => {
        state.seamIdle.openUnsafe();
        resume(
          Effect.mapError(exit, (cause) =>
            classifyError(
              cause,
              SnowflakeOperation.StatementCancel,
              state.classify
            )
          )
        );
      });
    });

const requestCancel = (state: ConnectionState, call: InFlight) =>
  Effect.suspend(() => {
    if (call.cancelRequested || !call.cancellable) {
      return Effect.void;
    }

    // Publish the reuse barrier before registration can yield or start a native cancel.
    const pending = Deferred.makeUnsafe<boolean>();
    call.cancelRequested = true;
    state.cancelPending = Deferred.await(pending);
    const seam = call.cancel ?? state.cancel;

    return Effect.suspend(() =>
      state.cancellation.request({
        cancel: seam === undefined ? undefined : trackSeam(state, call, seam),
        sessionId: state.sessionId,
        settled: call.settled,
      })
    ).pipe(
      Effect.onExit((exit) =>
        Deferred.completeWith(
          pending,
          Exit.isSuccess(exit)
            ? (exit.value ?? Effect.succeed(true))
            : Effect.succeed(false)
        )
      ),
      Effect.asVoid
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
  const result = start(state, makeCall(false), cleanup.run);

  return Deferred.await(result).pipe(
    Effect.flatten,
    Effect.mapError((cause) =>
      classifyError(cause, cleanup.operation, cleanup.options)
    ),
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

/** `true` when a release may start now: nothing in flight, no seam cancel running. */
const idle = (state: ConnectionState) =>
  state.inFlight === undefined && state.seamIdle.isOpen();

// Detached, not scoped to the client: the release must still happen when the
// call settles after the client's scope closed, and nothing waits on it.
const drain = (state: ConnectionState) =>
  Effect.suspend(() => {
    if (!state.releasesIdle.closeUnsafe()) {
      return Effect.void;
    }

    const releaseNext = Effect.suspend(() => {
      if (state.inFlight !== undefined) {
        return Effect.as(Deferred.await(state.inFlight.settled), true);
      }

      if (!state.seamIdle.isOpen()) {
        return Effect.as(state.seamIdle.await, true);
      }

      // Select and start in the same step: a late reader can precede a queued statement.
      const job = MutableList.take(state.releases);

      if (job !== MutableList.Empty) {
        return Effect.as(startCleanup(state, job), true);
      }

      state.releasesIdle.openUnsafe();

      return Effect.succeed(false);
    });

    return releaseNext.pipe(
      Effect.repeat({ while: (more) => more }),
      Effect.forkDetach,
      Effect.asVoid
    );
  });

/**
 * Run a native release now, or after the call in flight (and any seam cancel
 * still using the connection) settles, in the background. Allowed on a closed
 * connection: releasing handles is what closing does.
 */
const releaseUnsafe = (state: ConnectionState, cleanup: Cleanup) => {
  if (
    idle(state) &&
    state.releasesIdle.isOpen() &&
    state.releases.length === 0
  ) {
    return startCleanup(state, cleanup);
  }

  MutableList.append(state.releases, cleanup);

  return drain(state);
};

export const release = (state: ConnectionState, cleanup: Cleanup) =>
  Effect.uninterruptible(Effect.suspend(() => releaseUnsafe(state, cleanup)));

// Releases a result that arrived for nobody (queued as the call settled, or
// now), before anything queued after it: a reader before its statement.
// Waits for it, unless it sits behind a seam cancel still running (that wait
// would hold up the interrupted caller without bound).
const runLate = (state: ConnectionState, call: InFlight) =>
  Effect.suspend(() => {
    queueLateUnsafe(state, call);

    if (state.releases.length === 0) {
      return Effect.void;
    }

    return Effect.andThen(
      drain(state),
      Effect.suspend(() =>
        state.seamIdle.isOpen() ? state.releasesIdle.await : Effect.void
      )
    );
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
    // The interrupt may have landed before the wait registered its finalizer.
    call.detached = true;
    quarantineUnsafe(state);

    return settleOrAbandon(state, call);
  });

/** A result to release when it arrives for nobody. */
export interface Orphan<A> {
  readonly operation: SnowflakeOperationLabel;
  readonly run: (value: A) => void | PromiseLike<void>;
  /** A delivered pooled handle remains owned by both the connection and the borrower. */
  readonly owner?: {
    readonly scope: Scope.Scope;
    readonly cleanup: (value: A) => Cleanup;
  };
}

export interface NativeCallOptions<A> {
  /** Synchronous lease/transaction check immediately before starting leased work. */
  readonly dispatchGuard?: Effect.Effect<void, SqlError>;
  /** The driver seam's statement cancel for this call. */
  readonly cancel?: NativeCancel | undefined;
  readonly orphan?: Orphan<A> | undefined;
  /**
   * Runs in the synchronous step that hands the value to the caller (e.g. to
   * register it as a handle), so no shutdown can run between the two.
   */
  readonly onDeliver?: ((value: A) => void) | undefined;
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
  run: NativeRun<A>,
  options: ClassifyOptions,
  extra: NativeCallOptions<A> = {}
): Effect.Effect<A, SqlError> =>
  Effect.uninterruptibleMask((restore) => {
    const call = makeCall(true, extra.cancel);
    const { dispatchGuard, orphan } = extra;

    const dispatch = () =>
      usable(state)
        ? Effect.succeed(start(state, call, run, orphan))
        : Effect.fail(closedError());

    // The transaction can end while waiting or acquiring a handle scope. Check and start in one turn.
    const invoke = Effect.gen(function* invokeNative() {
      const result = yield* dispatchWhenReady(
        state,
        dispatch,
        restore,
        dispatchGuard
      );

      return yield* restore(
        Effect.raceFirst(Deferred.await(result), state.closing.await)
      ).pipe(
        Effect.onInterrupt(() => interrupted(state, call)),
        Effect.flatMap((exit) => {
          if (exit === undefined || state.closed) {
            queueLateUnsafe(state, call);

            return Effect.fail(closedError());
          }

          if (Exit.isSuccess(exit)) {
            extra.onDeliver?.(exit.value);
            call.cleanup = orphan?.owner?.cleanup(exit.value);

            return Effect.succeed(exit.value);
          }

          return Effect.mapError(exit, (cause) =>
            classifyError(cause, operation, options)
          );
        }),
        Effect.tapError(() => Effect.sync(() => quarantineUnsafe(state)))
      );
    });

    if (orphan === undefined) {
      return invoke;
    }

    // Arm the finalizer before invoking the driver: settlement cannot wait for a fiber to run.
    return Effect.acquireUseRelease(
      Scope.fork(state.handles).pipe(
        Effect.tap((scope) =>
          Scope.addFinalizerExit(scope, () => {
            const job = takeCleanup(call);

            return job === undefined ? Effect.void : releaseUnsafe(state, job);
          })
        )
      ),
      () => invoke,
      (scope, exit) =>
        Exit.isSuccess(exit) && orphan.owner !== undefined
          ? Scope.provide(
              Effect.addFinalizer((closed) => Scope.close(scope, closed)),
              orphan.owner.scope
            )
          : Scope.close(scope, exit)
    );
  });

/** Synchronous native calls (`setAutoCommit`). Same guards, classification and quarantine. */
export const callNativeSync = <A>(
  state: ConnectionState,
  operation: SnowflakeOperationLabel,
  run: () => A,
  options: ClassifyOptions
): Effect.Effect<A, SqlError> =>
  dispatchWhenReady(state, () => {
    // Do not yield between checking the handle, touching it, and recording a failure.
    const result = usable(state)
      ? Result.try({
          catch: (cause) => classifyError(cause, operation, options),
          try: run,
        })
      : Result.fail(closedError());

    if (Result.isFailure(result)) {
      quarantineUnsafe(state);
    }

    return Effect.fromResult(result);
  });

/**
 * Close a connection in bounded time: fail waiting callers with `closed`,
 * cancel and wait (bounded) for a call in flight, release open handles (newest
 * first), then the connection itself. A call still running after the wait is
 * abandoned and every release waits for it in the background.
 */
export const shutdown = (
  state: ConnectionState,
  connection: Cleanup,
  wakePermitWaiters = Effect.void
) =>
  Effect.gen(function* closeConnection() {
    retireUnsafe(state);
    const pending = state.inFlight;
    // Capture the call and stop admission in one step, before waking any borrower.
    state.closing.openUnsafe();
    yield* wakePermitWaiters;

    if (pending !== undefined) {
      yield* settleOrAbandon(state, pending);
    }

    yield* Scope.close(state.handles, Exit.void);
    yield* release(state, connection);

    // Nothing is left running: the queued releases finish promptly, so wait
    // for them. After an abandoned call, or behind a seam cancel still
    // running, they wait for it in the background.
    if (!state.abandoned && state.seamIdle.isOpen()) {
      yield* state.releasesIdle.await;
    }
  }).pipe(Effect.uninterruptible);
