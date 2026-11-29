import type { Method } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Latch,
  Predicate,
  Ref,
  Scope,
} from "effect";
import { HttpServerRequest } from "effect/http";
import { PreventSchedulerYield } from "effect/Scheduler";

import type {
  EffectMiddlewareOptions,
  FailureReport,
} from "./effect-middleware.ts";
import { executionKey, ExecutionPhase } from "./execution.ts";
import type { ExecutionCapability } from "./execution.ts";
import {
  projectFailure,
  middlewareFailure,
  runtimeFailure,
} from "./failure.server.ts";
import { ownFailure } from "./provenance.server.ts";

interface Operation {
  readonly method: Method;
  readonly serverFnMeta: FailureReport["serverFnMeta"];
}

const revocationCause = () =>
  Cause.die(new Error("Effect execution outlived its native handler"));

const skippedDispatch = Symbol("skippedDispatch");

/**
 * Lend a request-local execution capability to the native middleware chain.
 *
 * Runtime configuration is resolved only when the generated handler calls `run`.
 * Decoding and business work share a Scope and operation span; both close before
 * failure projection and reporting. Request cancellation interrupts that work,
 * while cleanup and rejection processing are awaited before returning to Start.
 * The application's runtime remains application-owned.
 *
 * @param options - Execution configuration and trusted fallback rejection.
 * @param operation - Native function metadata used for tracing and reporting.
 * @param context - Incoming native context, checked for conflicting ownership.
 * @param continueMiddleware - Continue the native chain with the new capability.
 * @returns The native middleware result, or a rejection selected by the boundary.
 * @internal
 */
export const execute = Effect.fnUntraced(function* execute<
  R,
  RuntimeError,
  P extends object,
  F extends object,
  Output,
>(
  options: EffectMiddlewareOptions<R, RuntimeError, P, F>,
  operation: Operation,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- This native framework context is inspected only for conflicting execution ownership.
  context: unknown,
  continueMiddleware: (context: ExecutionCapability<R>) => Promise<Output>
) {
  const { fallbackFailure } = options;

  const reject = <E>(cause: Cause.Cause<E>) =>
    Effect.fail(runtimeFailure(fallbackFailure, cause));

  const [request, conflict] = yield* Effect.try(
    () => [getRequest(), Predicate.hasProperty(context, executionKey)] as const
  ).pipe(Effect.catch((error) => reject(Cause.fail(error.cause))));

  if (conflict) {
    return yield* reject(
      Cause.fail(
        new Error(
          "Multiple Effect middleware owners cannot execute one server function"
        )
      )
    );
  }

  const runCallback = Effect.runPromiseWith(yield* Effect.context<never>());
  const middlewareSignal = yield* Effect.abortSignal;
  const stopped = yield* Deferred.make<"disconnected" | "revoked">();
  const stopReason = Deferred.await(stopped);
  yield* Effect.addFinalizer(() => Deferred.succeed(stopped, "revoked"));

  const rejectRevoked = Effect.suspend(() => reject(revocationCause()));

  const rejectDisconnected = Effect.suspend(() => reject(Cause.interrupt()));

  const rejectStopped = stopReason.pipe(
    Effect.flatMap((reason) =>
      reason === "revoked" ? rejectRevoked : rejectDisconnected
    )
  );

  const isStopped = () =>
    Deferred.isDoneUnsafe(stopped) || request.signal.aborted;

  const denyStopped = () =>
    Deferred.isDoneUnsafe(stopped) ? rejectStopped : rejectDisconnected;

  const requireActive = Effect.suspend(() => {
    // Calls after scope exit have outlived the handler even if disconnect happened first.
    if (middlewareSignal.aborted) {
      return rejectRevoked;
    }

    return isStopped() ? denyStopped() : Effect.void;
  });

  const capability: ExecutionCapability<R> = {
    [executionKey]: {
      run: (program) =>
        runCallback(
          Effect.gen(function* runHandler() {
            yield* requireActive;

            // Resolve lazily: native middleware can reject or replace the handler without acquiring the runtime.
            const configuration = yield* Effect.raceFirst(
              rejectStopped,
              // A delayed contender must check permission in the same step that invokes user code.
              Effect.tryPromise((signal) =>
                Promise.resolve(
                  isStopped() ? skippedDispatch : options.resolve(signal)
                )
              ).pipe(Effect.catch((error) => reject(Cause.fail(error.cause))))
            );

            if (configuration === skippedDispatch) {
              return yield* denyStopped();
            }

            yield* requireActive;

            const admitted = yield* Latch.make();
            const phase = yield* Ref.make<FailureReport["phase"]>("execution");

            let revokedDuringWork = false;

            const runBody = Effect.scopedWith((lifetime) =>
              Effect.gen(function* runOwnedBody() {
                let exitedWhileActive = false;

                // Arm the interrupt before admission; only the listener bypasses scheduler yields.
                const listenForStop = Effect.withFiber((body) =>
                  stopReason.pipe(
                    Effect.andThen(() =>
                      exitedWhileActive ? Effect.void : Fiber.interrupt(body)
                    ),
                    Effect.forkIn(lifetime, { startImmediately: true }),
                    Effect.provideService(PreventSchedulerYield, true)
                  )
                );

                const body = yield* Effect.forkIn(
                  listenForStop.pipe(
                    Effect.andThen(requireActive),
                    Effect.andThen(
                      Effect.provideService(program, ExecutionPhase, phase)
                    ),
                    Effect.onExit(() => {
                      exitedWhileActive = !Deferred.isDoneUnsafe(stopped);

                      return Effect.void;
                    })
                  ),
                  lifetime,
                  { startImmediately: true }
                );

                const exit = yield* Fiber.await(body);

                if (exitedWhileActive || !(yield* Deferred.isDone(stopped))) {
                  return yield* exit;
                }

                revokedDuringWork = (yield* stopReason) === "revoked";

                if (!revokedDuringWork && Exit.hasInterrupts(exit)) {
                  return yield* exit;
                }

                // Uninterruptible handlers can exit without an interrupt reason.
                const cause = revokedDuringWork
                  ? revocationCause()
                  : Cause.interrupt();

                return yield* Effect.failCause(
                  Exit.isFailure(exit)
                    ? Cause.combine(cause, exit.cause)
                    : cause
                );
              })
            );

            const scopedOperation = Effect.scoped(runBody).pipe(
              Effect.withSpan(operation.serverFnMeta.name, {
                attributes: {
                  "rpc.boundary": "server-function",
                  "rpc.method": operation.method,
                },
              })
            );

            const supervisedOperation = Effect.uninterruptibleMask((restore) =>
              Effect.gen(function* superviseOperation() {
                yield* admitted.open;

                // Cancellation interrupts the operation; cleanup and failure projection are awaited.
                const operationExit = yield* Effect.exit(
                  restore(scopedOperation)
                );

                if (Exit.isSuccess(operationExit)) {
                  if (
                    request.signal.aborted &&
                    (yield* stopReason) === "disconnected"
                  ) {
                    return yield* Effect.exit(rejectDisconnected);
                  }

                  return operationExit;
                }

                if (revokedDuringWork) {
                  return Exit.fail(
                    runtimeFailure(fallbackFailure, operationExit.cause)
                  );
                }

                const projectionExit = yield* Effect.exit(
                  projectFailure(
                    operationExit.cause,
                    yield* Ref.get(phase),
                    configuration,
                    fallbackFailure,
                    operation.serverFnMeta
                  )
                );

                const rejection = Exit.isSuccess(projectionExit)
                  ? projectionExit.value
                  : ownFailure(
                      { ...fallbackFailure },
                      "native",
                      operationExit.cause
                    );

                return Exit.fail(rejection);
              })
            ).pipe(
              Effect.provideService(
                HttpServerRequest.HttpServerRequest,
                HttpServerRequest.fromWeb(request)
              )
            );

            const runner = yield* Scope.fork(yield* Scope.Scope);
            const signal = yield* Scope.provide(Effect.abortSignal, runner);
            let revokedBeforeAdmission = false;

            const stopRunner = Effect.gen(function* observeLifetime() {
              const reason = yield* stopReason;

              // After admission only the body is interrupted; the runner owns cleanup and projection.
              if (admitted.isOpen()) {
                return;
              }

              revokedBeforeAdmission = reason === "revoked";
              yield* Scope.close(runner, Exit.void);
            });

            yield* Effect.forkScoped(stopRunner, { startImmediately: true });

            // Await the actual runner Exit even after signalling cancellation.
            const runtimeExit = yield* Effect.tryPromise(() =>
              Promise.resolve(
                isStopped()
                  ? skippedDispatch
                  : configuration.runPromiseExit(supervisedOperation, {
                      signal,
                    })
              )
            ).pipe(Effect.orElseSucceed((failure) => Exit.die(failure.cause)));

            if (runtimeExit === skippedDispatch) {
              return yield* denyStopped();
            }

            if (revokedBeforeAdmission) {
              return yield* rejectRevoked;
            }

            if (Exit.isFailure(runtimeExit)) {
              return yield* reject(runtimeExit.cause);
            }

            return yield* runtimeExit.value;
          }).pipe(Effect.scoped)
        ),
    },
  };

  const handleFault = (fault: Cause.UnknownError) =>
    middlewareFailure(fallbackFailure, fault.cause);

  if (request.signal.aborted) {
    return yield* rejectDisconnected;
  }

  request.signal.addEventListener(
    "abort",
    () => Deferred.doneUnsafe(stopped, Effect.succeed("disconnected")),
    { once: true, signal: middlewareSignal }
  );

  const output = yield* Effect.tryPromise(() =>
    continueMiddleware(capability)
  ).pipe(Effect.mapError(handleFault));

  const unexecuted = yield* Effect.try(
    () =>
      Predicate.hasProperty(output, "result") && Effect.isEffect(output.result)
  ).pipe(Effect.mapError(handleFault));

  if (unexecuted) {
    return yield* reject(
      Cause.fail(
        new Error(
          "Missing effectServerFns() Vite plugin: the handler returned an unexecuted Effect"
        )
      )
    );
  }

  return output;
}, Effect.scoped);
