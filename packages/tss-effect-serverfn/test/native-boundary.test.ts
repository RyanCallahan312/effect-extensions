import { getEventListeners } from "node:events";

import { describe, it } from "@effect/vitest";
import { sleepWitness } from "@extensions/tooling/sleep-witness";
import { createMiddleware } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { notFound, redirect } from "@tanstack/router-core";
import {
  Cause,
  Result,
  identity,
  Context,
  Clock,
  Deferred,
  Duration,
  Effect,
  ErrorReporter,
  Exit,
  Fiber,
  FiberSet,
  Latch,
  Layer,
  Option,
  Schema,
  SchemaTransformation,
  Scope,
  Tracer,
} from "effect";
import { constVoid } from "effect/Function";
import { HttpServerRequest } from "effect/http";
import { MixedScheduler, Scheduler } from "effect/Scheduler";
import { TestClock } from "effect/testing";
import { expect } from "vitest";

import { execute } from "../src/boundary.server.ts";
import { effectHandler } from "../src/compiler-runtime.ts";
import { createEffectMiddleware } from "../src/effect-middleware.ts";
import type { FailureReport } from "../src/effect-middleware.ts";
import { executionKey } from "../src/execution.ts";
import type { ExecutionCapability } from "../src/execution.ts";
import {
  acceptServerFnErrorEvent,
  getServerFnFailureCause,
  getServerFnFailureDisposition,
} from "../src/provenance.server.ts";
import {
  fallback,
  makeTestRuntime,
  runHandlerThenNext,
  runProgramEffect,
} from "./effect-fixture.ts";
import { tryNative, nativeFailure } from "./native-failure.ts";
import { executeEffect, leaf } from "./tanstack-start-fixture.ts";

class Missing extends Schema.TaggedError<
  Missing,
  { readonly brand: unique symbol }
>()("Missing", { message: Schema.String }) {}

const fromNativePromise = <A>(call: () => Promise<A>) =>
  tryNative(call).pipe(Effect.mapError(nativeFailure));

const captureScheduledBoundary = Effect.fnUntraced(
  function* captureScheduledBoundary(
    scheduler: Scheduler,
    returnWhen: Effect.Effect<unknown>,
    request?: Request,
    programScheduler?: Scheduler
  ) {
    const captured = yield* Deferred.make<ExecutionCapability<never>>();
    const run = yield* FiberSet.makeRuntimePromise();
    const runBoundary = yield* FiberSet.makeRuntimePromise();
    const executeProgram = yield* FiberSet.makeRuntimePromise();

    const runProgram = async <A, E>(
      work: Effect.Effect<A, E>,
      options?: Effect.RunOptions
    ) => await executeProgram(Effect.exit(work), options);

    const starts: string[] = [];

    const runPromiseExit: typeof runProgram = async (program, options) => {
      starts.push("runner");

      return await runProgram(program, {
        ...options,
        scheduler: programScheduler,
      });
    };

    const middleware = createMiddleware({ type: "function" }).server(
      async ({ context, method, serverFnMeta, next }) =>
        await runBoundary(
          execute(
            {
              fallbackFailure: fallback,
              resolve: () => {
                starts.push("resolve");

                return { runPromiseExit };
              },
            },
            { method, serverFnMeta },
            context,
            async (capability) =>
              await run(
                Deferred.succeed(captured, capability).pipe(
                  Effect.andThen(returnWhen),
                  Effect.andThen(() => fromNativePromise(next))
                )
              )
          ).pipe(Effect.provideService(Scheduler, scheduler))
        )
    );

    const owner = yield* Effect.forkScoped(
      executeEffect([middleware], request)
    );

    const capability = yield* Deferred.await(captured);

    return { capability, owner, starts };
  }
);

const forkRequest = <A, E>(
  run: (request: Request) => Effect.Effect<A, E, Scope.Scope>,
  release: Deferred.Deferred<true>
) =>
  Effect.acquireRelease(
    Effect.gen(function* startRequest() {
      const scope = yield* Scope.fork(yield* Scope.Scope);
      const signal = yield* Scope.provide(Effect.abortSignal, scope);
      const disconnect = Scope.close(scope, Exit.void);

      const fiber = yield* run(
        new Request("http://localhost", { signal })
      ).pipe(
        Effect.uninterruptible,
        Effect.forkScoped({ startImmediately: true })
      );

      return { disconnect, fiber };
    }),
    ({ disconnect }) =>
      // Unblock the request before the scope waits for its fiber.
      disconnect.pipe(Effect.andThen(Deferred.succeed(release, true)))
  );

describe("native execution boundary", () => {
  it.effect.prop(
    "keeps nested diagnostics and delivery ownership local to each concurrent failure",
    {
      requestIds: Schema.Tuple([Schema.Int, Schema.Int]),
      details: Schema.Array(Schema.String),
      label: Schema.String,
    },
    ({ requestIds, details, label }) =>
      Effect.gen(function* concurrentFailures() {
        const runtime = yield* makeTestRuntime(Layer.empty);

        const publicError = Schema.Struct({
          code: Schema.Literal("DENIED"),
          issues: Schema.Array(Schema.Struct({ label: Schema.String })),
        });

        const failures = requestIds.map((id) => ({
          code: "DENIED",
          id,
          issues: [{ label, privateDetails: details }],
          stack: "sensitive",
        }));

        const outputs = yield* Effect.forEach(
          failures,
          (failure) =>
            runProgramEffect(runtime, Effect.fail(failure), { publicError }),
          { concurrency: 2 }
        );

        const [first, second] = outputs;
        expect(first?.error).not.toBe(second?.error);

        for (const [index, output] of outputs.entries()) {
          const original = failures[index];
          const cause = getServerFnFailureCause(output.error) ?? Cause.empty;

          expect(output.error).toStrictEqual({
            code: "DENIED",
            issues: [{ label }],
          });
          expect(Option.getOrUndefined(Cause.findErrorOption(cause))).toBe(
            original
          );
          expect(acceptServerFnErrorEvent(output.error)).toBe(true);
          expect(acceptServerFnErrorEvent(output.error)).toBe(false);
        }
      }),
    { arbitrary: { seed: 42, runs: 64 } }
  );

  it.effect(
    "encodes native tagged errors and keeps their Cause server-local",
    () =>
      Effect.gen(function* nativeTaggedError() {
        const runtime = yield* makeTestRuntime(Layer.empty);
        const original = new Missing({ message: "Not found" });

        const first = yield* runProgramEffect(runtime, Effect.fail(original), {
          publicError: Missing,
        });

        const second = yield* runProgramEffect(runtime, Effect.fail(original), {
          publicError: Missing,
        });

        expect(first.error).toEqual(
          yield* Schema.encodeEffect(Missing)(original)
        );
        expect(second.error).not.toBe(first.error);
        expect(
          Cause.findErrorOption(
            getServerFnFailureCause(first.error) ?? Cause.empty
          )
        ).toEqual(Option.some(original));
        expect(getServerFnFailureDisposition(first.error)).toEqual({
          capture: true,
          handled: false,
        });
        expect(acceptServerFnErrorEvent(first.error)).toBe(true);
        expect(acceptServerFnErrorEvent(first.error)).toBe(false);
        expect(acceptServerFnErrorEvent(second.error)).toBe(true);
      })
  );

  it.effect(
    "never publishes arbitrary tags, defects, or competing Causes",
    () =>
      Effect.gen(function* competingCauses() {
        const runtime = yield* makeTestRuntime(Layer.empty);
        const original = new Missing({ message: "private" });

        const causes = [
          Cause.die(original),
          Cause.combine(Cause.fail(original), Cause.die("private")),
          Cause.combine(Cause.fail(original), Cause.interrupt()),
        ];

        const unapproved = yield* runProgramEffect(
          runtime,
          Effect.fail(original)
        );

        expect(unapproved.error).toEqual(fallback);

        yield* Effect.forEach(
          causes,
          (cause) =>
            Effect.gen(function* checkCause() {
              const result = yield* runProgramEffect(
                runtime,
                Effect.failCause(cause),
                {
                  publicError: Missing,
                }
              );

              expect(result.error).toEqual(fallback);

              const observed =
                getServerFnFailureCause(result.error) ?? Cause.empty;

              expect(observed.reasons).toHaveLength(cause.reasons.length);
              expect(Cause.findErrorOption(observed)).toEqual(
                Cause.findErrorOption(cause)
              );
              expect(Cause.hasDies(observed)).toBe(Cause.hasDies(cause));
              expect(Cause.hasInterrupts(observed)).toBe(
                Cause.hasInterrupts(cause)
              );
            }),
          { concurrency: causes.length, discard: true }
        );
      })
  );

  it.effect(
    "does not expose runtime acquisition failures through the business codec",
    () =>
      Effect.gen(function* runtimeAcquisitionFailure() {
        const original = new Missing({ message: "private layer acquisition" });

        const runtime = yield* makeTestRuntime(
          Layer.effectDiscard(Effect.fail(original))
        );

        const result = yield* runProgramEffect(runtime, Effect.succeed(42), {
          publicError: Missing,
        });

        expect(result.error).toEqual(fallback);
        expect(getServerFnFailureCause(result.error)).toEqual(
          Cause.fail(original)
        );
      })
  );

  it.effect.each([false, true])(
    "encodes with application services after cleanup (fault=%s)",
    (fault) =>
      Effect.gen(function* encodeAfterCleanup() {
        class Messages extends Context.Service<Messages, string>()(
          "test/Messages"
        ) {}

        const runtime = yield* makeTestRuntime(
          Layer.succeed(Messages, "Approved")
        );

        const original = new Missing({ message: "private source" });
        const reports: FailureReport[] = [];
        let closed = false;
        const closedAtEncoding: boolean[] = [];

        const codec = Schema.Struct({
          code: Schema.String,
          message: Schema.String,
        }).pipe(
          Schema.decodeTo(
            Missing,
            SchemaTransformation.transformEffect({
              decode: (encoded: {
                readonly code: string;
                readonly message: string;
              }) =>
                Effect.succeed(
                  Schema.encodeSync(Missing)(
                    new Missing({ message: encoded.message })
                  )
                ),
              encode: () =>
                Effect.gen(function* encodePublic() {
                  closedAtEncoding.push(closed);

                  if (fault) {
                    return yield* Effect.fail("private encoding failure").pipe(
                      Effect.orDie
                    );
                  }

                  const message = yield* Messages;

                  return { code: "MISSING", message };
                }),
            })
          )
        );

        const program = Effect.gen(function* businessFailure() {
          yield* Effect.acquireRelease(Effect.void, () =>
            Effect.sync(() => {
              closed = true;
            })
          );

          return yield* original;
        });

        const output = yield* runProgramEffect(runtime, program, {
          publicError: codec,
          reportFailure: (report) =>
            Effect.sync(() => {
              reports.push(report);
            }),
        });

        expect(output.error).toEqual(
          fault ? fallback : { code: "MISSING", message: "Approved" }
        );
        expect(
          Cause.findErrorOption(
            getServerFnFailureCause(output.error) ?? Cause.empty
          )
        ).toEqual(Option.some(original));
        expect(closedAtEncoding).toEqual([true]);
        expect(reports).toHaveLength(1);
        expect(Cause.hasDies(reports[0]?.processingCause ?? Cause.empty)).toBe(
          fault
        );
      })
  );

  it.effect.each([
    new Response("Denied", { status: 403 }),
    redirect({ href: "/login" }),
    notFound(),
  ])("preserves native typed control flow", (flow) =>
    Effect.gen(function* nativeControlFlow() {
      const reports: FailureReport[] = [];
      const runtime = yield* makeTestRuntime(Layer.empty);

      const result = yield* runProgramEffect(runtime, Effect.fail(flow), {
        reportFailure: (report) =>
          Effect.sync(() => {
            reports.push(report);
          }),
      });

      expect(result.error).toBe(flow);
      expect(reports).toEqual([]);

      const defect = yield* runProgramEffect(
        runtime,
        Effect.fail(flow).pipe(Effect.orDie)
      );

      expect(defect.error).toEqual(fallback);
    })
  );

  it.effect(
    "preserves the original cause when copying an approved record throws",
    () =>
      Effect.gen(function* failedProjection() {
        const runtime = yield* makeTestRuntime(Layer.empty);

        let reads = 0;

        const failure = {
          get code(): string {
            reads += 1;
            throw new Error("private projection fault");
          },
        };

        const publicError = Schema.declare<typeof failure>(
          (value): value is typeof failure => value === failure
        );

        const output = yield* runProgramEffect(runtime, Effect.fail(failure), {
          publicError,
        });

        expect(reads).toBe(1);
        expect(output.error).toEqual(fallback);
        expect(getServerFnFailureDisposition(output.error)).toEqual({
          capture: true,
          handled: false,
        });
        const reason = getServerFnFailureCause(output.error)?.reasons[0];
        expect(
          reason && Cause.isFailReason(reason) ? reason.error : undefined
        ).toBe(failure);
      })
  );

  it.effect.each(["execution", "preparation"])(
    "guards hostile %s failures without losing diagnostics",
    (phase) =>
      Effect.gen(function* hostileFailure() {
        const fault = {
          get isNotFound(): boolean {
            throw new Error("private getter");
          },
        };

        const runtime = yield* makeTestRuntime(Layer.empty);

        const boundary = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: () => ({ runPromiseExit: runtime.runPromiseExit }),
        });

        const result = yield* phase === "execution"
          ? runProgramEffect(runtime, Effect.fail(fault))
          : executeEffect([
              boundary,
              createMiddleware({ type: "function" }).server(() =>
                Result.getOrThrowWith(Result.fail(fault), identity)
              ),
            ]);

        expect(result.error).toEqual(fallback);
        const reason = getServerFnFailureCause(result.error)?.reasons[0];
        expect(
          reason && Cause.isFailReason(reason) ? reason.error : undefined
        ).toBe(fault);
      })
  );

  it.effect(
    "does not acquire a runtime for native preparation failure or replacement output",
    () =>
      Effect.gen(function* lazyRuntime() {
        let resolves = 0;
        const runtime = yield* makeTestRuntime(Layer.empty);

        const boundary = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: () => {
            resolves += 1;

            return { runPromiseExit: runtime.runPromiseExit };
          },
        });

        const failure = new Error("native validation");

        const invalid = yield* executeEffect([
          boundary,
          leaf("replacement"),
          createMiddleware({ type: "function" }).server(() => {
            throw failure;
          }),
        ]);

        expect(invalid.error).toEqual(fallback);
        expect(
          Cause.squash(getServerFnFailureCause(invalid.error) ?? Cause.empty)
        ).toBe(failure);

        const replacement = yield* executeEffect([
          boundary,
          leaf("replacement"),
        ]);

        expect(replacement.result).toBe("replacement");
        expect(resolves).toBe(0);
      })
  );

  it.effect.each(["configuration", "runner", "middleware"])(
    "allows native control flow only from middleware, not %s faults",
    (stage) =>
      Effect.gen(function* controlFlowOrigin() {
        const controlFlow = redirect({ href: "/private" });
        const runtime = yield* makeTestRuntime(Layer.empty);

        const runMiddleware = yield* FiberSet.makeRuntimePromise();

        let executed = false;

        const program = Effect.sync(() => {
          executed = true;

          return "executed";
        });

        const boundary = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: () => {
            if (stage === "configuration") {
              return Result.getOrThrowWith(Result.fail(controlFlow), identity);
            }

            return {
              runPromiseExit:
                stage === "runner"
                  ? async (): Promise<never> =>
                      await runMiddleware(Effect.fail(controlFlow))
                  : runtime.runPromiseExit,
            };
          },
        });

        const handler = createMiddleware({ type: "function" })
          .middleware([boundary])
          .server(
            async ({ context, next }) =>
              await runMiddleware(
                stage === "middleware"
                  ? Effect.fail(controlFlow)
                  : runHandlerThenNext(
                      async () => await context[executionKey].run(program),
                      next
                    )
              )
          );

        const output = yield* executeEffect([handler]);
        expect(executed).toBe(false);

        if (stage === "middleware") {
          expect(output.error).toBe(controlFlow);
        } else {
          expect(output.error).toEqual(fallback);
          const cause = getServerFnFailureCause(output.error) ?? Cause.empty;
          expect(Cause.squash(cause)).toBe(controlFlow);
          expect(Cause.hasDies(cause)).toBe(stage === "runner");
        }
      })
  );

  it.effect(
    "rejects conflicting owners and missing lowering before executing business work",
    () =>
      Effect.gen(function* conflictingOwners() {
        let executed = false;
        const runtime = yield* makeTestRuntime(Layer.empty);

        const make = () =>
          createEffectMiddleware({
            fallbackFailure: fallback,
            resolve: () => ({ runPromiseExit: runtime.runPromiseExit }),
          });

        const conflict = yield* executeEffect([
          make(),
          make(),
          leaf(
            Effect.sync(() => {
              executed = true;
            })
          ),
        ]);

        expect(conflict.error).toEqual(fallback);

        const missing = yield* executeEffect([
          make(),
          leaf(
            Effect.sync(() => {
              executed = true;
            })
          ),
        ]);

        expect(missing.error).toEqual(fallback);
        expect(
          Cause.pretty(getServerFnFailureCause(missing.error) ?? Cause.empty)
        ).toContain("effectServerFns");
        expect(executed).toBe(false);
      })
  );

  it.effect("provides isolated native HTTP request services", () =>
    Effect.gen(function* isolatedRequests() {
      const runtime = yield* makeTestRuntime(Layer.empty);

      const program = HttpServerRequest.HttpServerRequest.pipe(
        Effect.map((request) => request.headers["x-request-id"])
      );

      const result = yield* Effect.forEach(
        ["first", "second"],
        (id) =>
          runProgramEffect(
            runtime,
            program,
            {},
            new Request("http://localhost", { headers: { "x-request-id": id } })
          ),
        { concurrency: 2 }
      );

      expect(result.map((output) => output.result)).toEqual([
        "first",
        "second",
      ]);
    })
  );

  it.effect(
    "fails closed when intervening middleware drops the execution capability",
    () =>
      Effect.gen(function* droppedContext() {
        const runtime = yield* makeTestRuntime(Layer.empty);
        let resolved = false;

        const owner = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: () => {
            resolved = true;

            return { runPromiseExit: runtime.runPromiseExit };
          },
        });

        const handle = effectHandler(() => Effect.succeed("private"));

        const target = createMiddleware({ type: "function" })
          .middleware([owner])
          .server(async ({ context, next, data }) => {
            const forwarded = { ...context };
            Reflect.deleteProperty(forwarded, executionKey);
            const result = await handle({ context: forwarded, data });

            return { ...(await next()), result };
          });

        const output = yield* executeEffect([target]);
        expect(output.error).toEqual(fallback);
        expect(
          Cause.pretty(getServerFnFailureCause(output.error) ?? Cause.empty)
        ).toContain("Effect server functions require createEffectMiddleware");
        expect(resolved).toBe(false);
      })
  );

  it.effect.each(["success", "failure"])(
    "releases the request's abort listener before Start resumes after %s",
    (outcome) =>
      Effect.gen(function* detachAbortHandler() {
        const observations: number[] = [];

        const observer = createMiddleware({ type: "function" }).server(
          async ({ next }) => {
            const { signal } = getRequest();
            observations.push(getEventListeners(signal, "abort").length);

            try {
              return await next();
            } finally {
              observations.push(getEventListeners(signal, "abort").length);
            }
          }
        );

        const runtime = yield* makeTestRuntime(Layer.empty);

        const owner = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: () => ({ runPromiseExit: runtime.runPromiseExit }),
        });

        const target = createMiddleware({ type: "function" })
          .middleware([owner])
          .server(async ({ context, next }) => {
            const result = await context[executionKey].run(
              outcome === "success"
                ? Effect.succeed(42)
                : Effect.fail("private")
            );

            return { ...(await next()), result };
          });

        const output = yield* executeEffect([observer, target]);
        expect(output.error ?? output.result).toEqual(
          outcome === "success" ? 42 : fallback
        );
        expect(observations).toHaveLength(2);
        expect(observations[1]).toEqual(observations[0]);
      })
  );

  it.effect.each(["connected", "disconnected"])(
    "revokes the execution capability when %s native middleware returns",
    (connectionState) =>
      Effect.gen(function* revokedCapability() {
        const captured = yield* Deferred.make<ExecutionCapability<never>>();

        const connection = yield* Scope.fork(yield* Scope.Scope);

        const request = new Request("http://localhost", {
          signal: yield* Scope.provide(Effect.abortSignal, connection),
        });

        let resolved = false;
        const emptyRuntime = yield* makeTestRuntime(Layer.empty);

        const boundary = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: () => {
            resolved = true;

            return { runPromiseExit: emptyRuntime.runPromiseExit };
          },
        });

        const handler = createMiddleware({ type: "function" })
          .middleware([boundary])
          .server(async ({ context, next }) => {
            Deferred.doneUnsafe(captured, Effect.succeed(context));

            if (connectionState === "disconnected") {
              Scope.closeUnsafe(connection, Exit.void);
            }

            return await next();
          });

        const output = yield* executeEffect([handler], request);
        expect(output.error).toBeUndefined();
        const capability = yield* Deferred.await(captured);

        const rejection = yield* tryNative(
          async () =>
            await capability[executionKey].run(Effect.succeed("too late"))
        ).pipe(Effect.flip);

        expect(rejection.cause).toEqual(fallback);
        expect(
          Cause.pretty(getServerFnFailureCause(rejection.cause) ?? Cause.empty)
        ).toContain("outlived its native handler");
        expect(resolved).toBe(false);
      })
  );

  it.effect(
    "refuses new calls while revocation is notifying an active handler",
    () =>
      Effect.gen(function* reenterDuringRevocation() {
        const entered = yield* Latch.make();
        const revoking = yield* Deferred.make<true>();
        const scheduler = new MixedScheduler();

        const { capability, owner, starts } = yield* captureScheduledBoundary(
          scheduler,
          entered.await
        );

        const first = yield* Effect.forkScoped(
          tryNative(
            async () =>
              await capability[executionKey].run(
                entered.open.pipe(
                  Effect.andThen(Effect.never),
                  Effect.onInterrupt(() => Deferred.succeed(revoking, true))
                )
              )
          ).pipe(Effect.flip)
        );

        // Deferred wakes this caller inline during notification, before middleware can finish revoking.
        yield* Deferred.await(revoking);

        // Delay the first race contender once; admission cannot rely on the stop waiter winning.
        let caller: Fiber.Fiber<unknown, unknown> | undefined;
        scheduler.shouldYield = (fiber) => {
          caller ??= fiber;

          if (fiber === caller) {
            return false;
          }

          scheduler.shouldYield = () => false;

          return true;
        };

        const late = yield* tryNative(async () => {
          await capability[executionKey].run(
            Effect.sync(() => {
              starts.push("handler");
            })
          );
        }).pipe(Effect.flip);

        expect(late.cause).toEqual(fallback);
        expect(
          Cause.pretty(getServerFnFailureCause(late.cause) ?? Cause.empty)
        ).toContain("outlived its native handler");
        expect(starts).toEqual(["resolve", "runner"]);
        expect((yield* Fiber.join(first)).cause).toEqual(fallback);
        expect((yield* Fiber.join(owner)).error).toBeUndefined();
      })
  );

  it.effect.each(["revocation", "disconnect followed by revocation"])(
    "skips configuration when %s occurs between admission and resolver dispatch",
    (reason) =>
      Effect.gen(function* revokeBeforeResolve() {
        const finish = yield* Latch.make();
        const scheduler = new MixedScheduler("async", () => constVoid);
        const connection = yield* Scope.fork(yield* Scope.Scope);

        const request = new Request("http://localhost", {
          signal: yield* Scope.provide(Effect.abortSignal, connection),
        });

        const { capability, owner, starts } = yield* captureScheduledBoundary(
          scheduler,
          finish.await,
          request
        );

        const held: Fiber.Fiber<unknown, unknown>[] = [];
        let caller: Fiber.Fiber<unknown, unknown> | undefined;
        scheduler.shouldYield = (fiber) => {
          caller ??= fiber;

          if (fiber === caller || held.length === 2) {
            return false;
          }

          held.push(fiber);

          return true;
        };

        const pending = yield* Effect.forkChild(
          tryNative(
            async () =>
              await capability[executionKey].run(
                Effect.sync(() => starts.push("handler"))
              )
          ).pipe(Effect.flip),
          { startImmediately: true }
        );

        // Both race fibers exist: the caller has passed admission, but neither contender ran.
        const [stop, resolver] = held;

        if (stop === undefined || resolver === undefined) {
          expect.fail("Configuration race did not start");
        }

        if (reason === "disconnect followed by revocation") {
          yield* Scope.close(connection, Exit.void);
        }

        yield* finish.open;
        expect((yield* Fiber.join(owner)).error).toBeUndefined();
        resolver.currentDispatcher.flush();
        yield* Fiber.await(resolver);
        stop.currentDispatcher.flush();
        const late = yield* Fiber.join(pending);

        expect(starts).toEqual([]);
        const cause = getServerFnFailureCause(late.cause) ?? Cause.empty;

        if (reason === "revocation") {
          expect(late.cause).toEqual(fallback);
          expect(Cause.pretty(cause)).toContain("outlived its native handler");
        } else {
          expect(Cause.hasInterruptsOnly(cause)).toBe(true);
        }
      })
  );

  it.effect.each(["revocation", "disconnect followed by revocation"])(
    "does not dispatch the runner after %s",
    (reason) =>
      Effect.gen(function* revokeBeforeRunner() {
        const finish = yield* Latch.make();
        const paused = yield* Deferred.make<Fiber.Fiber<unknown, unknown>>();
        const scheduler = new MixedScheduler("async", () => constVoid);
        const connection = yield* Scope.fork(yield* Scope.Scope);

        const request = new Request("http://localhost", {
          signal: yield* Scope.provide(Effect.abortSignal, connection),
        });

        const { capability, owner, starts } = yield* captureScheduledBoundary(
          scheduler,
          finish.await,
          request
        );

        const call = tryNative(
          async () =>
            await capability[executionKey].run(
              Effect.sync(() => starts.push("handler"))
            )
        );

        let caller: Fiber.Fiber<unknown, unknown> | undefined;
        let step = 0;
        let pauseAt = 0;
        scheduler.shouldYield = (fiber) => {
          caller ??= fiber;

          if (fiber !== caller || starts.at(-1) !== "resolve") {
            return false;
          }

          step += 1;

          return (
            step === pauseAt &&
            Deferred.doneUnsafe(paused, Effect.succeed(fiber))
          );
        };

        // Locate the last schedulable step before the real runner call, without a fixed op count.
        yield* call;
        expect(starts).toEqual(["resolve", "runner", "handler"]);
        expect(step).toBeGreaterThan(0);
        pauseAt = step;
        step = 0;
        caller = undefined;
        starts.length = 0;

        const pending = yield* Effect.forkChild(Effect.flip(call), {
          startImmediately: true,
        });

        const dispatch = yield* Deferred.await(paused);
        expect(starts).toEqual(["resolve"]);

        if (reason === "disconnect followed by revocation") {
          yield* Scope.close(connection, Exit.void);
        }

        yield* finish.open;
        expect((yield* Fiber.join(owner)).error).toBeUndefined();
        dispatch.currentDispatcher.flush();
        const late = yield* Fiber.join(pending);

        expect(starts).toEqual(["resolve"]);
        const cause = getServerFnFailureCause(late.cause) ?? Cause.empty;

        if (reason === "revocation") {
          expect(late.cause).toEqual(fallback);
          expect(Cause.pretty(cause)).toContain("outlived its native handler");
        } else {
          expect(Cause.hasInterruptsOnly(cause)).toBe(true);
        }
      })
  );

  it.effect.each(["revocation", "disconnect followed by revocation"])(
    "skips a paused handler's first side effect on %s",
    (reason) =>
      Effect.gen(function* revokeBeforeHandlerEntry() {
        const finish = yield* Latch.make();
        const scheduler = new MixedScheduler("async", () => constVoid);
        const connection = yield* Scope.fork(yield* Scope.Scope);

        const request = new Request("http://localhost", {
          signal: yield* Scope.provide(Effect.abortSignal, connection),
        });

        const { capability, owner, starts } = yield* captureScheduledBoundary(
          new MixedScheduler(),
          finish.await,
          request,
          scheduler
        );

        const paused = yield* Deferred.make<Fiber.Fiber<unknown, unknown>>();
        const handlerScheduler = new MixedScheduler("async", () => constVoid);
        handlerScheduler.shouldYield = (fiber) =>
          Deferred.doneUnsafe(paused, Effect.succeed(fiber));

        const handler = Effect.sync(() => starts.push("handler")).pipe(
          Effect.provideService(Scheduler, handlerScheduler)
        );

        const pending = yield* Effect.forkScoped(
          tryNative(
            async () => await capability[executionKey].run(handler)
          ).pipe(Effect.flip)
        );

        // The scheduler installed by the handler is reached after the body's admission check.
        const { currentDispatcher: bodyDispatch } =
          yield* Deferred.await(paused);

        expect(starts).toEqual(["resolve", "runner"]);

        const held = new Set<Fiber.Fiber<unknown, unknown>>();
        scheduler.shouldYield = (fiber) => {
          held.add(fiber);

          return true;
        };

        if (reason === "disconnect followed by revocation") {
          yield* Scope.close(connection, Exit.void);
        }

        yield* finish.open;
        expect((yield* Fiber.join(owner)).error).toBeUndefined();
        bodyDispatch.flush();
        scheduler.shouldYield = () => false;

        for (const observer of held) {
          observer.currentDispatcher.flush();
        }

        const rejection = yield* Fiber.join(pending);

        const cause = getServerFnFailureCause(rejection.cause) ?? Cause.empty;

        if (reason === "revocation") {
          expect(rejection.cause).toEqual(fallback);
          expect(Cause.pretty(cause)).toContain("outlived its native handler");
        } else {
          expect(Cause.hasInterruptsOnly(cause)).toBe(true);
        }

        expect(starts).toEqual(["resolve", "runner"]);
      })
  );

  it.effect.each([
    "configuration",
    "runtime",
    "business",
    "business with rejected next",
    "business with cleanup defect",
    "business with cleanup defect and later Request abort",
    "inline finalization",
    "scope cleanup",
    "scope cleanup after failure",
  ])("settles a capability call when middleware returns during %s", (stage) =>
    Effect.gen(function* revokedPendingCall() {
      const run = yield* FiberSet.makeRuntimePromise();
      const captured = yield* Deferred.make<ExecutionCapability<never>>();
      const entered = yield* Latch.make();
      const release = yield* Deferred.make<true>();
      const wait = entered.open.pipe(Effect.andThen(Deferred.await(release)));
      const waiterInterrupted = yield* Latch.make();
      const business = yield* Latch.make();
      const cleanupStarted = yield* Latch.make();
      const finishCleanup = yield* Latch.make();
      const cleaned = yield* Deferred.make<boolean>();

      const lateAbort =
        stage === "business with cleanup defect and later Request abort";

      const cleanupDefect =
        stage === "business with cleanup defect" || lateAbort;

      const rejectedNext =
        stage === "business with rejected next"
          ? redirect({ href: "/next-rejected" })
          : undefined;

      const active =
        stage === "business" || rejectedNext !== undefined || cleanupDefect;

      const scopeCleanup =
        stage === "scope cleanup" || stage === "scope cleanup after failure";

      const finalizing = stage === "inline finalization" || scopeCleanup;
      const witnessStarted = yield* Latch.make(!finalizing);
      const missing = new Missing({ message: "Already failed" });
      const reported = yield* Latch.make();
      let lookupSignal: AbortSignal | undefined;
      let builds = 0;

      const runtime = yield* makeTestRuntime(
        Layer.effectDiscard(
          Effect.gen(function* build() {
            builds += 1;

            if (stage === "runtime") {
              yield* wait;
            }
          })
        )
      );

      const configuration = {
        runPromiseExit: async (program, options) =>
          await run(
            fromNativePromise(
              async () => await runtime.runPromiseExit(program, options)
            ).pipe(
              Effect.tap((exit) =>
                Exit.hasInterrupts(exit) ? waiterInterrupted.open : Effect.void
              )
            )
          ),
      } satisfies Pick<typeof runtime, "runPromiseExit">;

      const policy = {
        ...configuration,
        publicError: Missing,
        reportFailure: () => Effect.asVoid(reported.open),
      };

      const boundary = createEffectMiddleware({
        fallbackFailure: fallback,
        resolve: async (signal) => {
          if (finalizing && entered.isOpen()) {
            return await run(
              witnessStarted.open.pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.as(policy)
              )
            );
          }

          if (stage === "configuration") {
            lookupSignal = signal;

            return await run(wait.pipe(Effect.as(policy)), { signal });
          }

          return policy;
        },
      });

      const handler = createMiddleware({ type: "function" })
        .middleware([boundary])
        .server(
          async ({ context, next }) =>
            await run(
              Deferred.succeed(captured, context).pipe(
                Effect.andThen(entered.await),
                Effect.andThen(witnessStarted.await),
                Effect.andThen(() =>
                  fromNativePromise(async () => await next())
                )
              )
            )
        );

      const connection = yield* Scope.fork(yield* Scope.Scope);

      const request = new Request("http://localhost", {
        signal: yield* Scope.provide(Effect.abortSignal, connection),
      });

      const chain = rejectedNext
        ? [
            handler,
            createMiddleware({ type: "function" }).server(
              async () => await run(Effect.fail(rejectedNext))
            ),
          ]
        : [handler];

      const owner = yield* Effect.forkScoped(executeEffect(chain, request));
      const capability = yield* Deferred.await(captured);

      const program = Effect.gen(function* work() {
        if (scopeCleanup) {
          yield* Effect.addFinalizer(() => wait);
        }

        if (stage === "scope cleanup after failure") {
          return yield* missing;
        }

        if (active) {
          const incoming = yield* HttpServerRequest.HttpServerRequest.pipe(
            Effect.flatMap(HttpServerRequest.toWeb)
          );

          yield* business.open;

          return yield* wait.pipe(
            Effect.ensuring(
              Effect.gen(function* cleanup() {
                yield* cleanupStarted.open;
                yield* finishCleanup.await;
                yield* Deferred.succeed(cleaned, incoming.signal.aborted);

                if (cleanupDefect) {
                  return yield* Effect.fail("private cleanup defect").pipe(
                    Effect.orDie
                  );
                }

                return yield* Effect.void;
              })
            )
          );
        }

        return yield* business.open.pipe(
          Effect.ensuring(stage === "inline finalization" ? wait : Effect.void)
        );
      });

      const pending = yield* tryNative(
        async () => await capability[executionKey].run(program)
      ).pipe(Effect.forkScoped);

      yield* Effect.addFinalizer(() => Deferred.succeed(release, true));
      yield* Effect.addFinalizer(() => finishCleanup.open);

      if (finalizing) {
        // Observe revocation on a second pending call before allowing the first to finish cleanup.
        yield* entered.await;

        const witness = yield* tryNative(async () => {
          await capability[executionKey].run(Effect.void);
        }).pipe(Effect.flip, Effect.timeout("2 seconds"), TestClock.withLive);

        expect(witness.cause).toEqual(fallback);
      }

      const output = yield* Fiber.join(owner);
      expect(output.error).toBe(rejectedNext);
      expect(request.signal.aborted).toBe(false);

      if (active) {
        yield* cleanupStarted.await.pipe(
          Effect.timeout("2 seconds"),
          TestClock.withLive
        );

        if (lateAbort) {
          yield* Scope.close(connection, Exit.void);
          expect(request.signal.aborted).toBe(true);
          yield* Effect.yieldNow;
          expect(yield* Deferred.isDone(cleaned)).toBe(false);
        }

        expect(yield* Deferred.isDone(release)).toBe(false);
        expect(pending.pollUnsafe()).toBeUndefined();
        yield* finishCleanup.open;
        expect(yield* Deferred.await(cleaned)).toBe(lateAbort);
      }

      if (finalizing) {
        expect(pending.pollUnsafe()).toBeUndefined();
        yield* Deferred.succeed(release, true);

        if (stage === "scope cleanup") {
          expect(yield* Fiber.join(pending)).toBe(true);

          return;
        }

        if (stage === "scope cleanup after failure") {
          const rejection = yield* Effect.flip(Fiber.join(pending));
          expect(rejection.cause).toEqual(
            yield* Schema.encodeEffect(Missing)(missing)
          );
          expect(reported.isOpen()).toBe(true);

          return;
        }
      }

      const rejection = yield* Fiber.join(pending).pipe(
        Effect.flip,
        Effect.timeout("2 seconds"),
        TestClock.withLive
      );

      expect(yield* Deferred.isDone(release)).toBe(finalizing);

      if (stage === "configuration") {
        expect(lookupSignal).toMatchObject({ aborted: true });
      }

      expect(business.isOpen()).toBe(active || finalizing);
      expect(yield* Deferred.isDone(cleaned)).toBe(active);
      expect(builds).toBe(stage === "configuration" ? 0 : 1);
      expect(rejection.cause).toEqual(fallback);
      expect(waiterInterrupted.isOpen()).toBe(stage === "runtime");
      expect(getServerFnFailureDisposition(rejection.cause)).toEqual({
        capture: true,
        handled: false,
      });
      expect(reported.isOpen()).toBe(false);

      const diagnostic = Cause.pretty(
        getServerFnFailureCause(rejection.cause) ?? Cause.empty
      );

      expect(diagnostic).toContain("outlived its native handler");

      if (cleanupDefect) {
        expect(diagnostic).toContain("private cleanup defect");
      }

      if (stage === "runtime") {
        const next = yield* runProgramEffect(
          {
            runPromiseExit: async (operation, options) => {
              const waiting = runtime.runPromiseExit(operation, options);
              Deferred.doneUnsafe(release, Effect.succeed(true));

              return await waiting;
            },
          },
          Effect.succeed("second request")
        );

        expect(next.result).toBe("second request");
        expect(builds).toBe(1);
        expect(business.isOpen()).toBe(false);
      }
    })
  );

  it.effect.each(["observes", "ignores"])(
    "disconnect during configuration when the lookup %s cancellation",
    (mode) =>
      Effect.gen(function* abortDuringResolve() {
        const run = yield* FiberSet.makeRuntimePromise();
        const entered = yield* Latch.make();
        const release = yield* Deferred.make<true>();
        const lookupInterrupted = yield* Deferred.make<boolean>();
        const acquired = yield* Latch.make();
        const business = yield* Latch.make();

        const runtime = yield* makeTestRuntime(
          Layer.effectDiscard(acquired.open)
        );

        const boundary = createEffectMiddleware({
          fallbackFailure: fallback,
          resolve: async (signal) =>
            await run(
              entered.open.pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.as({ runPromiseExit: runtime.runPromiseExit }),
                Effect.onExit((exit) =>
                  Deferred.succeed(lookupInterrupted, Exit.hasInterrupts(exit))
                )
              ),
              { signal: mode === "observes" ? signal : undefined }
            ),
        });

        const handler = createMiddleware({ type: "function" })
          .middleware([boundary])
          .server(
            async ({ context, next }) =>
              await run(
                runHandlerThenNext(
                  async () => await context[executionKey].run(business.open),
                  next
                )
              )
          );

        const pending = yield* forkRequest(
          (request) => executeEffect([handler], request),
          release
        );

        yield* entered.await;
        yield* pending.disconnect;

        const output = yield* Fiber.join(pending.fiber).pipe(
          Effect.timeout("2 seconds"),
          TestClock.withLive
        );

        expect(yield* Deferred.isDone(release)).toBe(false);
        yield* Deferred.succeed(release, true);
        expect(yield* Deferred.await(lookupInterrupted)).toBe(
          mode === "observes"
        );
        expect(acquired.isOpen()).toBe(false);
        expect(business.isOpen()).toBe(false);
        expect(
          Cause.hasInterruptsOnly(
            getServerFnFailureCause(output.error) ?? Cause.empty
          )
        ).toBe(true);
        expect(getServerFnFailureDisposition(output.error)).toEqual({
          capture: false,
          handled: true,
        });
      })
  );

  it.effect("shares runtime acquisition when one waiting request aborts", () =>
    Effect.gen(function* sharedRuntime() {
      class Service extends Context.Service<Service, number>()(
        "test/Service"
      ) {}

      let acquired = 0;
      let disposed = 0;

      yield* Effect.scoped(
        Effect.gen(function* checkSharedAcquisition() {
          const ready = yield* Deferred.make<true>();
          const release = yield* Deferred.make<true>();

          const runtime = yield* makeTestRuntime(
            Layer.effect(
              Service,
              Effect.acquireRelease(
                Effect.gen(function* initialize() {
                  acquired += 1;
                  yield* Deferred.succeed(ready, true);
                  yield* Deferred.await(release);

                  return 42;
                }),
                () =>
                  Effect.sync(() => {
                    disposed += 1;
                  })
              )
            )
          );

          const first = yield* forkRequest(
            (request) => runProgramEffect(runtime, Service, {}, request),
            release
          );

          yield* Deferred.await(ready);

          const registered = yield* Latch.make();

          const second = yield* runProgramEffect(
            {
              runPromiseExit: async (program, options) => {
                const pending = runtime.runPromiseExit(program, options);
                registered.openUnsafe();

                return await pending;
              },
            },
            Service
          ).pipe(Effect.forkScoped);

          yield* registered.await;
          yield* first.disconnect;
          const cancelled = yield* Fiber.join(first.fiber);

          yield* Deferred.succeed(release, true);
          const success = yield* Fiber.join(second);

          expect(success.result).toBe(42);
          expect(
            Cause.hasInterruptsOnly(
              getServerFnFailureCause(cancelled.error) ?? Cause.empty
            )
          ).toBe(true);
          expect(acquired).toBe(1);
          expect(disposed).toBe(0);
        })
      );

      expect(disposed).toBe(1);
    })
  );

  it.effect("does not execute already aborted requests", () =>
    Effect.gen(function* alreadyDisconnected() {
      const runtime = yield* makeTestRuntime(Layer.empty);
      let ran = false;

      const result = yield* runProgramEffect(
        runtime,
        Effect.sync(() => {
          ran = true;
        }),
        {},
        new Request("http://localhost", {
          signal: yield* Effect.scoped(Effect.abortSignal),
        })
      );

      expect(ran).toBe(false);
      expect(
        Cause.hasInterruptsOnly(
          getServerFnFailureCause(result.error) ?? Cause.empty
        )
      ).toBe(true);
    })
  );

  it.effect("fails with the native TypeError for a consumed POST Request", () =>
    Effect.gen(function* consumedRequest() {
      const request = new Request("http://localhost", {
        body: "consumed",
        method: "POST",
      });

      yield* tryNative(async () => await request.text());
      expect(request.bodyUsed).toBe(true);

      const failure = yield* Effect.flip(executeEffect([], request));
      expect(failure).toBeInstanceOf(TypeError);
    })
  );

  it.effect("interrupting the fixture caller awaits middleware cleanup", () =>
    Effect.gen(function* interruptCaller() {
      const runtime = yield* makeTestRuntime(Layer.empty);
      const entered = yield* Latch.make();
      const finalizing = yield* Latch.make();
      const release = yield* Latch.make();
      const callerRequest = new Request("http://localhost");

      const stalled = entered.open.pipe(
        Effect.andThen(release.await),
        Effect.ensuring(finalizing.open.pipe(Effect.andThen(release.await)))
      );

      const caller = yield* runProgramEffect(
        runtime,
        stalled,
        {},
        callerRequest
      ).pipe(Effect.forkScoped);

      yield* Effect.addFinalizer(() => release.open);
      yield* entered.await;
      const stopping = yield* Fiber.interrupt(caller).pipe(Effect.forkChild);
      yield* Effect.raceFirst(finalizing.await, Fiber.await(caller));
      expect(finalizing.isOpen()).toBe(true);
      expect(caller.pollUnsafe()).toBeUndefined();
      expect(callerRequest.signal.aborted).toBe(false);
      yield* release.open;
      yield* Fiber.join(stopping);
      expect(Exit.hasInterrupts(yield* Fiber.await(caller))).toBe(true);
    })
  );

  it.effect.each(["success", "scope defect", "inline defect"])(
    "interrupts foreign work on Request abort and awaits cleanup (%s)",
    (outcome) =>
      Effect.gen(function* interruptForeignWork() {
        const runtime = yield* makeTestRuntime(Layer.empty);
        const entered = yield* Deferred.make<AbortSignal>();
        const finalizing = yield* Latch.make();
        const release = yield* Deferred.make<true>();
        const defect = new Error("private disconnect cleanup defect");
        let cleanupRuns = 0;
        const reports: FailureReport[] = [];

        const cleanup = finalizing.open.pipe(
          Effect.andThen(
            Effect.sync(() => {
              cleanupRuns += 1;
            })
          ),
          Effect.andThen(Deferred.await(release)),
          Effect.andThen(
            outcome === "success"
              ? Effect.void
              : Effect.fail(defect).pipe(Effect.orDie)
          )
        );

        const program = Effect.gen(function* program() {
          if (outcome !== "inline defect") {
            yield* Effect.acquireRelease(Effect.void, () => cleanup);
          }

          const stalled = Effect.callback<never>((_resume, signal) => {
            Deferred.doneUnsafe(entered, Effect.succeed(signal));
          });

          return yield* outcome === "inline defect"
            ? Effect.ensuring(stalled, cleanup)
            : stalled;
        });

        const pending = yield* forkRequest(
          (request) =>
            runProgramEffect(
              runtime,
              program,
              {
                reportFailure: (report) =>
                  Effect.sync(() => {
                    reports.push(report);
                  }),
              },
              request
            ),
          release
        );

        const signal = yield* Deferred.await(entered);
        yield* pending.disconnect;
        yield* Effect.raceFirst(finalizing.await, Fiber.await(pending.fiber));
        expect(finalizing.isOpen()).toBe(true);
        expect(signal.aborted).toBe(true);
        expect(yield* Deferred.isDone(release)).toBe(false);
        expect(pending.fiber.pollUnsafe()).toBeUndefined();
        expect(reports).toHaveLength(0);
        yield* Deferred.succeed(release, true);
        const output = yield* Fiber.join(pending.fiber);
        expect(cleanupRuns).toBe(1);
        const cause = getServerFnFailureCause(output.error) ?? Cause.empty;
        expect(Cause.hasInterrupts(cause)).toBe(true);

        if (outcome === "success") {
          expect(Cause.hasInterruptsOnly(cause)).toBe(true);
          expect(reports).toHaveLength(0);
        } else {
          expect(
            cause.reasons
              .filter(Cause.isDieReason)
              .map((reason) => reason.defect)
          ).toContain(defect);
          expect(output.error).toEqual(fallback);
          expect(reports.map((report) => report.cause)).toEqual([cause]);
        }
      })
  );

  it.effect(
    "rejects a success when the client disconnects during request-scope cleanup",
    () =>
      Effect.gen(function* disconnectDuringRelease() {
        const runtime = yield* makeTestRuntime(Layer.empty);
        const finalizing = yield* Latch.make();
        const release = yield* Deferred.make<true>();
        const reports: FailureReport[] = [];

        const program = Effect.gen(function* result() {
          yield* Effect.addFinalizer(() =>
            finalizing.open.pipe(Effect.andThen(Deferred.await(release)))
          );

          return "success";
        });

        const pending = yield* forkRequest(
          (request) =>
            runProgramEffect(
              runtime,
              program,
              {
                reportFailure: (report) =>
                  Effect.sync(() => {
                    reports.push(report);
                  }),
              },
              request
            ),
          release
        );

        yield* finalizing.await;
        yield* pending.disconnect;
        expect(pending.fiber.pollUnsafe()).toBeUndefined();
        yield* Deferred.succeed(release, true);
        const output = yield* Fiber.join(pending.fiber);
        expect(output.result).toBeUndefined();
        const cause = getServerFnFailureCause(output.error) ?? Cause.empty;
        expect(Cause.hasInterruptsOnly(cause)).toBe(true);
        expect(acceptServerFnErrorEvent(output.error)).toBe(false);
        expect(reports).toEqual([]);
      })
  );

  it.effect("keeps finalizer defects in the terminal Cause", () =>
    Effect.gen(function* finalizerDefect() {
      const runtime = yield* makeTestRuntime(Layer.empty);
      const original = new Missing({ message: "Not found" });

      const program = Effect.gen(function* program() {
        yield* Effect.acquireRelease(Effect.void, () =>
          Effect.fail("private cleanup").pipe(Effect.orDie)
        );

        return yield* original;
      });

      const output = yield* runProgramEffect(runtime, program, {
        publicError: Missing,
      });

      expect(output.error).toEqual(fallback);
      expect(
        Cause.hasDies(getServerFnFailureCause(output.error) ?? Cause.empty)
      ).toBe(true);
    })
  );

  it.effect(
    "uses native reporter layers and object-wide ignore semantics",
    () =>
      Effect.gen(function* nativeReporter() {
        const reports: Cause.Cause<unknown>[] = [];

        const reporter = ErrorReporter.make(({ cause }) => {
          reports.push(cause);
        });

        const runtime = yield* makeTestRuntime(ErrorReporter.layer([reporter]));
        const original = new Missing({ message: "Not found" });

        yield* runProgramEffect(
          runtime,
          Effect.fail(original).pipe(Effect.withErrorReporting),
          { publicError: Missing }
        );
        expect(reports).toHaveLength(1);

        const ignored = yield* runProgramEffect(
          runtime,
          Effect.fail(
            Object.assign(new Missing({ message: "Expected" }), {
              [ErrorReporter.ignore]: true,
            })
          ),
          { publicError: Missing }
        );

        expect(reports).toHaveLength(1);
        expect(getServerFnFailureDisposition(ignored.error)).toEqual({
          capture: false,
          handled: true,
        });
        expect(acceptServerFnErrorEvent(new Error("unrelated"))).toBe(true);
      })
  );

  it.effect(
    "runs awaited reporting with application services after cleanup",
    () =>
      Effect.gen(function* reportAfterCleanup() {
        class Reporter extends Context.Service<
          Reporter,
          { readonly record: () => void }
        >()("test/Reporter") {}

        const events: string[] = [];

        const runtime = yield* makeTestRuntime(
          Layer.succeed(
            Reporter,
            Reporter.of({
              record: () => {
                events.push("report");
              },
            })
          )
        );

        const program = Effect.gen(function* program() {
          yield* Effect.acquireRelease(Effect.void, () =>
            Effect.sync(() => {
              events.push("cleanup");
            })
          );

          return yield* Effect.fail("private").pipe(Effect.orDie);
        });

        const output = yield* runProgramEffect(runtime, program, {
          reportFailure: () =>
            Effect.gen(function* reportFailure() {
              const reporter = yield* Reporter;
              reporter.record();
            }),
        });

        expect(output.error).toEqual(fallback);
        expect(events).toEqual(["cleanup", "report"]);
        expect(getServerFnFailureDisposition(output.error)).toEqual({
          capture: true,
          handled: true,
        });
      })
  );

  it.effect(
    "lets an explicit reporter override own failures ignored by native reporters",
    () =>
      Effect.gen(function* explicitReporter() {
        const reports: FailureReport[] = [];
        const runtime = yield* makeTestRuntime(Layer.empty);

        const original = Object.assign(new Missing({ message: "Expected" }), {
          [ErrorReporter.ignore]: true,
        });

        const output = yield* runProgramEffect(runtime, Effect.fail(original), {
          publicError: Missing,
          reportFailure: (report) =>
            Effect.sync(() => {
              reports.push(report);
            }),
        });

        expect(output.error).toEqual(
          yield* Schema.encodeEffect(Missing)(original)
        );
        expect(reports).toHaveLength(1);
        expect(getServerFnFailureDisposition(output.error)).toEqual({
          capture: true,
          handled: true,
        });
        expect(acceptServerFnErrorEvent(output.error)).toBe(true);
        expect(acceptServerFnErrorEvent(output.error)).toBe(false);
      })
  );

  it.effect.each(["throw", "die"])("contains %s reporting faults", (kind) =>
    Effect.gen(function* reporterFault() {
      const runtime = yield* makeTestRuntime(Layer.empty);

      const output = yield* runProgramEffect(
        runtime,
        Effect.fail("business").pipe(Effect.orDie),
        {
          reportFailure: () => {
            if (kind === "throw") {
              throw new Error("reporter");
            }

            return Effect.fail("reporter").pipe(Effect.orDie);
          },
        }
      );

      expect(output.error).toEqual(fallback);
      const reason = getServerFnFailureCause(output.error)?.reasons[0];
      expect(
        reason && Cause.isDieReason(reason) ? reason.defect : undefined
      ).toBe("business");
      expect(getServerFnFailureDisposition(output.error)).toEqual({
        capture: true,
        handled: false,
      });
    })
  );

  it.effect("ends the native operation span with the original failure", () =>
    Effect.gen(function* failureSpan() {
      const spans: Tracer.NativeSpan[] = [];

      const tracer = Tracer.make({
        span: (options) => {
          const span = new Tracer.NativeSpan(options);
          spans.push(span);

          return span;
        },
      });

      const runtime = yield* makeTestRuntime(
        Layer.succeed(Tracer.Tracer, tracer)
      );

      const original = new Missing({ message: "Not found" });

      yield* runProgramEffect(runtime, Effect.fail(original), {
        publicError: Missing,
      });
      expect(spans).toHaveLength(1);
      const status = spans[0]?.status;

      if (
        status === undefined ||
        !("exit" in status) ||
        !Exit.isFailure(status.exit)
      ) {
        expect.fail("Operation span did not end with a failure");
      }

      expect(Cause.findErrorOption(status.exit.cause)).toEqual(
        Option.some(original)
      );
    })
  );

  it.effect(
    "bounds awaited reporting with application virtual time and aborts foreign work",
    () =>
      Effect.gen(function* reportTimeout() {
        const witness = yield* sleepWitness(
          Duration.equals(Duration.seconds(5))
        );

        const runtime = yield* makeTestRuntime(
          Layer.succeed(Clock.Clock, witness.clock)
        );

        const entered = yield* Deferred.make<AbortSignal>();

        const pending = yield* runProgramEffect(
          runtime,
          Effect.fail("business").pipe(Effect.orDie),
          {
            reportFailure: () =>
              Effect.callback<never>((_resume, signal) => {
                Deferred.doneUnsafe(entered, Effect.succeed(signal));
              }),
          }
        ).pipe(Effect.forkScoped);

        const signal = yield* Deferred.await(entered);
        expect(signal.aborted).toBe(false);
        yield* witness.next;
        yield* TestClock.adjust("4999 millis");
        expect(signal.aborted).toBe(false);
        expect(pending.pollUnsafe()).toBeUndefined();
        yield* TestClock.adjust("1 millis");
        const output = yield* Fiber.join(pending);
        expect(output.error).toEqual(fallback);
        expect(signal.aborted).toBe(true);
        expect(getServerFnFailureDisposition(output.error)).toEqual({
          capture: true,
          handled: false,
        });
      })
  );
});
