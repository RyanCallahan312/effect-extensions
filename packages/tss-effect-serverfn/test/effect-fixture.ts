import { createMiddleware } from "@tanstack/react-start";
import { Effect, FiberSet, ManagedRuntime } from "effect";

import { effectHandler } from "../src/compiler-runtime.ts";
import { createEffectMiddleware } from "../src/effect-middleware.ts";
import type { EffectConfiguration } from "../src/effect-middleware.ts";
import type { ExecutionCapability, RequestServices } from "../src/execution.ts";
import { tryNative, nativeFailure } from "./native-failure.ts";
import { executeEffect } from "./tanstack-start-fixture.ts";

export const fallback = { code: "INTERNAL", message: "Internal error" };

export const makeTestRuntime = <R, E>(
  layer: Parameters<typeof ManagedRuntime.make<R, E>>[0]
) =>
  Effect.acquireRelease(
    Effect.sync(() => ManagedRuntime.make(layer)),
    (runtime) => runtime.disposeEffect
  );

export const runHandlerThenNext = Effect.fnUntraced(
  function* runHandlerThenNext<A, B>(
    handler: () => Promise<A>,
    next: () => Promise<B>
  ) {
    const result = yield* tryNative(async () => await handler());
    const output = yield* tryNative(async () => await next());

    return { ...output, result };
  },
  Effect.mapError(nativeFailure)
);

export const runProgramEffect = Effect.fnUntraced(function* runProgram<
  A,
  E,
  R,
  RuntimeError,
  P extends object,
>(
  runtime: Pick<
    ManagedRuntime.ManagedRuntime<R, RuntimeError>,
    "runPromiseExit"
  >,
  program: Effect.Effect<A, E, R | RequestServices>,
  configuration: Omit<
    EffectConfiguration<R, RuntimeError, P>,
    "runPromiseExit"
  > = {},
  request: Request = new Request("http://localhost")
) {
  const runLeaf = yield* FiberSet.makeRuntimePromise();

  const boundary = createEffectMiddleware({
    fallbackFailure: fallback,
    resolve: () => ({
      runPromiseExit: runtime.runPromiseExit,
      ...configuration,
    }),
  });

  const handler = effectHandler(
    (_context: { data: unknown; context: ExecutionCapability<R> }) => program
  );

  const leaf = createMiddleware({ type: "function" })
    .middleware([boundary])
    .server(
      async (context) =>
        await runLeaf(
          runHandlerThenNext(async () => await handler(context), context.next)
        )
    );

  return yield* executeEffect([boundary, leaf], request);
}, Effect.scoped);
