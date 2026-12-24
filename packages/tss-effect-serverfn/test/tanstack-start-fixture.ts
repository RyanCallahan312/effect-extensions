import assert from "node:assert/strict";

import { createMiddleware, executeMiddleware } from "@tanstack/react-start";
import { createServerEntry } from "@tanstack/react-start/server";
import { runWithStartContext } from "@tanstack/start-storage-context";
import { Effect, FiberSet } from "effect";

import { tryNative, nativeFailure } from "./native-failure.ts";

const metadata = { filename: "fixture.ts", id: "fixture", name: "read" };

type MiddlewareResult = Awaited<ReturnType<typeof executeMiddleware>>;

export const executeEffect = Effect.fnUntraced(function* execute(
  middlewares: Parameters<typeof executeMiddleware>[0],
  request: Request = new Request("http://localhost"),
  data?: string | { count: string }
) {
  const middleware = yield* FiberSet.make();
  const runFetch = yield* FiberSet.runtimePromise(middleware)();
  let result: MiddlewareResult | undefined;

  const runMiddleware = async (nativeRequest: Request) =>
    await runWithStartContext(
      {
        contextAfterGlobalMiddlewares: {},
        executedRequestMiddlewares: new Set(),
        getRouter: () => {
          throw new Error("This fixture must not access a router");
        },
        handlerType: "serverFn",
        request: nativeRequest,
        startOptions: {},
      },
      async () =>
        await executeMiddleware(middlewares, "server", {
          context: {},
          data,
          method: "GET",
          serverFnMeta: metadata,
          // Deliberately unrelated: cancellation must come from the actual Request.
          signal: AbortSignal.any([]),
        })
    );

  const entry = createServerEntry({
    fetch: async (nativeRequest) =>
      await runFetch(
        tryNative(async () => await runMiddleware(nativeRequest)).pipe(
          Effect.map((output) => {
            result = output;

            return new Response("Done");
          }),
          Effect.mapError(nativeFailure)
        )
      ),
  });

  yield* tryNative(
    async (signal) =>
      await entry.fetch(
        new Request(request, {
          signal: AbortSignal.any([request.signal, signal]),
        })
      )
  ).pipe(
    Effect.mapError(nativeFailure),
    // The Request signals cancellation; let Start finish unwinding the middleware.
    Effect.onInterrupt(() => FiberSet.awaitEmpty(middleware))
  );

  if (result === undefined) {
    assert.fail("Fixture server entry did not produce middleware output");
  }

  return result;
}, Effect.scoped);

export const leaf = (program: string | Effect.Effect<void>) =>
  createMiddleware({ type: "function" }).server(async ({ next }) => ({
    ...(await next()),
    result: program,
  }));
