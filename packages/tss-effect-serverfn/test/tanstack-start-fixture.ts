import { createMiddleware, executeMiddleware } from "@tanstack/react-start";
import { createServerEntry } from "@tanstack/react-start/server";
import { runWithStartContext } from "@tanstack/start-storage-context";
import { Effect, FiberSet } from "effect";

const metadata = { filename: "fixture.ts", id: "fixture", name: "read" };

type MiddlewareResult = Awaited<ReturnType<typeof executeMiddleware>>;

export const executeEffect = Effect.fnUntraced(function* execute<
  D = undefined,
  C extends object = Record<never, never>,
>(
  middlewares: Parameters<typeof executeMiddleware>[0],
  request: Request = new Request("http://localhost"),
  data?: D,
  context?: C
) {
  const middleware = yield* FiberSet.make();
  const runFetch = yield* FiberSet.runtimePromise(middleware)();
  let result: MiddlewareResult | undefined;

  const runMiddleware = (nativeRequest: Request) =>
    runWithStartContext(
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
      () =>
        executeMiddleware(middlewares, "server", {
          context: context ?? {},
          data,
          method: "GET",
          serverFnMeta: metadata,
          // Deliberately unrelated: cancellation must come from the actual Request.
          signal: AbortSignal.any([]),
        })
    );

  const entry = createServerEntry({
    fetch: (nativeRequest) =>
      runFetch(
        Effect.tryPromise(() => runMiddleware(nativeRequest)).pipe(
          Effect.map((output) => {
            result = output;

            return new Response("Done");
          }),
          Effect.mapError((failure) => failure.cause)
        )
      ),
  });

  yield* Effect.tryPromise((signal) =>
    Promise.resolve(
      entry.fetch(
        new Request(request, {
          signal: AbortSignal.any([request.signal, signal]),
        })
      )
    )
  ).pipe(
    Effect.mapError((failure) => failure.cause),
    // The Request signals cancellation; let Start finish unwinding the middleware.
    Effect.onInterrupt(() => FiberSet.awaitEmpty(middleware))
  );

  if (result === undefined) {
    return yield* Effect.die(
      new Error("Fixture server entry did not produce middleware output")
    );
  }

  return result;
}, Effect.scoped);

export const leaf = <A>(program: A) =>
  createMiddleware({ type: "function" }).server(async ({ next }) => ({
    ...(await next()),
    result: program,
  }));
