import assert from "node:assert/strict";
import { before } from "node:test";

import { Effect, Exit, Latch, Scope } from "effect";

const listenForShutdown = Effect.gen(function* listenForShutdown() {
  const requested = yield* Latch.make();
  const runSync = Effect.runSyncWith(yield* Effect.context<never>());
  const stop = () => runSync(requested.open);

  for (const name of ["SIGINT", "SIGTERM"] as const) {
    yield* Effect.acquireRelease(
      Effect.sync(() => process.on(name, stop)),
      () => Effect.sync(() => process.off(name, stop))
    );
  }

  return requested;
});

let shutdown: Effect.Effect<Latch.Latch>;

before((worker) => {
  assert.ok("after" in worker, "worker hooks must be registered at file scope");
  shutdown = Effect.runSync(
    Effect.cached(
      Effect.gen(function* startWorker() {
        const scope = yield* Scope.make();
        const close = Effect.runPromiseWith(yield* Effect.context<never>());
        // Register on first use, after the file's pool teardown hooks.
        worker.after(() => close(Scope.close(scope, Exit.void)));

        return yield* Scope.provide(listenForShutdown, scope).pipe(
          Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause)))
        );
      })
    )
  );
});

export const getWorkerShutdown = () => Effect.runSync(shutdown);
