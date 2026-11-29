import { Cause, Console, Effect, Fiber, Runtime } from "effect";

// Published examples cannot rely on the workspace's dev-only NodeRuntime.
const runNode = Runtime.makeRunMain(({ fiber, teardown }) => {
  fiber.addObserver((exit) => {
    teardown(exit, (code) => {
      if (code !== 0) {
        process.exitCode = code;
      }
    });
  });
});

const listenForShutdown = Effect.gen(function* listenForShutdown() {
  const program = yield* Effect.fiber;
  const interrupt = () => program.interruptUnsafe(program.id);

  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    yield* Effect.acquireRelease(
      Effect.sync(() => process.on(signal, interrupt)),
      () => Effect.sync(() => process.off(signal, interrupt))
    );
  }
});

/** Shared Node entrypoint for the shipped examples, with no platform package required. */
export const runMain = <A, E>(program: Effect.Effect<A, E>) =>
  runNode(
    listenForShutdown.pipe(
      Effect.andThen(program),
      Effect.tapCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.void
          : Console.error(Cause.squash(cause))
      ),
      // Keep both handlers installed until even the program fiber's children have finalized.
      Effect.forkScoped({ startImmediately: true }),
      Effect.flatMap(Fiber.join),
      Effect.scoped
    ),
    { disableErrorReporting: true }
  );
