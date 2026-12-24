import * as BunRuntime from "@effect/platform-bun/BunRuntime";
import { Cause, Effect, Logger, Runtime } from "effect";

// Why: runMain's default reporter runs after the local logger context is restored.
export const runMainStderr = <A, E>(main: Effect.Effect<A, E>): void => {
  BunRuntime.runMain(
    main.pipe(
      Effect.tapCause((cause) =>
        !Cause.hasInterruptsOnly(cause) &&
        Runtime.getErrorReported(Cause.squash(cause))
          ? Effect.logError(cause)
          : Effect.void
      ),
      Effect.provideService(Logger.LogToStderr, true)
    ),
    { disableErrorReporting: true }
  );
};
