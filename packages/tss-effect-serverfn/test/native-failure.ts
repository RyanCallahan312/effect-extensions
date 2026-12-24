import { Cause, Effect, Predicate } from "effect";

export const nativeFailure = (failure: Cause.UnknownError) =>
  Predicate.isObjectKeyword(failure.cause) ? failure.cause : failure;

export const captureFailure = (cause: unknown) => new Cause.UnknownError(cause);

export const tryNative = <A>(run: (signal: AbortSignal) => PromiseLike<A>) =>
  Effect.tryPromise({ try: run, catch: captureFailure });
