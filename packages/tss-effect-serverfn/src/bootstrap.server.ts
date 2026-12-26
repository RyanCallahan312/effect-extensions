import { Cause, Duration, Effect, Exit } from "effect";

import type * as Boundary from "#boundary.server.ts";
import { ownFailure } from "#provenance.server.ts";

// Why: Share only the imported code. A failed import or HMR update must allow another lookup.
export const cacheBoundary = <A, E>(load: Effect.Effect<A, E>) =>
  Effect.cachedWithTTL(load, (exit) =>
    Exit.isSuccess(exit) ? Duration.infinity : Duration.zero
  );

const importBoundary = (): PromiseLike<typeof Boundary> =>
  import("#boundary.server.ts");

const load = Effect.tryPromise({
  try: importBoundary,
  catch: (cause) => new Cause.UnknownError(cause),
});

const boundary =
  import.meta.hot === undefined ? Effect.runSync(cacheBoundary(load)) : load;

/**
 * Create a safe rejection when the lazy execution boundary cannot be loaded.
 * This eager path depends only on the provenance registry and never initializes
 * application services or invokes an application reporter.
 *
 * @param template - Trusted fallback available before loading application code.
 * @param cause - Original module-loading rejection, retained only on the server.
 * @returns A fresh fallback record eligible for native framework reporting.
 * @internal
 */
export const bootstrapFailure = <P extends object>(
  template: Readonly<P>,
  cause: unknown
): P => {
  const failure = { ...template };

  return ownFailure(failure, "native", Cause.fail(cause));
};

export const loadBoundary = <F extends object>(fallback: Readonly<F>) =>
  boundary.pipe(
    Effect.mapError((failure) => bootstrapFailure<F>(fallback, failure.cause))
  );
