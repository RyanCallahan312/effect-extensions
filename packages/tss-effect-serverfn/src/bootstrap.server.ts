import { Cause, Duration, Effect, Exit, Schema } from "effect";

import type * as Boundary from "#boundary.server.ts";
import { ownFailure } from "#provenance.server.ts";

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

const LoaderOptions = Schema.Struct({ hot: Schema.Boolean });

// Why: Share only imported code. Failed loads and hot reloads need another lookup.
// Invariant: Each caller gets its own failure identity even when the lookup itself is shared.
export const makeBoundaryLoader = Effect.fnUntraced(
  function* makeBoundaryLoader<A>(
    importModule: () => PromiseLike<A>,
    options: typeof LoaderOptions.Type
  ) {
    const load = Effect.tryPromise({
      try: importModule,
      catch: (cause) => new Cause.UnknownError(cause),
    });

    const boundary = options.hot
      ? load
      : yield* Effect.cachedWithTTL(load, (exit) =>
          Exit.isSuccess(exit) ? Duration.infinity : Duration.zero
        );

    return <F extends object>(fallback: Readonly<F>) =>
      boundary.pipe(
        Effect.mapError((failure) =>
          bootstrapFailure<F>(fallback, failure.cause)
        )
      );
  }
);

const importBoundary = (): PromiseLike<typeof Boundary> =>
  import("#boundary.server.ts");

export const loadBoundary = Effect.runSync(
  makeBoundaryLoader(importBoundary, { hot: import.meta.hot !== undefined })
);
