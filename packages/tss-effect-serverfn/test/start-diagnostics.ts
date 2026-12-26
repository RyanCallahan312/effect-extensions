import { mock } from "node:test";

import { Effect } from "effect";
import { constVoid } from "effect/Function";

// Why: Start writes an uncaught request abort directly to the host console.
// Capture exactly that event and restore the host method when the test scope closes.
export const observeStartErrors = Effect.acquireRelease(
  Effect.sync(() => mock.method(console, "error", constVoid)),
  (spy) =>
    Effect.sync(() => {
      spy.mock.restore();
    })
).pipe(
  Effect.map((spy) => () => spy.mock.calls.map((entry) => entry.arguments))
);

export const observeStderr = Effect.acquireRelease(
  Effect.sync(() => mock.method(process.stderr, "write")),
  (spy) =>
    Effect.sync(() => {
      spy.mock.restore();
    })
).pipe(Effect.map((spy) => () => spy.mock.callCount()));
