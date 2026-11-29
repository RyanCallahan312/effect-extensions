import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect } from "effect";

import { liveTest } from "../../.cache/examples/e2e/live.js";

// Invoked only by the subprocess regression test, with a short runner timeout.
let released = false;

liveTest("the runner aborts this case", () =>
  Effect.gen(function* interruptedCase() {
    yield* Effect.addFinalizer(() =>
      Effect.sleep("50 millis").pipe(
        Effect.andThen(() => {
          released = true;
        })
      )
    );

    return yield* Effect.never;
  })
);

test("the next case sees completed cleanup", () => {
  assert.equal(released, true);
});
