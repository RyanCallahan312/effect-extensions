import assert from "node:assert/strict";

import { Effect } from "effect";

import { runMain } from "../../.cache/examples/examples/main.js";
import { scopedWork } from "./shutdown.mjs";

const listenerCounts = () =>
  ["SIGINT", "SIGTERM"].map((signal) => process.listenerCount(signal));

const before = listenerCounts();

process.once("exit", () => assert.deepEqual(listenerCounts(), before));

runMain(
  Effect.gen(function* waitForShutdown() {
    yield* Effect.forkChild(
      scopedWork.pipe(
        Effect.ensuring(
          Effect.sync(() => {
            assert.deepEqual(
              listenerCounts(),
              before.map((count) => count + 1)
            );
            console.log("fixture listeners held through child release");
          })
        )
      )
    );

    return yield* Effect.never;
  })
);
