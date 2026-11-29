import { Effect } from "effect";

import { scopedWork } from "./shutdown.mjs";

// Opt in only to the local fixture, after the launcher's preflight was disabled.
process.env.SNOWFLAKE_E2E = "1";

const { liveTest } = await import("../../.cache/examples/e2e/live.js");

liveTest("the active worker reports its cleanup failure", () =>
  Effect.addFinalizer(() =>
    Effect.die(new Error("fixture cleanup failed"))
  ).pipe(Effect.andThen(scopedWork))
);
