/**
 * Runs the mock IMDS until interrupted, for trying the example by hand:
 *
 *   MOCK_IMDS_PORT=1338 MOCK_IMDS_SCENARIO=flaky bun run mock
 */
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import { Config, Console, Effect } from "effect";

import { Scenario, startMockImds } from "./mock-imds.ts";

NodeRuntime.runMain(
  Effect.gen(function* serve() {
    const scenario = yield* Config.schema(Scenario, "MOCK_IMDS_SCENARIO").pipe(
      Config.withDefault("healthy")
    );

    const port = yield* Config.Int("MOCK_IMDS_PORT").pipe(
      Config.withDefault(1338)
    );

    const mock = yield* startMockImds(scenario, port);
    yield* Console.log(`Mock IMDS (${scenario}) listening on ${mock.url}`);

    return yield* Effect.never;
  }).pipe(Effect.scoped)
);
