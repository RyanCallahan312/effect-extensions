import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { Effect } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

const suite = ChildProcess.make(
  "bun",
  ["run", "playwright", "test", ...process.argv.slice(2)],
  {
    // Compat: Playwright forces color in every worker. Node warns if it also inherits NO_COLOR.
    env: { NO_COLOR: undefined },
    extendEnv: true,
    stdin: "inherit",
    stdout: "inherit",
    stderr: "inherit",
  }
);

NodeRuntime.runMain(
  Effect.gen(function* runBrowserSuite() {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    process.exitCode = yield* spawner.exitCode(suite);
  }).pipe(Effect.provide(NodeServices.layer))
);
