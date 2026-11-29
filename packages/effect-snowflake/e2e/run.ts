import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Cause, Console, Data, Effect, FileSystem, Runtime } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as SqlClient from "effect/sql/SqlClient";

import { optionsFromEnv } from "../examples/options.ts";
import { e2eMode, missingCredential, missingTarget } from "./environment.ts";

const LiveConfigError = Data.TaggedError("LiveConfigError")<{
  readonly message: string;
}>;

class SuiteFailedError extends Data.TaggedError("SuiteFailedError")<{
  readonly status: number;
}> {
  override readonly [Runtime.errorExitCode] = this.status;
}

const preflight = Effect.gen(function* verifyLiveTarget() {
  const missing = yield* missingTarget;

  if (missing.length > 0) {
    return yield* new LiveConfigError({
      message: `Missing live Snowflake settings: ${missing.join(", ")}`,
    });
  }

  const options = yield* optionsFromEnv();

  const credential = yield* missingCredential;

  if (credential !== null) {
    return yield* new LiveConfigError({
      message: `Missing live credential: ${credential}`,
    });
  }

  yield* Effect.gen(function* verifySession() {
    const sql = yield* SqlClient.SqlClient;

    const [actual] =
      yield* sql`SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()`
        .values;

    const expected = [options.database, options.schema, options.warehouse];

    if (
      actual === undefined ||
      !expected.every(
        (name, index) =>
          name !== undefined &&
          (name === actual[index] || name.toUpperCase() === actual[index])
      )
    ) {
      return yield* new LiveConfigError({
        message:
          "Live Snowflake session does not match the configured database, schema, and warehouse",
      });
    }
  }).pipe(Effect.provide(SnowflakeClient.layer(options)));
});

const suite = Effect.gen(function* runSuite() {
  if ((yield* e2eMode) !== "0") {
    yield* preflight;
    yield* Console.log("Live Snowflake target verified");
  }

  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fs = yield* FileSystem.FileSystem;
  const files = yield* fs.glob(".cache/examples/e2e/*.test.js");

  if (files.length === 0) {
    return yield* new LiveConfigError({
      message: "No compiled live Snowflake test files found",
    });
  }

  let status = 0;

  // Own each isolated worker directly so scope release signals it and waits for it.
  for (const file of files) {
    const code = yield* spawner.exitCode(
      ChildProcess.make(process.execPath, ["--test-reporter=tap", file], {
        stderr: "inherit",
        stdin: "inherit",
        stdout: "inherit",
      })
    );

    status ||= code;
  }

  if (status !== 0) {
    return yield* new SuiteFailedError({ status });
  }
});

NodeRuntime.runMain(
  suite.pipe(
    Effect.provide(NodeServices.layer),
    Effect.tapCause((cause) => {
      if (Cause.hasInterruptsOnly(cause)) {
        return Effect.void;
      }

      const error = Cause.squash(cause);

      return error instanceof SuiteFailedError
        ? Effect.void
        : Console.error(error);
    })
  ),
  { disableErrorReporting: true }
);
