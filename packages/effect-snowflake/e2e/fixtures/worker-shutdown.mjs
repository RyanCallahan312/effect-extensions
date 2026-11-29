import assert from "node:assert/strict";
import { after, before } from "node:test";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { Console, Effect, FileSystem } from "effect";

import { scopedWork } from "./shutdown.mjs";

// Opt in only to the local fixture, after the launcher's preflight was disabled.
process.env.SNOWFLAKE_E2E = "1";

const { liveTest } = await import("../../.cache/examples/e2e/live.js");

const launcherPid = process.ppid;
const signals = ["SIGINT", "SIGTERM"];
const listeners = () => signals.map((signal) => process.listeners(signal));
const original = listeners();

let worker;

before((context) => {
  worker = context;
});

liveTest("the active worker releases before teardown", () => {
  // First use of liveTest has now registered the worker's Scope.close hook.
  worker.after(() => {
    assert.deepEqual(listeners(), original);
    console.log("fixture listeners removed");
  });

  return scopedWork;
});

liveTest("the next live test is skipped", () => {
  assert.fail("unexpected second live test callback");
});

after(() =>
  Effect.runPromise(
    Effect.gen(function* checkTeardown() {
      assert.deepEqual(
        listeners().map((group) => group.length),
        original.map((group) => group.length + 1)
      );
      const fs = yield* FileSystem.FileSystem;
      assert.equal(yield* fs.readFileString("released"), "interrupted");
      assert.equal(
        process.ppid,
        launcherPid,
        "launcher exited before teardown"
      );
      yield* Console.log("fixture teardown");
    }).pipe(Effect.provide(NodeFileSystem.layer))
  )
);
