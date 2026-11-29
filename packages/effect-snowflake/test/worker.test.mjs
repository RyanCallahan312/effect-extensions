import assert from "node:assert/strict";
import { test } from "node:test";

import { getWorkerShutdown } from "../.cache/examples/e2e/worker.js";

test("failed worker setup releases SIGINT before file teardown", (context) => {
  const before = process.listeners("SIGINT");
  const error = new Error("SIGTERM registration failed");
  const on = process.on.bind(process);

  context.mock.method(process, "on", (name, listener) => {
    if (name === "SIGTERM") {
      assert.equal(process.listenerCount("SIGINT"), before.length + 1);
      throw error;
    }

    return on(name, listener);
  });

  assert.throws(getWorkerShutdown, (cause) => cause === error);
  assert.deepEqual(process.listeners("SIGINT"), before);
});
