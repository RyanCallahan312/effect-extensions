import assert from "node:assert/strict";
import { test } from "node:test";

import { createClient } from "../src/js.ts";
import { openSession } from "../src/session-js.ts";

for (const clientKind of ["SQL API", "connector"]) {
  test(
    `${clientKind} aborts pending token acquisition before sending HTTP`,
    { timeout: 5000 },
    async (context) => {
      const fetch = context.mock.method(globalThis, "fetch", () => {
        throw new Error("unexpected Snowflake request");
      });

      const entered = Promise.withResolvers<AbortSignal>();
      const pending = Promise.withResolvers<string>();
      const controller = new AbortController();
      const reason = new Error("caller stopped credential acquisition");

      // Default arguments give this provider a JS function length of zero.
      const token = (signal = AbortSignal.abort()) => {
        entered.resolve(signal);
        signal.addEventListener("abort", () => pending.reject(signal.reason), {
          once: true,
        });

        return pending.promise;
      };

      const options = { account: "fixture", token, username: "fixture" };
      const call = { signal: controller.signal };
      const api = createClient(options);

      try {
        const operation =
          clientKind === "connector"
            ? openSession(options, call)
            : api.query("SELECT 1", [], call);

        const signal = await entered.promise;
        assert.equal(signal.aborted, false);
        controller.abort(reason);
        await assert.rejects(operation, (error) => error === reason);
        assert.equal(signal.aborted, true);
        assert.equal(fetch.mock.callCount(), 0);
      } finally {
        controller.abort(reason);
        pending.resolve("released");
        await api.close();
      }
    }
  );
}
