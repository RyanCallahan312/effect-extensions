import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";

import { Config, ConfigProvider, Effect, Layer, ManagedRuntime } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";
import { ConnectionError } from "effect/sql/SqlError";

import { poolLayerConfig } from "../dist/session-sql.js";

test(
  "a configured pool closes an incomplete login response and opens a replacement session",
  { timeout: 10_000 },
  async (context) => {
    const disconnected = Promise.withResolvers();

    const stalled = createServer((request, response) => {
      request.resume();
      response.once("close", disconnected.resolve);
      response.writeHead(200, { "content-type": "application/json" });
      response.write('{"success":true,"data":');
    });

    const listening = once(stalled, "listening");
    stalled.listen(0, "127.0.0.1");
    await listening;
    context.after(async () => {
      const closed = once(stalled, "close");
      stalled.close();
      stalled.closeAllConnections();
      await closed;
    });

    const requests = [];
    let sawHeaders = false;

    const route = async (input, init) => {
      const url = new URL(input);
      const first = requests.length === 0;
      requests.push(url.pathname);
      const port = first ? stalled.address().port : process.env.FAKESNOW_PORT;

      const response = await fetch(
        `http://127.0.0.1:${port}${url.pathname}${url.search}`,
        init
      );

      if (first) {
        sawHeaders = response.ok;
      }

      return response;
    };

    const layer = poolLayerConfig(
      {
        account: Config.String("account"),
        connectTimeout: Config.Duration("connectTimeout"),
        token: Config.Redacted("token"),
        username: Config.String("username"),
      },
      { maxConnections: Config.Int("poolSize") }
    ).pipe(
      Layer.provide(
        ConfigProvider.layer(
          ConfigProvider.fromUnknown({
            account: "emulator",
            connectTimeout: "1 second",
            poolSize: "1",
            token: "local-test",
            username: "fixture",
          })
        )
      ),
      Layer.provide(Layer.succeed(FetchHttpClient.Fetch, route))
    );

    const runtime = ManagedRuntime.make(layer);

    try {
      const sql = await runtime.runPromise(SqlClient);
      assert.deepEqual(requests, []);
      const failed = await runtime.runPromise(Effect.flip(sql`SELECT 1`));
      assert.ok(failed.reason instanceof ConnectionError);
      assert.equal(failed.reason.cause.operation, "login");
      assert.equal(failed.reason.cause.timedOut, true);
      assert.ok(sawHeaders);
      await disconnected.promise;
      assert.deepEqual(requests, ["/session/v1/login-request"]);
      assert.deepEqual(
        await runtime.runPromise(sql`SELECT 'recovered' AS VALUE`),
        [{ VALUE: "recovered" }]
      );
    } finally {
      await runtime.dispose();
    }

    assert.deepEqual(requests, [
      "/session/v1/login-request",
      "/session/v1/login-request",
      "/queries/v1/query-request",
      "/session",
    ]);
  }
);
