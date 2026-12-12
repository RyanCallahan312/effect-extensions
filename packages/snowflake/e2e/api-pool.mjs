import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";

import { openPool } from "../dist/session-js.js";
import { layer, ready, stats } from "../dist/session-pool.js";
import { ConnectorSession } from "../dist/session.js";

const config = {
  account: "emulator",
  database: "DRIVER_TEST",
  schema: "PUBLIC",
  token: "local-test",
  username: "fixture",
};

const fixture = () => {
  const port = Number(process.env.FAKESNOW_PORT);
  assert.ok(Number.isInteger(port) && port > 0);

  const target = `http://127.0.0.1:${port}`;
  const paths = [];

  const fetch = (input, init) => {
    const url = new URL(input);
    assert.equal(url.origin, "https://emulator.snowflakecomputing.com");
    paths.push(url.pathname);

    return globalThis.fetch(new URL(url.pathname + url.search, target), init);
  };

  return { fetch, paths };
};

test("Promise pool readiness logs in without SQL and releases its lease", async (context) => {
  const { fetch, paths } = fixture();
  const pool = await openPool({ ...config, fetch }, { maxConnections: 1 });
  context.after(pool.close);

  assert.deepEqual(paths, []);
  await pool.ready({ timeout: "2 seconds" });
  await pool.ready();
  assert.deepEqual(paths, ["/session/v1/login-request"]);

  const afterReady = await pool.stats();
  assert.equal(afterReady.idle, 1);
  assert.deepEqual(await pool.queryValues("SELECT 1"), [[1n]]);
  await pool.close();
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});

test("Effect pool readiness runs through a scoped connector layer", async () => {
  const { fetch, paths } = fixture();

  await Effect.runPromise(
    ConnectorSession.use((pool) =>
      Effect.gen(function* confirmReadiness() {
        assert.deepEqual(paths, []);
        yield* ready(pool);
        assert.deepEqual(paths, ["/session/v1/login-request"]);
        assert.equal((yield* stats(pool)).idle, 1);
        assert.deepEqual(yield* pool.queryValues("SELECT 1"), [[1n]]);
      })
    ).pipe(
      Effect.provide(
        layer(
          { ...config, token: Redacted.make(config.token) },
          { maxConnections: 1 }
        )
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});
