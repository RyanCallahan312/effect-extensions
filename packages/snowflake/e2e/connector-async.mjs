import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted } from "effect";

import { openSession } from "../dist/session-js.js";
import {
  getQueryStatus,
  getResultsFromQueryId,
  layer,
  submitAsync,
} from "../dist/session.js";

const origin = process.env.ASYNC_ORIGIN;
const fixture = process.env.ASYNC_FIXTURE;

const config = {
  account: "async-fixture",
  token: "fixture-token",
  username: "fixture",
};

const sql =
  "INSERT INTO ASYNC_TEST.PUBLIC.ASYNC_WRITES (ID, NOTE) VALUES (?, ?)";

const complete = "00000000-0000-4000-8000-000000000011";
const detached = "00000000-0000-4000-8000-000000000012";
const detachedJs = "00000000-0000-4000-8000-000000000013";

const useFixture = (context) => {
  const nativeFetch = globalThis.fetch;
  const routes = [];
  context.mock.method(globalThis, "fetch", (input, init) => {
    const url = new URL(input);
    assert.equal(url.origin, "https://async-fixture.snowflakecomputing.com");
    routes.push([init.method, url.pathname]);

    return nativeFetch(origin + url.pathname + url.search, init);
  });

  return { nativeFetch, routes };
};

test(
  "async DML returns a real query ID for terminal Fakesnow acknowledgement",
  { skip: fixture !== "fakesnow" },
  async (context) => {
    const { routes } = useFixture(context);
    const session = await openSession(config);
    context.after(session.close);
    const before = routes.length;

    const id = await session.submitAsync(sql, [
      9_007_199_254_740_994n,
      "public JS",
    ]);

    assert.deepEqual(routes.slice(before), [
      ["POST", "/queries/v1/query-request"],
    ]);
    assert.equal(await session.getQueryStatus(id), "SUCCESS");
    const result = await session.getResultsFromQueryId(id);
    assert.equal(result.queryId, id);
    assert.equal(result.rowsAffected, 1n);

    await Effect.runPromise(
      Effect.gen(function* asyncEffectWrite() {
        const offset = routes.length;

        const effectId = yield* submitAsync(sql, [
          9_007_199_254_740_995n,
          "public Effect",
        ]);

        assert.deepEqual(routes.slice(offset), [
          ["POST", "/queries/v1/query-request"],
        ]);
        assert.equal(yield* getQueryStatus(effectId), "SUCCESS");
        const effectResult = yield* getResultsFromQueryId(effectId);
        assert.equal(effectResult.queryId, effectId);
        assert.equal(effectResult.rowsAffected, 1n);
      }).pipe(
        Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
      )
    );
  }
);

test(
  "detached acknowledgement returns before completion and leaves no background poll",
  { skip: fixture !== "pending" },
  async (context) => {
    const { nativeFetch, routes } = useFixture(context);
    const session = await openSession(config);

    try {
      const id = await session.submitAsync("SELECT COMPLETE_ASYNC");
      assert.equal(id, complete);
      assert.deepEqual(routes, [
        ["POST", "/session/v1/login-request"],
        ["POST", "/queries/v1/query-request"],
      ]);
      assert.equal(await session.getQueryStatus(id), "RUNNING");
      const released = await nativeFetch(`${origin}/__release_async`);
      assert.ok(released.ok);
      await released.arrayBuffer();
      assert.equal(await session.getQueryStatus(id), "SUCCESS");
      const result = await session.getResultsFromQueryId(id);
      assert.equal(result.queryId, id);
      assert.equal(result.batches[0].get(0, 0), "released");
    } finally {
      await session.close();
    }

    const before = routes.length;
    const borrower = await openSession(config);

    try {
      assert.equal(
        await borrower.submitAsync("SELECT DETACHED_JS"),
        detachedJs
      );
    } finally {
      await borrower.close();
    }

    assert.deepEqual(routes.slice(before), [
      ["POST", "/session/v1/login-request"],
      ["POST", "/queries/v1/query-request"],
    ]);

    const effectBefore = routes.length;
    await Effect.runPromise(
      submitAsync("SELECT DETACHED_ASYNC").pipe(
        Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
      )
    ).then((id) => assert.equal(id, detached));
    assert.deepEqual(routes.slice(effectBefore), [
      ["POST", "/session/v1/login-request"],
      ["POST", "/queries/v1/query-request"],
    ]);
  }
);
