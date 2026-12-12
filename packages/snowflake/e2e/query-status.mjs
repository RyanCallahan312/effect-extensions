import assert from "node:assert/strict";
import { createRequire } from "node:module";
import path from "node:path";
import { test } from "node:test";
import { promisify } from "node:util";

import { Effect, Redacted } from "effect";

import { openSession } from "../dist/session-js.js";
import {
  ConnectorSession,
  getQueryStatus,
  getResultsFromQueryId,
  layer,
} from "../dist/session.js";

const origin = process.env.STATUS_ORIGIN;
const fixtureAccount = "status-fixture";
const running = "00000000-0000-4000-8000-000000000001";
const failed = "00000000-0000-4000-8000-000000000002";
const missing = "00000000-0000-4000-8000-000000000003";

const config = {
  account: fixtureAccount,
  token: "fixture-token",
  username: "fixture",
};

const select = "SELECT 9007199254740993 AS N, '雪' AS LABEL";
const createDatabase = "CREATE DATABASE IF NOT EXISTS RESULT_RETRIEVAL";
const createSchema = "CREATE SCHEMA IF NOT EXISTS RESULT_RETRIEVAL.FIXTURE";
const dmlTable = "RESULT_RETRIEVAL.FIXTURE.WRITES";
const insert = `INSERT INTO ${dmlTable} (ID) VALUES (123)`;

const checkRestored = (restored, original) => {
  assert.equal(restored.queryId, original.queryId);
  assert.deepEqual(restored.names, ["N", "LABEL"]);
  assert.deepEqual(restored.columns, original.columns);
  assert.equal(restored.numRows, 1);
  assert.equal(restored.batches[0].get(0, 0), 9_007_199_254_740_993n);
  assert.equal(restored.batches[0].get(0, 1), "雪");
};

test("public connector reads real and controlled query status snapshots", async (context) => {
  const nativeFetch = globalThis.fetch;
  const routes = [];
  context.mock.method(globalThis, "fetch", (input, init) => {
    const url = new URL(input);
    assert.equal(url.hostname, `${fixtureAccount}.snowflakecomputing.com`);
    routes.push([init.method, url.pathname]);

    return nativeFetch(origin + url.pathname + url.search, init);
  });

  const session = await openSession(config);

  try {
    const original = await session.execute(select);
    const { queryId } = original;
    assert.equal(await session.getQueryStatus(queryId), "SUCCESS");
    assert.equal(await session.getQueryStatus(missing), "NO_QUERY_DATA");
    assert.equal(await session.getQueryStatus(running), "RUNNING");
    assert.equal(await session.getQueryStatus(failed), "FAILED_WITH_ERROR");
    await assert.rejects(session.getQueryStatus("invalid"));
    checkRestored(await session.getResultsFromQueryId(queryId), original);
    await assert.rejects(session.getResultsFromQueryId("invalid"));
  } finally {
    await session.close();
  }

  await Effect.runPromise(
    Effect.gen(function* readStatusSnapshots() {
      const connector = yield* ConnectorSession;
      const original = yield* connector.execute(select);
      const { queryId } = original;
      assert.equal(yield* getQueryStatus(queryId), "SUCCESS");
      assert.equal(yield* getQueryStatus(missing), "NO_QUERY_DATA");
      assert.equal(yield* getQueryStatus(running), "RUNNING");
      assert.equal(yield* getQueryStatus(failed), "FAILED_WITH_ERROR");
      yield* Effect.flip(getQueryStatus("invalid"));
      checkRestored(yield* getResultsFromQueryId(queryId), original);
      yield* Effect.flip(getResultsFromQueryId("invalid"));
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );

  assert.equal(
    routes.filter(([, route]) => route === "/queries/v1/query-request").length,
    2
  );
  assert.equal(
    routes.filter(
      ([method, route]) =>
        method === "GET" && route.startsWith("/monitoring/queries/")
    ).length,
    8
  );
  assert.equal(
    routes.filter(
      ([, route]) => route.startsWith("/queries/") && route.endsWith("/result")
    ).length,
    2
  );
});

test("retrieving a Fakesnow INSERT result twice does not replay the write", async (context) => {
  const nativeFetch = globalThis.fetch;
  const submissions = [];
  const resultGets = [];
  context.mock.method(globalThis, "fetch", (input, init) => {
    const url = new URL(input);
    assert.equal(url.hostname, `${fixtureAccount}.snowflakecomputing.com`);

    if (url.pathname === "/queries/v1/query-request") {
      assert.equal(init.method, "POST");
      submissions.push(JSON.parse(init.body).sqlText);
    }

    if (init.method === "GET" && url.pathname.endsWith("/result")) {
      resultGets.push(url.pathname);
    }

    return nativeFetch(origin + url.pathname + url.search, init);
  });

  const session = await openSession(config);
  context.after(session.close);
  await session.execute(createDatabase);
  await session.execute(createSchema);
  await session.execute(`CREATE TEMPORARY TABLE ${dmlTable} (ID NUMBER)`);
  const original = await session.execute(insert);
  const first = await session.getResultsFromQueryId(original.queryId);
  const second = await session.getResultsFromQueryId(original.queryId);

  for (const result of [original, first, second]) {
    assert.equal(result.queryId, original.queryId);
    assert.deepEqual(result.columns, original.columns);
    assert.equal(result.numRows, 1);
    assert.equal(result.rowsAffected, 1n);
    assert.equal(result.batches[0].get(0, 0), 1n);
  }

  const selectRows = `SELECT ID FROM ${dmlTable} ORDER BY ID`;
  assert.deepEqual(await session.queryValues(selectRows), [[123n]]);
  assert.deepEqual(submissions, [
    createDatabase,
    createSchema,
    `CREATE TEMPORARY TABLE ${dmlTable} (ID NUMBER)`,
    insert,
    selectRows,
  ]);
  assert.deepEqual(
    resultGets,
    Array.from({ length: 2 }, () => `/queries/${original.queryId}/result`)
  );
});

const referenceRoot = process.env.SNOWFLAKE_REFERENCE_NODE;

test(
  "official Node observes the same status route and snapshot values",
  { skip: !referenceRoot },
  async () => {
    const require = createRequire(path.join(referenceRoot, "package.json"));
    const sdk = require("snowflake-sdk");
    assert.equal(require("snowflake-sdk/package.json").version, "2.3.1");
    sdk.configure({ logLevel: "OFF" });

    const connection = sdk.createConnection({
      accessUrl: origin,
      account: fixtureAccount,
      authenticator: "OAUTH",
      token: config.token,
      username: config.username,
    });

    await promisify(connection.connect.bind(connection))();

    try {
      assert.equal(await connection.getQueryStatus(missing), "NO_QUERY_DATA");
      assert.equal(await connection.getQueryStatus(running), "RUNNING");
      assert.equal(
        await connection.getQueryStatus(failed),
        "FAILED_WITH_ERROR"
      );
    } finally {
      await promisify(connection.destroy.bind(connection))();
    }
  }
);
