import assert from "node:assert/strict";
import process from "node:process";

import { Effect } from "effect";

import { firstEffectQuery, firstJavaScriptQuery } from "./first-query.mjs";
import {
  pooledEffectTransaction,
  pooledJavaScriptTransaction,
} from "./pooled-transaction.mjs";

const value = 9_007_199_254_740_993n;
const token = "replay-only";

/** @satisfies {import("@rc312/snowflake/js").ClientOptions & { token: string }} */
const config = {
  account: "example.invalid",
  host: "example.invalid",
  token,
  tokenType: "OAUTH",
};

/** @satisfies {import("@rc312/snowflake/session-js").SessionOptions & { token: string }} */
const connectorConfig = {
  ...config,
  resultFormat: "json",
  username: "replay-user",
};

const statement = "SELECT CAST(? AS NUMBER(38, 0)) AS ANSWER";
const queryId = "6c87e324-eab1-4f11-8e17-c493f414e9ea";
const column = { name: "ANSWER", precision: 38, scale: 0, type: "fixed" };

// Replay the same SQL API and JSON connector response shapes as the packed
// protocol fixture. Every request is intercepted, and unknown requests fail.
/** @type {string[]} */
const transcript = [];

/** @type {typeof globalThis.fetch} */
const replay = async (input, init) => {
  const request = new Request(input, init);
  const url = new URL(request.url);
  assert.equal(url.origin, "https://example.invalid");
  assert.equal(request.method, "POST");

  if (url.pathname === "/api/v2/statements") {
    assert.equal(request.headers.get("Authorization"), `Bearer ${token}`);
    const body = await request.json();
    assert.equal(body.statement, statement);
    assert.deepEqual(body.bindings, {
      1: { type: "FIXED", value: String(value) },
    });
    transcript.push("SQL API SELECT");

    return Response.json({
      data: [[String(value)]],
      resultSetMetaData: {
        partitionInfo: [{ rowCount: 1 }],
        rowType: [column],
      },
      statementHandle: queryId,
    });
  }

  if (url.pathname === "/session/v1/login-request") {
    const { data } = await request.json();
    assert.equal(data.LOGIN_NAME, connectorConfig.username);
    assert.equal(data.TOKEN, token);
    transcript.push("login");

    return Response.json({ data: { token: "replay-session" }, success: true });
  }

  assert.equal(
    request.headers.get("Authorization"),
    'Snowflake Token="replay-session"'
  );

  if (url.pathname === "/session") {
    assert.equal(url.searchParams.get("delete"), "true");
    transcript.push("logout");

    return Response.json({ success: true });
  }

  assert.equal(url.pathname, "/queries/v1/query-request");
  const { bindings, sqlText } = await request.json();
  transcript.push(sqlText);

  if (sqlText === statement) {
    const binding = bindings["1"];
    assert.equal(binding.type, "FIXED");
    assert.ok([String(value), String(value + 1n)].includes(binding.value));

    return Response.json({
      data: {
        queryId,
        queryResultFormat: "json",
        rowset: [[binding.value]],
        rowtype: [column],
        statementTypeId: 4096,
        total: 1,
      },
      success: true,
    });
  }

  assert.ok(["BEGIN TRANSACTION", "COMMIT"].includes(sqlText));

  return Response.json({
    data: {
      queryId,
      queryResultFormat: "json",
      rowset: [["Statement executed successfully."]],
      rowtype: [{ name: "status", type: "text" }],
      statementTypeId: 20_480,
    },
    success: true,
  });
};

const sqlApi = { ...config, fetch: replay };
const connector = { ...connectorConfig, fetch: replay };
const expected = [{ ANSWER: value }];

assert.deepEqual(
  await Effect.runPromise(firstEffectQuery(sqlApi, value)),
  expected
);

assert.deepEqual(await firstJavaScriptQuery(sqlApi, value), expected);

const expectedTransaction = [...expected, { ANSWER: value + 1n }];

assert.deepEqual(
  await Effect.runPromise(pooledEffectTransaction(connector, value)),
  expectedTransaction
);

assert.deepEqual(
  await pooledJavaScriptTransaction(connector, value),
  expectedTransaction
);

const transaction = [
  "login",
  "BEGIN TRANSACTION",
  statement,
  statement,
  "COMMIT",
  "logout",
];

assert.deepEqual(transcript, [
  "SQL API SELECT",
  "SQL API SELECT",
  ...transaction,
  ...transaction,
]);

process.stdout.write(
  `Effect and JavaScript bound query: ANSWER = ${value}n\n` +
    `Effect and JavaScript pooled transaction: ANSWER = ${value}n, ${value + 1n}n (committed and closed)\n`
);
