import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { Effect, Redacted } from "effect";

import { openPool, openSession } from "../src/session-js.ts";
import { ConnectorSession, layer } from "../src/session.ts";

const config = {
  account: "fixture",
  tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
  username: "fixture",
} as const;

const credential = "private-programmatic-credential";
const originalSession = "fixture-session-1";
const rotatedSession = "fixture-session-2";
const masterToken = "fixture-master";
const statement = "SELECT ? AS VALUE";

const mockPatExchange = (context: TestContext) => {
  const paths: string[] = [];
  let submitted: string | undefined;
  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const url = new URL(input);
      assert.equal(url.origin, "https://fixture.snowflakecomputing.com");
      const path = url.pathname;
      const request = new Request(input, init);
      const authorization = request.headers.get("Authorization");
      const text = await request.text();
      const body = text.length === 0 ? undefined : JSON.parse(text);
      paths.push(path);

      if (path === "/session/v1/login-request") {
        assert.equal(authorization, null);
        assert.equal(body.data.AUTHENTICATOR, "PROGRAMMATIC_ACCESS_TOKEN");
        assert.equal(body.data.TOKEN, credential);
        assert.equal(body.data.LOGIN_NAME, config.username);
        assert.equal(Object.hasOwn(body.data, "PASSWORD"), false);

        return Response.json({
          data: { masterToken, token: originalSession },
          success: true,
        });
      }

      assert.equal(text.includes(credential), false);
      assert.equal(authorization?.includes(credential), false);

      if (path === "/session/token-request") {
        assert.equal(authorization, `Snowflake Token="${masterToken}"`);
        assert.deepEqual(body, {
          oldSessionToken: originalSession,
          requestType: "RENEW",
        });

        return Response.json({
          data: { sessionToken: rotatedSession },
          success: true,
        });
      }

      if (path === "/session") {
        assert.equal(url.searchParams.get("delete"), "true");
        assert.equal(authorization, `Snowflake Token="${rotatedSession}"`);

        return Response.json({ success: true });
      }

      assert.equal(path, "/queries/v1/query-request");
      assert.equal(body.sqlText, statement);
      assert.deepEqual(body.bindings, {
        1: { type: "TEXT", value: "fixture-row" },
      });

      if (submitted === undefined) {
        assert.equal(authorization, `Snowflake Token="${originalSession}"`);
        submitted = text;

        return Response.json({ code: "390112", success: false });
      }

      assert.equal(text, submitted);
      assert.equal(authorization, `Snowflake Token="${rotatedSession}"`);

      return Response.json({
        data: {
          queryId: "fixture-query",
          queryResultFormat: "json",
          rowset: [["fixture-row"]],
          rowtype: [{ name: "VALUE", type: "text" }],
          statementTypeId: 4096,
          total: 1,
        },
        success: true,
      });
    }
  );

  return paths;
};

const expectedExchange = [
  "/session/v1/login-request",
  "/queries/v1/query-request",
  "/session/token-request",
  "/queries/v1/query-request",
  "/session",
];

test("Effect sessions read a redacted PAT once and use only issued tokens after login", async (context) => {
  const trace = mockPatExchange(context);
  let supplied = 0;

  const sessionLayer = layer({
    ...config,
    token: Effect.sync(() => {
      supplied += 1;

      return Redacted.make(credential);
    }),
  });

  const rows = await Effect.runPromise(
    ConnectorSession.use((session) =>
      session.queryValues(statement, ["fixture-row"])
    ).pipe(Effect.provide(sessionLayer))
  );

  assert.deepEqual(rows, [["fixture-row"]]);
  assert.equal(supplied, 1);
  assert.deepEqual(trace, expectedExchange);
});

test("JavaScript sessions accept a PAT supplier and lazy pooled sessions supply it at checkout", async (context) => {
  const trace = mockPatExchange(context);
  let supplied = 0;

  const pool = await openPool(
    {
      ...config,
      token: () => {
        supplied += 1;

        return Promise.resolve(credential);
      },
    },
    { maxConnections: 1 }
  );

  context.after(pool.close);
  assert.equal(supplied, 0);
  assert.deepEqual(trace, []);
  assert.deepEqual(await pool.queryValues(statement, ["fixture-row"]), [
    ["fixture-row"],
  ]);
  await pool.close();
  assert.equal(supplied, 1);
  assert.deepEqual(trace, expectedExchange);
});

test("JavaScript single sessions accept a plain PAT", async (context) => {
  const trace = mockPatExchange(context);
  const session = await openSession({ ...config, token: credential });
  context.after(session.close);
  assert.deepEqual(await session.queryValues(statement, ["fixture-row"]), [
    ["fixture-row"],
  ]);
  await session.close();
  assert.deepEqual(trace, expectedExchange);
});
