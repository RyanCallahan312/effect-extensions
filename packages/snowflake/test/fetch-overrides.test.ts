import assert from "node:assert/strict";
import { test } from "node:test";

import { createClient } from "../src/js.ts";
import { openPool } from "../src/session-js.ts";

const queryId = "4455d28f-390c-471a-b472-b28da75a4096";
const columns = [{ name: "ID", scale: 0, type: "fixed" }];

test("isolates Promise Fetch overrides and sends SQL API credentials only to its host", async (context) => {
  const makeClient = (host: string, token: string, id: bigint) => {
    const fetch: typeof globalThis.fetch = (input, init) => {
      const url = new URL(String(input));
      const headers = new Headers(init?.headers);

      assert.equal(url.host, host);
      assert.equal(headers.get("authorization"), `Bearer ${token}`);
      assert.equal(init?.redirect, "error");
      assert.equal(init?.credentials, "omit");
      assert.equal(init?.referrerPolicy, "no-referrer");

      return Promise.resolve(
        Response.json({
          data: [[String(id)]],
          resultSetMetaData: { rowType: columns },
          statementHandle: queryId,
        })
      );
    };

    const client = createClient({ account: "fixture", fetch, host, token });
    context.after(client.close);

    return client;
  };

  const first = makeClient("tenant-a.example.test", "first-token", 11n);
  const second = makeClient("tenant-b.example.test", "second-token", 22n);

  assert.deepEqual(
    await Promise.all([
      first.queryValues("SELECT 11"),
      second.queryValues("SELECT 22"),
    ]),
    [[[11n]], [[22n]]]
  );
});

test("a pool routes trusted origins without leaking session credentials and blocks unlisted storage locally", async (context) => {
  const paths: string[] = [];
  const blocked: string[] = [];

  const storageFetch: typeof globalThis.fetch = (input, init) => {
    const request = new Request(input, init);
    const url = new URL(request.url);
    paths.push(url.pathname);
    assert.equal(url.host, "storage.example.test");
    assert.equal(url.search, "?signature=a%2Bb");
    assert.equal(init?.credentials, "omit");
    assert.equal(request.redirect, "manual");
    assert.equal(request.headers.get("authorization"), null);
    assert.equal(request.headers.get("cookie"), null);

    return Promise.resolve(new Response('["9007199254740993"]'));
  };

  const warehouseFetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);
    const url = new URL(request.url);
    paths.push(url.pathname);
    assert.equal(url.host, "gateway.example.test");
    assert.equal(init?.credentials, "omit");
    assert.equal(request.redirect, "error");

    if (url.pathname === "/session/v1/login-request") {
      return Response.json({
        data: { token: "fixture-session" },
        success: true,
      });
    }

    assert.equal(
      request.headers.get("authorization"),
      'Snowflake Token="fixture-session"'
    );

    if (url.pathname === "/session") {
      return Response.json({ success: true });
    }

    const { sqlText } = await request.json();

    if (sqlText === "SELECT 42" || sqlText === "SELECT blocked") {
      return Response.json({
        data: {
          chunks: [
            {
              rowCount: 1,
              url:
                sqlText === "SELECT 42"
                  ? "https://storage.example.test/chunk?signature=a%2Bb"
                  : "https://storage.example.test.evil.invalid/chunk?signature=secret",
            },
          ],
          queryId,
          queryResultFormat: "json",
          rowtype: columns,
          statementTypeId: 4096,
          total: 1,
        },
        success: true,
      });
    }

    assert.match(sqlText, /^(?:BEGIN TRANSACTION|COMMIT)$/u);

    return Response.json({
      data: {
        queryId,
        queryResultFormat: "json",
        statementTypeId: 20_480,
        total: 0,
      },
      success: true,
    });
  };

  const routes = new Map([
    ["https://gateway.example.test", warehouseFetch],
    ["https://storage.example.test", storageFetch],
  ]);

  const pool = await openPool({
    account: "fixture",
    fetch(input, init) {
      const { origin } = new URL(input instanceof Request ? input.url : input);
      const send = routes.get(origin);

      if (!send) {
        blocked.push(origin);

        return Promise.resolve(new Response(null, { status: 403 }));
      }

      return send(input, init);
    },
    host: "gateway.example.test",
    token: "fixture-credential",
    username: "fixture",
  });

  context.after(pool.close);

  const rows = await pool.transaction((tx) => tx.queryValues("SELECT 42"));

  assert.deepEqual(rows, [[9_007_199_254_740_993n]]);
  await assert.rejects(pool.queryValues("SELECT blocked"), {
    operation: "chunk",
    status: 403,
  });
  assert.deepEqual(blocked, ["https://storage.example.test.evil.invalid"]);
  await pool.close();

  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/chunk",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});
