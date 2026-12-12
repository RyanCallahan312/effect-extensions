import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { openPool } from "../src/session-js.ts";
import {
  ConnectorSession,
  getResultsFromQueryId,
  layer,
  SessionError,
} from "../src/session.ts";

const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";
const resultPath = `/queries/${queryId}/result`;
const options = { account: "fixture", token: "fixture", username: "fixture" };
const close = () => Response.json({ success: true });

const login = () =>
  Response.json({ data: { token: "physical" }, success: true });

test("Effect retrieves ordered JSON result chunks by ID with exact original metadata", async () => {
  const paths: string[] = [];

  const fetch: typeof globalThis.fetch = (input, init) => {
    const request = new Request(input, init);
    const { pathname } = new URL(request.url);
    paths.push(pathname);

    if (pathname === "/session/v1/login-request") {
      return Promise.resolve(login());
    }

    if (pathname === "/session") {
      return Promise.resolve(close());
    }

    assert.equal(request.method, "GET");

    if (pathname === "/chunk") {
      assert.equal(request.headers.get("authorization"), null);

      return Promise.resolve(
        new Response('["9007199254740994","chunk"],[null,"last"]')
      );
    }

    assert.equal(pathname, resultPath);
    assert.equal(
      request.headers.get("authorization"),
      'Snowflake Token="physical"'
    );

    return Promise.resolve(
      Response.json({
        data: {
          chunks: [{ rowCount: 2, url: "https://storage.example.test/chunk" }],
          queryId,
          queryResultFormat: "json",
          rowset: [["9007199254740993", "inline"]],
          rowtype: [
            { name: "DUP", scale: 0, type: "fixed" },
            { name: "DUP", type: "text" },
          ],
          total: 3,
        },
        success: true,
      })
    );
  };

  const actual = await Effect.runPromise(
    getResultsFromQueryId(queryId.toUpperCase()).pipe(
      Effect.provide(
        layer({
          ...options,
          token: Redacted.make(options.token),
          transformResultNames: () => {
            throw new Error("raw name transform must not run");
          },
        })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.equal(actual.queryId, queryId);
  assert.equal(actual.format, "json");
  assert.equal(actual.numRows, 3);
  assert.deepEqual(actual.names, ["DUP", "DUP"]);
  assert.ok(Object.isFrozen(actual.columns));
  assert.ok(actual.columns?.every(Object.isFrozen));
  const [inline, chunk] = actual.batches;
  assert.equal(inline?.get(0, 0), 9_007_199_254_740_993n);
  assert.equal(chunk?.get(0, 0), 9_007_199_254_740_994n);
  assert.equal(chunk?.get(1, 0), null);
  assert.equal(chunk?.get(1, 1), "last");
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    resultPath,
    "/chunk",
    "/session",
  ]);
});

test(
  "pinned Promise pool retrieves detached Arrow batches and validates before login",
  { timeout: 5000 },
  async (context) => {
    const ipc = readFileSync(
      new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
    );

    let logins = 0;
    let gets = 0;
    context.mock.method(
      globalThis,
      "fetch",
      (input: URL, init: RequestInit) => {
        const { pathname } = new URL(input);

        if (pathname === "/session/v1/login-request") {
          logins += 1;

          return Promise.resolve(login());
        }

        if (pathname === "/session") {
          return Promise.resolve(close());
        }

        assert.equal(pathname, resultPath);
        assert.equal(init.method, "GET");
        assert.equal(
          new Headers(init.headers).get("authorization"),
          'Snowflake Token="physical"'
        );
        gets += 1;

        return Promise.resolve(
          Response.json({
            data: {
              queryId,
              queryResultFormat: "arrow",
              rowsetBase64: ipc.toString("base64"),
              rowtype: [
                { name: "ID", precision: 38, scale: 0, type: "fixed" },
                { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
                { name: "B", type: "boolean" },
                { name: "OCTETS", type: "binary" },
                { name: "TXT", type: "text" },
              ],
              total: 1,
            },
            success: true,
          })
        );
      }
    );
    const pool = await openPool(options, { maxConnections: 1 });
    context.after(pool.close);
    await assert.rejects(
      pool.getResultsFromQueryId("../../bad"),
      (error) =>
        error instanceof SessionError &&
        error.operation === "result" &&
        error.kind === "configuration"
    );
    assert.equal(logins, 0);

    const result = await pool.withSession((session, signal) =>
      session.getResultsFromQueryId(queryId, { signal })
    );

    await pool.close();
    assert.equal(logins, 1);
    assert.equal(gets, 1);
    assert.equal(result.format, "arrow");
    const [batch] = result.batches;
    assert.equal(batch?.get(0, 0), 9_007_199_254_740_993n);
    const copied = batch?.get(0, 3);
    assert.ok(copied instanceof Uint8Array);
    copied[0] = 42;
    assert.deepEqual(batch?.get(0, 3), Uint8Array.of(0, 255));
  }
);

test("custom Effect sessions can omit result-by-ID without executing SQL", () => {
  const unavailable = Effect.die("unexpected SQL execution");

  const result = Effect.runSync(
    getResultsFromQueryId(queryId).pipe(
      Effect.provideService(
        ConnectorSession,
        ConnectorSession.of({
          execute: () => unavailable,
          query: () => unavailable,
          queryValues: () => unavailable,
          stream: () => Stream.fromEffect(unavailable),
          streamArrowBatches: () => Stream.fromEffect(unavailable),
          streamValues: () => Stream.fromEffect(unavailable),
        })
      ),
      Effect.flip
    )
  );

  assert.equal(result.kind, "unsupported");
  assert.equal(result.operation, "result");
});
