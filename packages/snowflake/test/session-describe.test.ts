import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { openPool, openSession } from "../src/session-js.ts";
import {
  ConnectorSession,
  CurrentQueryTag,
  describe,
  layer,
  SessionError,
} from "../src/session.ts";
import type { ConnectorSessionService } from "../src/session.ts";

const config = { account: "fixture", token: "fixture", username: "fixture" };
const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";

const columns = [
  { name: "LABEL", nullable: false, precision: 38, scale: 0, type: "fixed" },
  { byteLength: 16, length: 0, name: "LABEL", type: "text" },
];

const description = { columns, numberOfBinds: 1, queryId };
const deadline = { timeout: 5000 };

interface Submission {
  readonly describeOnly?: boolean;
  readonly parameters?: Readonly<Record<string, string | number>>;
  readonly bindings?: Readonly<Record<string, { type: string; value: string }>>;
  readonly sqlText: string;
}

const fixture = () => {
  let logins = 0;
  let pendingRequest: string | null = null;
  const calls: string[] = [];
  const requests: Submission[] = [];
  const dispatched = Promise.withResolvers<AbortSignal>();

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);
    const url = new URL(request.url);

    if (url.pathname === "/session/v1/login-request") {
      logins += 1;
      calls.push(`login:${logins}`);

      return Response.json({
        data: { token: `session-${logins}` },
        success: true,
      });
    }

    const token = /^Snowflake Token="session-(?<id>\d+)"$/u.exec(
      request.headers.get("Authorization") ?? ""
    )?.groups?.id;

    assert.ok(token);

    if (url.pathname === "/session") {
      calls.push(`logout:${token}`);

      return Response.json({ success: true });
    }

    if (url.pathname === "/queries/v1/abort-request") {
      assert.deepEqual(await request.json(), { requestId: pendingRequest });
      calls.push(`abort:${token}`);

      return Response.json({ success: true });
    }

    assert.equal(url.pathname, "/queries/v1/query-request");
    const body: Submission = await request.json();
    requests.push(body);
    calls.push(`${token}:${body.sqlText}`);

    if (body.sqlText === "SELECT waiting") {
      assert.equal(body.describeOnly, true);
      pendingRequest = url.searchParams.get("requestId");
      assert.ok(pendingRequest);
      const pending = Promise.withResolvers<Response>();

      request.signal.addEventListener(
        "abort",
        () => pending.reject(request.signal.reason),
        {
          once: true,
        }
      );
      dispatched.resolve(request.signal);

      return pending.promise;
    }

    if (body.describeOnly === true) {
      return Response.json({
        data: {
          numberOfBinds: 1,
          queryId,
          queryResultFormat: "arrow",
          returned: 0,
          rowsetBase64: "",
          rowtype: columns,
          total: 0,
        },
        success: true,
      });
    }

    assert.ok(
      body.sqlText === "BEGIN TRANSACTION" || body.sqlText === "COMMIT"
    );

    return Response.json({
      data: {
        queryId,
        queryResultFormat: "json",
        rowset: [],
        rowtype: [],
        statementTypeId: 20_480,
      },
      success: true,
    });
  };

  return { calls, dispatched, fetch, requests };
};

const mockFetch = (context: TestContext) => {
  const server = fixture();

  context.mock.method(globalThis, "fetch", server.fetch);

  return server;
};

test("contextual connector describe binds inputs and preserves frozen original metadata", async () => {
  const server = fixture();

  const result = await Effect.runPromise(
    describe("SELECT ?", [9_007_199_254_740_993n]).pipe(
      Effect.provideService(CurrentQueryTag, "describe-tag"),
      Effect.provide(
        layer({
          ...config,
          token: Redacted.make(config.token),
          transformResultNames: () =>
            assert.fail("describe must preserve column names"),
        })
      ),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.deepEqual(result, description);
  assert.ok(Object.isFrozen(result.columns));
  assert.ok(result.columns.every((column) => Object.isFrozen(column)));
  assert.deepEqual(server.calls, ["login:1", "1:SELECT ?", "logout:1"]);
  assert.deepEqual(server.requests[0]?.bindings, {
    "1": { type: "FIXED", value: "9007199254740993" },
  });
  assert.equal(server.requests[0]?.describeOnly, true);
  assert.equal(server.requests[0]?.parameters?.QUERY_TAG, "describe-tag");
});

const unexpected = () => Effect.die("Custom connector must not execute SQL");

const unexpectedStream = () => Stream.fromEffect(unexpected());

test("describe on a custom connector without support cannot fall back to query", async () => {
  const legacy = {
    execute: unexpected,
    query: unexpected,
    queryValues: unexpected,
    stream: unexpectedStream,
    streamArrowBatches: unexpectedStream,
    streamValues: unexpectedStream,
  } satisfies ConnectorSessionService;

  const error = await Effect.runPromise(
    describe("SELECT must_not_run").pipe(
      Effect.provideService(ConnectorSession, legacy),
      Effect.flip
    )
  );

  assert.ok(error instanceof SessionError);
  assert.equal(error.operation, "describe");
  assert.equal(error.kind, "unsupported");
});

test(
  "pooled JavaScript describe honors leases, scoped tags and queued abort",
  deadline,
  async (context) => {
    const { calls, requests } = mockFetch(context);
    const pool = await openPool(config, { maxConnections: 1 });

    context.after(pool.close);
    const entered = Promise.withResolvers<boolean>();
    const release = Promise.withResolvers<boolean>();

    const borrowed = pool.withSession(
      async (session) => {
        assert.deepEqual(await session.describe("SELECT first"), description);
        entered.resolve(true);
        await release.promise;

        return session.describe("SELECT second", undefined, {
          queryTag: "override",
        });
      },
      { queryTag: "lease" }
    );

    await entered.promise;
    const controller = new AbortController();

    const cancelled = assert.rejects(
      pool.describe("SELECT must_not_run", undefined, {
        signal: controller.signal,
      }),
      /queued describe cancelled/u
    );

    controller.abort(new Error("queued describe cancelled"));
    await cancelled;
    assert.deepEqual(calls, ["login:1", "1:SELECT first"]);

    release.resolve(true);
    assert.deepEqual(await borrowed, description);
    assert.deepEqual(
      await pool.transaction(
        (session) => session.describe("SELECT transactional"),
        { queryTag: "transaction" }
      ),
      description
    );

    await pool.close();
    assert.deepEqual(calls, [
      "login:1",
      "1:SELECT first",
      "1:SELECT second",
      "1:BEGIN TRANSACTION",
      "1:SELECT transactional",
      "1:COMMIT",
      "logout:1",
    ]);
    assert.deepEqual(
      requests
        .filter((request) => request.describeOnly === true)
        .map((request) => request.parameters?.QUERY_TAG),
      ["lease", "override", "transaction"]
    );
  }
);

test(
  "JavaScript describe cancellation aborts a dispatched request",
  deadline,
  async (context) => {
    const { calls, dispatched } = mockFetch(context);
    const session = await openSession(config);

    context.after(session.close);
    const controller = new AbortController();

    const cancelled = assert.rejects(
      session.describe("SELECT waiting", undefined, {
        signal: controller.signal,
      }),
      /describe cancelled/u
    );

    const signal = await dispatched.promise;

    controller.abort(new Error("describe cancelled"));
    await cancelled;
    assert.equal(signal.aborted, true);
    await session.close();

    assert.deepEqual(calls, [
      "login:1",
      "1:SELECT waiting",
      "abort:1",
      "logout:1",
    ]);
  }
);
