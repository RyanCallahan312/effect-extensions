import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import { openPool, openSession } from "../src/session-js.ts";
import { layer as poolLayer } from "../src/session-pool.ts";
import { layer as sqlLayer } from "../src/session-sql.ts";
import {
  cancelQuery,
  ConnectorSession,
  CurrentQueryTag,
  getQueryStatus,
  layer,
  submitAsync,
  withTransaction,
} from "../src/session.ts";

const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";
const sql = "SELECT ? AS RESULT";
const scalar = 9_007_199_254_740_993n;
const config = { account: "fixture", token: "fixture", username: "fixture" };
const effectConfig = { ...config, token: Redacted.make(config.token) };

const fixture = (
  statuses: string[] = [],
  cancelResponse?: { success: boolean; code?: string }
) => {
  const cancellations: string[] = [];
  const submissions: string[] = [];
  const logouts: string[] = [];
  const reads: string[] = [];
  const controls: string[] = [];
  let logins = 0;

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);
    const { pathname } = new URL(request.url);

    if (pathname === "/session/v1/login-request") {
      logins += 1;

      return Response.json({
        data: { token: `physical-${logins}` },
        success: true,
      });
    }

    const token = request.headers.get("authorization") ?? "";
    assert.match(token, /^Snowflake Token="physical-\d+"$/u);

    if (pathname === "/session") {
      logouts.push(token);

      return Response.json({ success: true });
    }

    const result = {
      queryId,
      queryResultFormat: "json",
      rowset: [[String(scalar)]],
      rowtype: [{ name: "RESULT", scale: 0, type: "fixed" }],
      statementTypeId: 4096,
      total: 1,
    };

    if (pathname === `/monitoring/queries/${queryId}`) {
      assert.equal(request.method, "GET");
      const status = statuses.shift();
      assert.ok(status);

      return Response.json({
        data: { queries: [{ id: queryId, status }] },
        success: true,
      });
    }

    if (pathname === `/queries/${queryId}/result`) {
      assert.equal(request.method, "GET");
      reads.push(token);

      return Response.json({ data: result, success: true });
    }

    if (pathname === `/queries/${queryId}/abort-request`) {
      assert.equal(request.method, "POST");
      assert.equal(request.body, null);
      cancellations.push(token);

      return Response.json(cancelResponse ?? { success: true });
    }

    assert.equal(request.method, "POST");
    assert.equal(pathname, "/queries/v1/query-request");
    const body = await request.json();

    if (["BEGIN TRANSACTION", "COMMIT", "ROLLBACK"].includes(body.sqlText)) {
      controls.push(body.sqlText);
      assert.equal(body.asyncExec, false);

      return Response.json({ data: result, success: true });
    }

    assert.equal(body.sqlText, sql);
    assert.deepEqual(body.bindings, {
      1: { type: "FIXED", value: String(scalar) },
    });

    if (body.asyncExec === false) {
      return Response.json({ data: result, success: true });
    }

    assert.equal(body.asyncExec, true);
    submissions.push(body.parameters.QUERY_TAG);

    return Response.json({ code: "333334", data: { queryId }, success: true });
  };

  return {
    cancellations,
    controls,
    fetch,
    logins: () => logins,
    logouts,
    reads,
    submissions,
  };
};

test("Promise and Effect submit async with exact binds, scope tags and no poll", async (context) => {
  const server = fixture();
  context.mock.method(globalThis, "fetch", server.fetch);
  const session = await openSession(config);
  context.after(session.close);
  assert.equal(
    await session.submitAsync(sql, [scalar], { queryTag: "promise" }),
    queryId
  );

  const result = await Effect.runPromise(
    submitAsync(sql, [scalar]).pipe(
      Effect.provideService(CurrentQueryTag, "effect"),
      Effect.provide(layer(effectConfig)),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.equal(result, queryId);
  assert.deepEqual(server.submissions, ["promise", "effect"]);
  assert.deepEqual(server.reads, []);
});

test(
  "pool pins async submission with its retrieval and returns unresolved work without logout",
  { timeout: 5000 },
  async (context) => {
    const server = fixture();
    context.mock.method(globalThis, "fetch", server.fetch);
    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);
    await pool.withSession(async (pinned, signal) => {
      const id = await pinned.submitAsync(sql, [scalar], {
        queryTag: "pinned",
        signal,
      });

      const restored = await pinned.getResultsFromQueryId(id, { signal });
      assert.equal(restored.batches[0]?.get(0, 0), scalar);
    });
    assert.equal(
      await pool.submitAsync(sql, [scalar], { queryTag: "bare" }),
      queryId
    );
    assert.deepEqual(server.logouts, ['Snowflake Token="physical-1"']);
    const restored = await pool.getResultsFromQueryId(queryId);
    assert.equal(restored.batches[0]?.get(0, 0), scalar);
    assert.deepEqual(await pool.queryValues(sql, [scalar]), [[scalar]]);
    assert.deepEqual(await pool.queryValues(sql, [scalar]), [[scalar]]);
    await pool.close();
    assert.equal(server.logins(), 3);
    assert.deepEqual(server.reads, [
      'Snowflake Token="physical-1"',
      'Snowflake Token="physical-3"',
    ]);
    assert.deepEqual(server.logouts, [
      'Snowflake Token="physical-1"',
      'Snowflake Token="physical-3"',
    ]);
    assert.deepEqual(server.submissions, ["pinned", "bare"]);
  }
);

test("managed pooled transaction rejects async submit before executing that SQL", async () => {
  const server = fixture();

  const error = await Effect.runPromise(
    Effect.flip(withTransaction(submitAsync(sql, [scalar]))).pipe(
      Effect.provide(poolLayer(effectConfig)),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.equal(error.kind, "unsupported");
  assert.equal(error.operation, "transaction");
  assert.deepEqual(server.controls, ["BEGIN TRANSACTION", "ROLLBACK"]);
  assert.deepEqual(server.submissions, []);
});

test("cancel a detached query on its reserved pool session and confirm its status", async (context) => {
  const server = fixture(["RUNNING", "ABORTED"]);
  context.mock.method(globalThis, "fetch", server.fetch);
  const pool = await openPool(config, { maxConnections: 1 });
  context.after(pool.close);

  await pool.withSession(async (session, signal) => {
    const id = await session.submitAsync(sql, [scalar], { signal });
    await session.cancelQuery(id, { signal });
    assert.equal(await session.getQueryStatus(id, { signal }), "RUNNING");
    assert.equal(await session.getQueryStatus(id, { signal }), "ABORTED");
  });

  assert.deepEqual(server.cancellations, ['Snowflake Token="physical-1"']);
  assert.deepEqual(server.logouts, ['Snowflake Token="physical-1"']);
  assert.deepEqual(server.reads, []);
});

test("cancel acknowledgement alone keeps the submitting session's detached job fenced", async () => {
  const server = fixture();

  await Effect.runPromise(
    Effect.gen(function* cancelBeforeObservingStatus() {
      const id = yield* submitAsync(sql, [scalar]);
      yield* cancelQuery(id);

      const blocked = yield* Effect.flip(
        withTransaction(
          Effect.die("transaction body ran before terminal status")
        )
      );

      assert.equal(blocked.operation, "transaction");
    }).pipe(
      Effect.provide(layer(effectConfig)),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.deepEqual(server.cancellations, ['Snowflake Token="physical-1"']);
  assert.deepEqual(server.logouts, []);
});

test("invalid cancel IDs do not check out a pooled session and server rejections retain diagnostics", async () => {
  const server = fixture([], { code: "123456", success: false });

  await Effect.runPromise(
    Effect.gen(function* checkCancellationErrors() {
      const invalid = yield* Effect.flip(cancelQuery("bad/query"));
      assert.equal(invalid.kind, "configuration");
      assert.equal(invalid.operation, "cancel");
      assert.equal(server.logins(), 0);

      const rejected = yield* Effect.flip(cancelQuery(queryId));
      assert.equal(rejected.kind, "statement");
      assert.equal(rejected.operation, "cancel");
      assert.equal(rejected.code, "123456");
      assert.equal(rejected.queryId, queryId);
    }).pipe(
      Effect.provide(poolLayer(effectConfig)),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.deepEqual(server.cancellations, ['Snowflake Token="physical-1"']);
});

test("a physical SqlClient can enter a transaction after observing a terminal job", async () => {
  const server = fixture(["RUNNING", "SUCCESS"]);
  await Effect.runPromise(
    Effect.gen(function* observeDetachedJob() {
      const client = yield* SqlClient;

      const id = yield* submitAsync(sql, [scalar]).pipe(
        Effect.provideService(CurrentQueryTag, "before-transaction")
      );

      assert.equal(yield* getQueryStatus(id), "RUNNING");

      const blocked = yield* Effect.flip(
        client.withTransaction(Effect.die("transaction body ran"))
      );

      assert.equal(blocked.reason.operation, "transaction");
      assert.deepEqual(server.controls, []);
      assert.equal(yield* getQueryStatus(id), "SUCCESS");

      yield* client.withTransaction(
        Effect.gen(function* runTransaction() {
          const rejected = yield* Effect.flip(submitAsync(sql, [scalar]));
          assert.equal(rejected.operation, "transaction");
          assert.deepEqual(yield* client.unsafe(sql, [scalar]), [
            { RESULT: scalar },
          ]);
        })
      );
    }).pipe(
      Effect.provide(sqlLayer(effectConfig)),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );
  assert.deepEqual(server.submissions, ["before-transaction"]);
  assert.deepEqual(server.controls, ["BEGIN TRANSACTION", "COMMIT"]);
  assert.equal(server.logins(), 1);
  assert.deepEqual(server.logouts, ['Snowflake Token="physical-1"']);
});

test("custom Effect sessions can omit async submission", () => {
  const unavailable = Effect.die("unexpected SQL execution");

  const error = Effect.runSync(
    submitAsync(sql, [scalar]).pipe(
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

  assert.equal(error.kind, "unsupported");
  assert.equal(error.operation, "submit");
});
