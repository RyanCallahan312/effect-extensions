import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { openPool, openSession } from "../src/session-js.ts";
import type { SessionConnection } from "../src/session-js.ts";

const config = { account: "fixture", token: "fixture", username: "fixture" };
const limit = { timeout: 5000 };

const assertRejectionIdentity = async (
  work: Promise<unknown>,
  reason: Error
) => {
  try {
    await work;
  } catch (error) {
    assert.equal(error, reason);

    return;
  }

  assert.fail("expected cancellation to reject");
};

const mockServer = (
  context: TestContext,
  abortStatus = 200,
  queryResponse?: (
    sql: string,
    signal: AbortSignal
  ) => Promise<Response> | Response | undefined
) => {
  const calls: string[] = [];
  const pending = Promise.withResolvers<boolean>();
  let logins = 0;
  let pendingRequestId: string | null = null;

  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const url = new URL(input);

      if (url.pathname === "/session/v1/login-request") {
        logins += 1;
        calls.push(`login:${logins}`);

        return Response.json({
          data: { token: `physical-${logins}` },
          success: true,
        });
      }

      const auth = new Headers(init.headers).get("authorization");

      const token = /^Snowflake Token="physical-(?<id>\d+)"$/u.exec(auth ?? "")
        ?.groups?.id;

      assert.ok(token);

      if (url.pathname === "/session") {
        calls.push(`logout:${token}`);

        return Response.json({ success: true });
      }

      if (url.pathname === "/queries/v1/abort-request") {
        const body = await new Request(url, init).json();

        assert.equal(init.method, "POST");
        assert.ok(pendingRequestId);
        assert.deepEqual(body, { requestId: pendingRequestId });
        calls.push(`abort:${token}`);

        return Response.json(
          { success: abortStatus === 200 },
          { status: abortStatus }
        );
      }

      assert.equal(url.pathname, "/queries/v1/query-request");

      const { sqlText }: { sqlText: string } = await new Request(
        url,
        init
      ).json();

      calls.push(`${token}:${sqlText}`);

      assert.ok(init.signal);
      const override = queryResponse?.(sqlText, init.signal);

      if (override !== undefined) {
        return override;
      }

      if (sqlText === "INSERT INTO target VALUES (1)") {
        const reply = Promise.withResolvers<Response>();
        const { signal } = init;
        assert.ok(signal);
        pendingRequestId = url.searchParams.get("requestId");
        signal.addEventListener("abort", () => reply.reject(signal.reason), {
          once: true,
        });
        pending.resolve(true);

        return reply.promise;
      }

      return Response.json({
        data: {
          queryId: `query-${calls.length}`,
          queryResultFormat: "json",
          rowset: [[token]],
          rowtype: [{ name: "N", scale: 0, type: "fixed" }],
          statementTypeId: 4096,
          total: 1,
        },
        success: true,
      });
    }
  );

  return { calls, pending };
};

test(
  "openPool validates a lazy configuration without logging in",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    await assert.rejects(openPool({ ...config, account: "invalid account" }), {
      kind: "configuration",
    });
    await assert.rejects(openPool(config, { maxConnections: 0 }), {
      kind: "configuration",
    });
    await assert.rejects(openPool(config, { maxWaiting: -1 }), {
      kind: "configuration",
    });
    await assert.rejects(openPool(config, { acquireTimeout: "Infinity" }), {
      kind: "configuration",
    });
    const invalidFormat = { ...config, resultFormat: "csv" };
    await assert.rejects(
      // @ts-expect-error Validate binary ownership before the first checkout.
      openPool({ ...config, binaryMode: null }),
      { kind: "configuration", operation: "configure" }
    );
    await assert.rejects(
      // @ts-expect-error Test runtime validation for plain JavaScript callers.
      openPool(invalidFormat),
      { kind: "configuration", operation: "configure" }
    );
    await assert.rejects(
      openPool(config, undefined, {
        signal: AbortSignal.abort(new Error("open cancelled")),
      }),
      /open cancelled/u
    );
    const pool = await openPool(config);
    context.after(pool.close);
    assert.deepEqual(await pool.stats(), {
      borrowed: 0,
      idle: 0,
      open: 0,
      renewalFailures: 0,
      renewals: 0,
      retired: 0,
      waiting: 0,
    });
    await pool.close();
    assert.deepEqual(calls, []);
  }
);

test(
  "Promise readiness honors abort, reuses the pool-owned login, and submits no SQL",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    const providerEntered = Promise.withResolvers<AbortSignal>();
    const credential = Promise.withResolvers<string>();

    const pool = await openPool(
      {
        ...config,
        token: (signal) => {
          providerEntered.resolve(signal);

          return credential.promise;
        },
      },
      { maxConnections: 1, maxWaiting: 0 }
    );

    context.after(pool.close);

    assert.deepEqual(calls, []);
    const controller = new AbortController();
    const reason = new Error("readiness cancelled");

    const rejected = assertRejectionIdentity(
      pool.ready({ signal: controller.signal, timeout: "1 second" }),
      reason
    );

    const loginSignal = await providerEntered.promise;
    await assert.rejects(pool.ready(), { kind: "capacity" });
    controller.abort(reason);
    await rejected;

    const afterAbort = await pool.stats();
    assert.equal(afterAbort.waiting, 0);
    assert.equal(loginSignal.aborted, false);

    credential.resolve("fixture");
    await pool.ready();

    const afterReady = await pool.stats();
    assert.equal(afterReady.idle, 1);
    await pool.close();
    await assert.rejects(pool.ready(), /closed/u);
    assert.deepEqual(calls, ["login:1", "logout:1"]);
  }
);

test(
  "closing a Promise pool preserves a successful already-started COMMIT",
  limit,
  async (context) => {
    const entered = Promise.withResolvers<AbortSignal>();
    const reply = Promise.withResolvers<Response>();
    let committed = false;

    const { calls } = mockServer(context, 200, (sql, signal) => {
      if (sql === "COMMIT") {
        entered.resolve(signal);

        return reply.promise;
      }

      if (sql === "read committed change") {
        return Response.json({
          data: {
            queryId: "observed-query",
            queryResultFormat: "json",
            rowset: [[committed ? "1" : "0"]],
            rowtype: [{ name: "N", scale: 0, type: "fixed" }],
            statementTypeId: 4096,
            total: 1,
          },
          success: true,
        });
      }
    });

    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);

    const work = pool.transaction((tx) =>
      tx.queryValues("stage prospective change")
    );

    const signal = await entered.promise;
    const closing = pool.close();
    const stillRunning = !signal.aborted;
    committed = true;
    reply.resolve(
      Response.json({
        data: {
          queryId: "committed-query",
          queryResultFormat: "json",
          rowtype: "invalid result metadata",
          statementTypeId: 20_480,
        },
        success: true,
      })
    );

    assert.deepEqual(await work, [[1n]]);
    await closing;
    assert.equal(stillRunning, true);
    assert.deepEqual(calls, [
      "login:1",
      "1:BEGIN TRANSACTION",
      "1:stage prospective change",
      "1:COMMIT",
      "logout:1",
    ]);

    const observer = await openSession(config);

    try {
      assert.deepEqual(await observer.queryValues("read committed change"), [
        [1n],
      ]);
      assert.equal(calls.at(-1), "2:read committed change");
    } finally {
      await observer.close();
    }
  }
);

test(
  "aborting an already-started COMMIT preserves its ambiguous outcome",
  limit,
  async (context) => {
    const entered = Promise.withResolvers<AbortSignal>();
    const reply = Promise.withResolvers<Response>();

    const { calls } = mockServer(context, 200, (sql, signal) => {
      if (sql === "COMMIT") {
        entered.resolve(signal);

        return reply.promise;
      }
    });

    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);

    const caller = new AbortController();

    const outcome = Promise.allSettled([
      pool.transaction((tx) => tx.queryValues("transaction body"), {
        signal: caller.signal,
      }),
    ]);

    const signal = await entered.promise;
    caller.abort(new Error("caller stopped waiting"));
    const stillRunning = !signal.aborted;
    reply.reject(new Error("link failed before COMMIT acknowledgement"));

    const [failure] = await outcome;
    assert.ok(failure);
    assert.equal(failure.status, "rejected");

    const diagnostics = getSnowflakeDiagnostics(failure.reason);
    assert.equal(diagnostics?.outcome, "commit-unknown");
    assert.equal(diagnostics.operation, "transaction");
    assert.match(diagnostics.requestId ?? "", /^[\da-f-]{36}$/iu);
    assert.equal(stillRunning, true);
    assert.deepEqual(await pool.queryValues("after lost commit"), [[2n]]);
    await pool.close();
    assert.deepEqual(calls, [
      "login:1",
      "1:BEGIN TRANSACTION",
      "1:transaction body",
      "1:COMMIT",
      "logout:1",
      "login:2",
      "2:after lost commit",
      "logout:2",
    ]);
  }
);

test(
  "aborting a checkout during credential acquisition releases its slot and close aborts the shared credential work",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    const providerEntered = Promise.withResolvers<AbortSignal>();
    const credential = Promise.withResolvers<string>();

    const pool = await openPool(
      {
        ...config,
        token: (signal) => {
          providerEntered.resolve(signal);

          return credential.promise;
        },
      },
      { maxConnections: 1, maxWaiting: 0 }
    );

    context.after(pool.close);
    const controller = new AbortController();
    const reason = new Error("checkout cancelled before login");

    const started = pool.queryValues("must not submit", undefined, {
      signal: controller.signal,
    });

    const rejected = assertRejectionIdentity(started, reason);
    const loginSignal = await providerEntered.promise;
    controller.abort(reason);
    await rejected;
    const afterAbort = await pool.stats();
    assert.equal(afterAbort.waiting, 0);
    assert.equal(loginSignal.aborted, false);
    await pool.close();
    assert.equal(loginSignal.aborted, true);
    assert.deepEqual(calls, []);
  }
);

test(
  "aborting a parked pool stream releases its session to another caller",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);
    const controller = new AbortController();

    const rows = pool.streamValues("parked", undefined, {
      signal: controller.signal,
    });

    const reader = rows[Symbol.asyncIterator]();

    const first = await reader.next();
    assert.deepEqual(first.value, [1n]);
    const next = pool.queryValues("after abort");

    controller.abort(new Error("reader cancelled"));
    assert.deepEqual(await next, [[1n]]);
    await assert.rejects(reader.next(), /reader cancelled/u);
    await pool.close();
    assert.deepEqual(calls, [
      "login:1",
      "1:parked",
      "1:after abort",
      "logout:1",
    ]);
  }
);

test(
  "overlapping JavaScript transactions stay pinned to distinct pool sessions",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    const pool = await openPool(config, { maxConnections: 2 });
    context.after(pool.close);
    const entered = Promise.withResolvers<boolean>();
    const resume = Promise.withResolvers<boolean>();

    const work = pool.transaction(async (tx) => {
      assert.deepEqual(await tx.queryValues("first owned"), [[1n]]);
      entered.resolve(true);
      await resume.promise;
      const rows = [];

      for await (const row of tx.streamValues("second owned")) {
        rows.push(row);
      }

      assert.deepEqual(rows, [[1n]]);
    });

    await entered.promise;
    await pool.transaction(async (tx) => {
      const rows = await tx.queryValues("other transaction");
      assert.deepEqual(rows, [[2n]]);
    });
    assert.deepEqual(await pool.queryValues("ordinary"), [[2n]]);
    resume.resolve(true);
    await work;
    await pool.close();

    assert.deepEqual(calls.slice(0, 10), [
      "login:1",
      "1:BEGIN TRANSACTION",
      "1:first owned",
      "login:2",
      "2:BEGIN TRANSACTION",
      "2:other transaction",
      "2:COMMIT",
      "2:ordinary",
      "1:second owned",
      "1:COMMIT",
    ]);
    assert.deepEqual(calls.slice(10).toSorted(), ["logout:1", "logout:2"]);
  }
);

test(
  "withSession pins clean statements without opening a transaction",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);
    const entered = Promise.withResolvers<SessionConnection>();
    const resume = Promise.withResolvers<boolean>();

    const borrowed = pool.withSession(async (connection, signal) => {
      assert.deepEqual(await connection.queryValues("borrowed first"), [[1n]]);
      assert.equal(signal.aborted, false);
      entered.resolve(connection);
      await resume.promise;

      return await connection.queryValues("borrowed second");
    });

    const expired = await entered.promise;
    const outside = pool.queryValues("after release");
    resume.resolve(true);
    assert.deepEqual(await borrowed, [[1n]]);
    assert.deepEqual(await outside, [[1n]]);
    await assert.rejects(expired.query("escaped connection"), /closed/u);
    await pool.close();

    assert.deepEqual(calls, [
      "login:1",
      "1:borrowed first",
      "1:borrowed second",
      "1:after release",
      "logout:1",
    ]);
  }
);

test(
  "an interrupted pooled transaction retires its session and preserves the caller reason if abort fails",
  limit,
  async (context) => {
    const { calls, pending } = mockServer(context, 500);
    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);
    const controller = new AbortController();

    const work = pool.transaction(
      async (tx) => {
        await tx.query("INSERT INTO target VALUES (1)");
      },
      { signal: controller.signal }
    );

    const reason = new Error("caller cancelled");
    const rejected = assertRejectionIdentity(work, reason);

    await pending.promise;

    const queued = pool.queryValues("next logical query");

    controller.abort(reason);
    await rejected;
    const afterAbort = await pool.stats();
    assert.equal(afterAbort.retired, 1);
    assert.deepEqual(calls.slice(0, 5), [
      "login:1",
      "1:BEGIN TRANSACTION",
      "1:INSERT INTO target VALUES (1)",
      "abort:1",
      "logout:1",
    ]);
    assert.deepEqual(await queued, [[2n]]);
    await pool.close();
    assert.deepEqual(calls.slice(5), [
      "login:2",
      "2:next logical query",
      "logout:2",
    ]);
  }
);

test(
  "a parked pool stream holds its claim, and close releases it and rejects queued work",
  limit,
  async (context) => {
    const { calls } = mockServer(context);
    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);
    const reader = pool.streamValues("parked")[Symbol.asyncIterator]();
    const first = await reader.next();
    assert.deepEqual(first.value, [1n]);
    const active = await pool.stats();
    assert.equal(active.borrowed, 1);
    const controller = new AbortController();

    const queuedReason = new Error("queued claim cancelled");

    const aborted = assertRejectionIdentity(
      pool.transaction(
        () =>
          assert.fail("cancelled transaction must not acquire a connection"),
        { signal: controller.signal }
      ),
      queuedReason
    );

    controller.abort(queuedReason);
    await aborted;
    assert.deepEqual(calls, ["login:1", "1:parked"]);

    const closing = assert.rejects(
      pool.queryValues("pending when closed"),
      /closed/u
    );

    await pool.close();
    await closing;
    await assert.rejects(reader.next(), /closed/u);
    const final = await pool.stats();
    assert.equal(final.waiting, 0);
    assert.equal(final.borrowed, 0);
    assert.equal(final.open, 0);
    assert.deepEqual(calls, ["login:1", "1:parked", "logout:1"]);
  }
);

test("pool validates JavaScript inputs before login and redacts throwing accessors", async () => {
  const invalid = { kind: "configuration", operation: "configure" };

  await Promise.all(
    [null, 123, {}].map((token) =>
      // @ts-expect-error Exercise untyped callers at the public entry point.
      assert.rejects(openPool({ ...config, token }), invalid)
    )
  );

  // @ts-expect-error A per-client Fetch implementation must be callable.
  await assert.rejects(openSession({ ...config, fetch: "no" }), invalid);
  const secret = "secret-from-option-getter";

  const options = {
    ...config,
    get token(): string {
      throw new Error(secret);
    },
  };

  await assert.rejects(openPool(options), (error) => {
    assert.ok(error instanceof Error);
    assert.doesNotMatch(error.message, /secret-from-option-getter/u);

    return getSnowflakeDiagnostics(error)?.kind === "configuration";
  });
  await assert.rejects(
    openPool(config, {
      get maxConnections(): number {
        throw new Error(secret);
      },
    }),
    invalid
  );
});

test(
  "a lazy pool snapshots settings, rotates credentials and leaves no speculative login after retirement",
  limit,
  async () => {
    const logins: string[] = [];
    const parameters = { QUERY_TAG: "original" };
    let tokens = 0;
    let closed = 0;

    const pool = await openPool(
      {
        ...config,
        fetch: async (input, init) => {
          const url = new URL(String(input));

          if (url.pathname === "/session/v1/login-request") {
            const { data } = await new Request(url, init).json();
            logins.push(data.TOKEN);
            assert.equal(data.SESSION_PARAMETERS.QUERY_TAG, "original");

            return Response.json({
              data: { token: `physical-${data.TOKEN}` },
              success: true,
            });
          }

          if (url.pathname === "/session") {
            closed += 1;

            return Response.json({ success: true });
          }

          assert.equal(url.pathname, "/queries/v1/query-request");

          return Response.json({
            data: {
              queryId: "changed",
              queryResultFormat: "json",
              rowset: [["ok"]],
              rowtype: [{ name: "STATUS", type: "text" }],
              statementTypeId: 0x60_00,
              total: 1,
            },
            success: true,
          });
        },
        parameters,
        token: () => {
          tokens += 1;

          return Promise.resolve(String(tokens));
        },
      },
      { maxConnections: 1, minConnections: 0 }
    );

    try {
      parameters.QUERY_TAG = "changed";
      assert.equal(tokens, 0);
      await pool.query("USE ROLE OTHER");
      assert.deepEqual(logins, ["1"]);
      assert.equal(closed, 1);
      const stats = await pool.stats();
      assert.equal(stats.open, 0);
      assert.equal(stats.retired, 1);
      await pool.ready();
      assert.deepEqual(logins, ["1", "2"]);
    } finally {
      await pool.close();
    }

    assert.equal(closed, 2);
  }
);
