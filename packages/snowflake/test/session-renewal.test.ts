import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { openPool, openSession } from "../src/session-js.ts";

const config = {
  account: "fixture",
  token: "login-only-oauth",
  username: "fixture",
};

const loginPath = "/session/v1/login-request";
const renewPath = "/session/token-request";
const submitPath = "/queries/v1/query-request";
const resultPath = "/queries/verified-query/result";
const expired = { code: "390112", success: false };

const login = {
  data: { masterToken: "master-1", token: "session-1" },
  success: true,
};

const completed = {
  data: {
    queryId: "verified-query",
    queryResultFormat: "arrow",
    rowsetBase64: "",
    rowtype: [{ name: "A", type: "text" }],
    total: 0,
  },
  success: true,
};

const pending = {
  code: "333333",
  data: { getResultUrl: resultPath, queryId: "verified-query" },
  success: true,
};

const expectToken = (request: Request, token: string) =>
  assert.equal(
    request.headers.get("authorization"),
    `Snowflake Token="${token}"`
  );

const mockServer = (
  context: TestContext,
  handle: (request: Request, url: URL) => Response | Promise<Response>
) => {
  const calls: string[] = [];
  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    const url = new URL(input);
    assert.equal(url.origin, "https://fixture.snowflakecomputing.com");
    calls.push(url.pathname);

    return Promise.resolve(handle(new Request(input, init), url));
  });

  return calls;
};

for (const operation of [
  "getQueryStatus",
  "getResultsFromQueryId",
  "cancelQuery",
] as const) {
  test(`${operation} cannot return an expired session to the next borrower after rejected renewal`, async (context) => {
    let logins = 0;
    let renewals = 0;

    const fetch: typeof globalThis.fetch = (input, init) => {
      const request = new Request(input, init);
      const { pathname } = new URL(request.url);

      if (pathname === loginPath) {
        logins += 1;

        return Promise.resolve(
          Response.json({
            data: { masterToken: "master", token: `physical-${logins}` },
            success: true,
          })
        );
      }

      if (pathname === renewPath) {
        renewals += 1;

        return Promise.resolve(
          Response.json({ code: "390114", success: false })
        );
      }

      if (pathname === "/session") {
        return Promise.resolve(Response.json({ success: true }));
      }

      if (pathname === submitPath) {
        expectToken(request, "physical-2");

        return Promise.resolve(Response.json(completed));
      }

      expectToken(request, "physical-1");

      return Promise.resolve(Response.json(expired));
    };

    const pool = await openPool({ ...config, fetch }, { maxConnections: 1 });
    context.after(pool.close);
    await assert.rejects(
      pool[operation]("00000000-0000-0000-0000-000000000001"),
      { code: "390114" }
    );
    assert.equal(renewals, 1);
    const stats = await pool.stats();
    assert.equal(stats.retired, 1);
    assert.deepEqual(await pool.query("SELECT 1"), []);
  });
}

test("pool diagnostics count successful and failed renewals once each", async (context) => {
  let renewals = 0;

  const calls = mockServer(context, (_request, url) => {
    if (url.pathname === loginPath) {
      return Response.json(login);
    }

    if (url.pathname === renewPath) {
      renewals += 1;

      return Response.json(
        renewals === 1
          ? {
              data: { masterToken: "master-2", sessionToken: "session-2" },
              success: true,
            }
          : { code: "390114", success: false }
      );
    }

    if (url.pathname === "/session") {
      return Response.json({ success: true });
    }

    assert.equal(url.pathname, submitPath);
    const submissions = calls.filter((path) => path === submitPath).length;

    return Response.json(
      submissions === 2
        ? { ...completed, data: { ...completed.data, statementTypeId: 4096 } }
        : expired
    );
  });

  const pool = await openPool(config, { maxConnections: 1 });
  context.after(pool.close);
  assert.deepEqual(await pool.query("SELECT 1"), []);
  const renewed = await pool.stats();
  assert.equal(renewed.renewals, 1);
  assert.equal(renewed.renewalFailures, 0);
  assert.equal(renewed.idle, 1);
  await assert.rejects(pool.query("SELECT 2"), { operation: "renew" });
  const rejected = await pool.stats();
  assert.equal(rejected.renewals, 1);
  assert.equal(rejected.renewalFailures, 1);
  assert.equal(rejected.retired, 1);
  assert.equal(rejected.borrowed, 0);
  await pool.close();
  const closed = await pool.stats();
  assert.equal(closed.open, 0);
  assert.deepEqual(
    calls.filter((path) => path === submitPath || path === renewPath),
    [submitPath, renewPath, submitPath, submitPath, renewPath]
  );
});

test("rotates both tokens, retries the rejected request verbatim and serializes queued submissions", async (context) => {
  let generation = 1;
  const requests = new Map<number, { body: string; url: string }>();
  const accepted: number[] = [];
  const renewalIds = new Set<string>();

  const calls = mockServer(context, async (request, url) => {
    if (url.pathname === loginPath) {
      assert.equal(request.headers.get("authorization"), null);

      return Response.json(login);
    }

    if (url.pathname === renewPath) {
      expectToken(request, `master-${generation}`);
      const requestId = url.searchParams.get("requestId");
      assert.ok(requestId);
      assert.equal(renewalIds.has(requestId), false);
      renewalIds.add(requestId);
      assert.deepEqual(await request.json(), {
        oldSessionToken: `session-${generation}`,
        requestType: "RENEW",
      });
      generation += 1;

      return Response.json({
        data: {
          masterToken: `master-${generation}`,
          sessionToken: `session-${generation}`,
        },
        success: true,
      });
    }

    expectToken(request, `session-${generation}`);

    if (url.pathname === "/session") {
      return Response.json({ success: true });
    }

    assert.equal(url.pathname, submitPath);
    const body = await request.text();
    const { sequenceId } = JSON.parse(body);
    const submitted = { body, url: url.href };

    if (!requests.has(sequenceId)) {
      requests.set(sequenceId, submitted);

      return Response.json(expired);
    }

    assert.deepEqual(submitted, requests.get(sequenceId));
    accepted.push(sequenceId);

    return Response.json(completed);
  });

  const session = await openSession(config);
  context.after(session.close);

  const rows = await Promise.all([
    session.query("SELECT ?", [1n]),
    session.query("SELECT ?", [2n]),
  ]);

  assert.deepEqual(rows, [[], []]);
  await session.close();
  assert.deepEqual(accepted, [1, 2]);
  assert.deepEqual(calls, [
    loginPath,
    submitPath,
    renewPath,
    submitPath,
    submitPath,
    renewPath,
    submitPath,
    "/session",
  ]);
});

test("expiry while polling renews and repeats the GET for the accepted statement", async (context) => {
  let renewed = false;

  const calls = mockServer(context, (request, url) => {
    if (url.pathname === loginPath) {
      return Response.json(login);
    }

    if (url.pathname === renewPath) {
      expectToken(request, "master-1");
      renewed = true;

      return Response.json({
        data: { sessionToken: "session-2" },
        success: true,
      });
    }

    expectToken(request, renewed ? "session-2" : "session-1");

    if (url.pathname === submitPath) {
      return Response.json(pending);
    }

    if (url.pathname === resultPath) {
      assert.equal(request.method, "GET");

      return Response.json(renewed ? completed : expired);
    }

    assert.equal(url.pathname, "/session");

    return Response.json({ success: true });
  });

  const session = await openSession(config);
  context.after(session.close);
  assert.deepEqual(await session.query("SELECT 1"), []);
  await session.close();
  assert.deepEqual(calls, [
    loginPath,
    submitPath,
    resultPath,
    renewPath,
    resultPath,
    "/session",
  ]);
});

test("a rejected renewal or invalid rotated token fails the session without replay", async (context) => {
  let invalid = false;

  const calls = mockServer(context, (request, url) => {
    if (url.pathname === loginPath) {
      return Response.json(login);
    }

    if (url.pathname === renewPath) {
      expectToken(request, "master-1");

      return invalid
        ? Response.json({
            data: { sessionToken: 'unsafe"token' },
            success: true,
          })
        : Response.json({
            code: "390114",
            message: "sensitive renewal details",
            success: false,
          });
    }

    expectToken(request, "session-1");

    if (url.pathname === submitPath) {
      return Response.json(expired);
    }

    assert.equal(url.pathname, "/session");

    return Response.json({ success: true });
  });

  const exercise = async () => {
    const session = await openSession(config);

    try {
      await assert.rejects(session.execute("SELECT 1"), {
        kind: invalid ? "protocol" : "statement",
        name: "SessionError",
        operation: "renew",
      });
      await assert.rejects(session.execute("SELECT 2"), /closed/u);
    } finally {
      await session.close();
    }
  };

  await exercise();
  invalid = true;
  await exercise();
  assert.deepEqual(calls, [
    loginPath,
    submitPath,
    renewPath,
    "/session",
    loginPath,
    submitPath,
    renewPath,
    "/session",
  ]);
});

test("a second expiry on the replay ends the session after one renewal", async (context) => {
  const calls = mockServer(context, (_request, url) => {
    if (url.pathname === loginPath) {
      return Response.json(login);
    }

    if (url.pathname === renewPath) {
      return Response.json({
        data: { masterToken: "master-2", sessionToken: "session-2" },
        success: true,
      });
    }

    if (url.pathname === submitPath) {
      return Response.json(expired);
    }

    assert.equal(url.pathname, "/session");

    return Response.json({ success: true });
  });

  const session = await openSession(config);
  context.after(session.close);
  await assert.rejects(session.execute("SELECT 1"), {
    code: "390112",
    name: "SessionError",
  });
  await assert.rejects(session.execute("SELECT 2"), /closed/u);
  await session.close();
  assert.deepEqual(calls, [
    loginPath,
    submitPath,
    renewPath,
    submitPath,
    "/session",
  ]);
});

test("a handle or an ambiguous network failure prevents replay even with a master token", async (context) => {
  let loseResponse = false;

  const calls = mockServer(context, (_request, url) => {
    if (url.pathname === loginPath) {
      return Response.json(login);
    }

    if (url.pathname === submitPath) {
      if (loseResponse) {
        throw new TypeError("connection reset");
      }

      return Response.json({
        ...expired,
        data: { queryId: "possibly-executed" },
      });
    }

    assert.equal(url.pathname, "/session");

    return Response.json({ success: true });
  });

  const exercise = async (transportFailure: boolean) => {
    loseResponse = transportFailure;
    const session = await openSession(config);

    try {
      await assert.rejects(session.execute("SELECT 1"), {
        kind: transportFailure ? "transport" : "statement",
        name: "SessionError",
      });
      await assert.rejects(session.execute("SELECT 2"), /closed/u);
    } finally {
      await session.close();
    }
  };

  await exercise(false);
  await exercise(true);
  assert.deepEqual(calls, [
    loginPath,
    submitPath,
    "/session",
    loginPath,
    submitPath,
    "/session",
  ]);
});
