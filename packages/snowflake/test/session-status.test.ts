import assert from "node:assert/strict";
import { test } from "node:test";

import { Deferred, Effect, Fiber, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { openPool, openSession } from "../src/session-js.ts";
import {
  ConnectorSession,
  getQueryStatus,
  layer,
  SessionError,
  withSession,
} from "../src/session.ts";

const options = { account: "fixture", token: "fixture", username: "fixture" };
const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";
const deadline = { timeout: 5000 };

const login = (token: string) =>
  Response.json({ data: { token }, success: true });

const status = (state: string) =>
  Response.json({
    data: { queries: [{ id: queryId, status: state }] },
    success: true,
  });

const unavailable = Effect.die("unexpected SQL execution");

test("Effect reads one authenticated query status snapshot", async () => {
  const statuses: string[] = [];

  const fetch: typeof globalThis.fetch = (input, init) => {
    const request = new Request(input, init);
    const url = new URL(request.url);

    if (url.pathname === "/session/v1/login-request") {
      return Promise.resolve(login("physical"));
    }

    if (url.pathname === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(request.method, "GET");
    assert.equal(
      request.headers.get("authorization"),
      'Snowflake Token="physical"'
    );
    assert.equal(url.pathname, `/monitoring/queries/${queryId}`);
    statuses.push(url.pathname);

    return Promise.resolve(status("FUTURE_STATUS"));
  };

  const actual = await Effect.runPromise(
    getQueryStatus(queryId).pipe(
      Effect.provide(
        layer({ ...options, token: Redacted.make(options.token) })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.equal(actual, "FUTURE_STATUS");
  assert.equal(statuses.length, 1);
});

test("Effect custom service without status support fails explicitly", () => {
  const result = Effect.runSync(
    getQueryStatus(queryId).pipe(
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
  assert.equal(result.operation, "status");
});

test(
  "pooled Promise rejects malformed IDs before login and reuses the reserved session",
  deadline,
  async (context) => {
    let logins = 0;
    const tokens: (string | null)[] = [];
    context.mock.method(
      globalThis,
      "fetch",
      (input: URL, init: RequestInit) => {
        const url = new URL(input);

        if (url.pathname === "/session/v1/login-request") {
          logins += 1;

          return Promise.resolve(login(`physical-${logins}`));
        }

        if (url.pathname === "/session") {
          return Promise.resolve(Response.json({ success: true }));
        }

        assert.equal(url.pathname, `/monitoring/queries/${queryId}`);
        tokens.push(new Headers(init.headers).get("authorization"));

        return Promise.resolve(status("RUNNING"));
      }
    );
    const pool = await openPool(options, { maxConnections: 1 });
    context.after(pool.close);

    await assert.rejects(
      pool.getQueryStatus("invalid/id"),
      (error) =>
        error instanceof SessionError &&
        error.kind === "configuration" &&
        error.operation === "status"
    );
    assert.equal(logins, 0);
    await pool.withSession(async (reserved, signal) => {
      assert.equal(
        await reserved.getQueryStatus(queryId, { signal }),
        "RUNNING"
      );
      assert.equal(
        await reserved.getQueryStatus(queryId, { signal }),
        "RUNNING"
      );
    });
    assert.equal(await pool.getQueryStatus(queryId), "RUNNING");
    assert.equal(logins, 1);
    assert.deepEqual(
      tokens,
      Array.from({ length: 3 }, () => 'Snowflake Token="physical-1"')
    );
  }
);

test(
  "Promise status can monitor while its physical session is already executing SQL",
  deadline,
  async (context) => {
    const dispatched = Promise.withResolvers<true>();
    const release = Promise.withResolvers<Response>();
    let calls = 0;
    context.mock.method(
      globalThis,
      "fetch",
      (input: URL, init: RequestInit) => {
        const url = new URL(input);

        if (url.pathname === "/session/v1/login-request") {
          return Promise.resolve(login("physical"));
        }

        if (url.pathname === "/session") {
          return Promise.resolve(Response.json({ success: true }));
        }

        if (url.pathname === "/queries/v1/query-request") {
          dispatched.resolve(true);

          return release.promise;
        }

        assert.equal(url.pathname, `/monitoring/queries/${queryId}`);
        assert.equal(
          new Headers(init.headers).get("authorization"),
          'Snowflake Token="physical"'
        );
        calls += 1;

        return Promise.resolve(status("RUNNING"));
      }
    );
    const connection = await openSession(options);
    context.after(connection.close);
    const select = connection.query("SELECT 1");
    await dispatched.promise;

    try {
      assert.equal(
        await connection.getQueryStatus(queryId, {
          signal: AbortSignal.timeout(1000),
        }),
        "RUNNING"
      );
      assert.equal(calls, 1);
    } finally {
      release.resolve(
        Response.json({
          data: {
            queryId,
            queryResultFormat: "json",
            rowset: [["1"]],
            rowtype: [{ name: "VALUE", scale: 0, type: "fixed" }],
          },
          success: true,
        })
      );
      await select;
    }

    assert.deepEqual(await select, [{ VALUE: 1n }]);
  }
);

test(
  "Promise abort cancels only the snapshot GET and the session stays usable",
  deadline,
  async (context) => {
    const started = Promise.withResolvers<AbortSignal>();
    let requests = 0;
    context.mock.method(
      globalThis,
      "fetch",
      (input: URL, init: RequestInit) => {
        const url = new URL(input);

        if (url.pathname === "/session/v1/login-request") {
          return Promise.resolve(login("physical"));
        }

        if (url.pathname === "/session") {
          return Promise.resolve(Response.json({ success: true }));
        }

        assert.equal(url.pathname, `/monitoring/queries/${queryId}`);
        requests += 1;

        if (requests === 1) {
          const { signal } = new Request(input, init);
          const holding = Promise.withResolvers<Response>();
          signal.addEventListener(
            "abort",
            () => {
              holding.reject(signal.reason);
            },
            { once: true }
          );
          started.resolve(signal);

          return holding.promise;
        }

        return Promise.resolve(status("SUCCESS"));
      }
    );

    const session = await openSession(options);
    context.after(session.close);
    const controller = new AbortController();
    const reason = new Error("stop waiting for status");

    const pending = session.getQueryStatus(queryId, {
      signal: controller.signal,
    });

    const observed = await started.promise;
    controller.abort(reason);
    await assert.rejects(pending, (error) => error === reason);
    assert.equal(observed.aborted, true);
    assert.equal(await session.getQueryStatus(queryId), "SUCCESS");
    assert.equal(requests, 2);
  }
);

test(
  "Effect status bypass respects a released reservation inherited by a detached fiber",
  deadline,
  async () => {
    let requests = 0;

    const fetch: typeof globalThis.fetch = (input) => {
      const url = new URL(input instanceof Request ? input.url : input);

      if (url.pathname === "/session/v1/login-request") {
        return Promise.resolve(login("physical"));
      }

      if (url.pathname === "/session") {
        return Promise.resolve(Response.json({ success: true }));
      }

      requests += 1;

      return Promise.resolve(status("SUCCESS"));
    };

    const response = await Effect.runPromise(
      Effect.gen(function* checkLease() {
        const release = yield* Deferred.make<boolean>();

        const escaped = yield* withSession(
          Effect.forkDetach(
            Deferred.await(release).pipe(
              Effect.andThen(getQueryStatus(queryId)),
              Effect.flip
            )
          )
        );

        yield* Deferred.succeed(release, true);
        const denied = yield* Fiber.join(escaped);
        assert.equal(denied.operation, "status");
        assert.equal(requests, 0);

        return yield* getQueryStatus(queryId);
      }).pipe(
        Effect.provide(
          layer({ ...options, token: Redacted.make(options.token) })
        ),
        Effect.provideService(FetchHttpClient.Fetch, fetch)
      )
    );

    assert.equal(response, "SUCCESS");
    assert.equal(requests, 1);
  }
);
