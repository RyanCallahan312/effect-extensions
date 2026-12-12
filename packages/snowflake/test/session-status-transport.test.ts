import assert from "node:assert/strict";
import { test } from "node:test";

import { Deferred, Effect, Fiber, Redacted } from "effect";
import type { Schema } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import type { HttpClientRequest } from "effect/http";
import { TestClock } from "effect/testing";

import { makeSessionTransport } from "../src/internal/session-transport.ts";

const options = {
  account: "fixture",
  auth: { token: Redacted.make("oauth"), type: "OAUTH" },
  username: "fixture",
} as const;

const queryId = "ABCDabcd-2222-ffff-0000-abcd01234567";
const statusPath = `/monitoring/queries/${queryId}`;
const queryPath = "/queries/v1/query-request";

const json = (
  request: HttpClientRequest.HttpClientRequest,
  data: Schema.Json
) => HttpClientResponse.fromWeb(request, Response.json(data));

const ok = (request: HttpClientRequest.HttpClientRequest, data: Schema.Json) =>
  json(request, { data, success: true });

const expired = (request: HttpClientRequest.HttpClientRequest) =>
  json(request, { code: "390112", success: false });

const basic = (request: HttpClientRequest.HttpClientRequest, url: URL) => {
  if (url.pathname === "/session/v1/login-request") {
    return ok(request, { masterToken: "master-old", token: "session-old" });
  }

  if (url.pathname === "/session") {
    return ok(request, {});
  }
};

test("monitoring respects HTTP-date pacing and never shortens a delay beyond its retry budget", async () => {
  const reads: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const initial = basic(request, url);

      if (initial !== undefined) {
        return initial;
      }

      assert.equal(url.pathname, statusPath);
      assert.equal(request.method, "GET");
      reads.push(url.href);

      if (reads.length === 2) {
        return ok(request, { queries: [{ id: queryId, status: "RUNNING" }] });
      }

      return HttpClientResponse.fromWeb(
        request,
        new Response(null, {
          headers: {
            "retry-after":
              reads.length === 1 ? new Date(2000).toUTCString() : "2592000",
          },
          status: reads.length === 1 ? 408 : 503,
        })
      );
    })
  );

  await Effect.runPromise(
    Effect.gen(function* monitoring() {
      const transport = yield* makeSessionTransport(options);
      const status = yield* Effect.forkChild(transport.getQueryStatus(queryId));
      yield* TestClock.adjust("1999 millis");
      assert.equal(reads.length, 1);
      yield* TestClock.adjust("1 millis");
      assert.equal(yield* Fiber.join(status), "RUNNING");
      assert.equal(reads[0], reads[1]);
      const unavailable = yield* Effect.flip(transport.getQueryStatus(queryId));
      assert.equal(unavailable.operation, "status");
      assert.equal(unavailable.queryId, queryId);
      assert.equal(unavailable.status, 503);
      assert.equal(reads.length, 3);
      assert.ok(yield* transport.reusable);
    }).pipe(
      Effect.scoped,
      Effect.provide(TestClock.layer()),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
});

test("interrupting a throttled status read or exhausting queryTimeout cancels the retry without a query abort", async () => {
  let reads = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const initial = basic(request, url);

      if (initial !== undefined) {
        return initial;
      }

      assert.equal(url.pathname, statusPath);
      assert.equal(request.method, "GET");
      reads += 1;

      return HttpClientResponse.fromWeb(
        request,
        new Response(null, {
          headers: { "retry-after": "2" },
          status: 500,
        })
      );
    })
  );

  await Effect.runPromise(
    Effect.gen(function* stopRetry() {
      const transport = yield* makeSessionTransport({
        ...options,
        queryTimeout: "1 second",
      });

      const interrupted = yield* Effect.forkChild(
        transport.getQueryStatus(queryId)
      );

      yield* TestClock.adjust("10 millis");
      yield* Fiber.interrupt(interrupted);

      const timed = yield* Effect.forkChild(
        Effect.flip(transport.getQueryStatus(queryId))
      );

      yield* TestClock.adjust("3 seconds");
      const error = yield* Fiber.join(timed);
      assert.equal(error.timedOut, true);
      assert.equal(error.queryId, queryId);
      assert.equal(reads, 2);
      assert.ok(yield* transport.reusable);
    }).pipe(
      Effect.scoped,
      Effect.provide(TestClock.layer()),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
});

for (const kind of ["malformed", "unreadable", "codeless rejection"] as const) {
  test(`a ${kind} cancellation response preserves acknowledgement uncertainty`, async () => {
    const http = HttpClient.make((request, url) =>
      Effect.sync(() => {
        const initial = basic(request, url);

        if (initial !== undefined) {
          return initial;
        }

        assert.equal(url.pathname, `/queries/${queryId}/abort-request`);

        if (kind === "codeless rejection") {
          return json(request, { success: false });
        }

        return HttpClientResponse.fromWeb(
          request,
          kind === "malformed"
            ? Response.json({})
            : new Response(
                new ReadableStream({
                  start(controller) {
                    controller.error(new Error("private failure"));
                  },
                })
              )
        );
      })
    );

    const error = await Effect.runPromise(
      Effect.gen(function* cancel() {
        const transport = yield* makeSessionTransport(options);

        return yield* Effect.flip(transport.cancelQuery(queryId));
      }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
    );

    assert.equal(error.operation, "cancel");
    assert.equal(error.queryId, queryId);
    assert.equal(error.acknowledgementUnknown, true);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  });
}

test("validates the monitoring UUID, result identity and snapshot shape", async () => {
  const fixtures: Schema.Json[] = [
    {},
    { queries: [] },
    { queries: [{ id: queryId.toLowerCase(), status: "ABORTING_NEW" }] },
    { queries: [{ id: "wrong", status: "SUCCESS" }] },
    { queries: [{ status: "" }] },
    { queries: [{ status: "FAILED_WITH_ERROR" }, { status: "SUCCESS" }] },
  ];

  const guids: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const response = basic(request, url);

      if (response !== undefined) {
        return response;
      }

      assert.equal(url.pathname, statusPath);
      assert.equal(request.method, "GET");
      assert.equal(request.body._tag, "Empty");
      assert.equal(
        request.headers.authorization,
        'Snowflake Token="session-old"'
      );
      assert.deepEqual([...url.searchParams.keys()], ["request_guid"]);
      const guid = url.searchParams.get("request_guid");
      assert.match(guid ?? "", /^[a-f\d-]{36}$/u);
      guids.push(guid ?? "");
      const data = fixtures.shift();
      assert.ok(data);

      return ok(request, data);
    })
  );

  await Effect.runPromise(
    Effect.gen(function* snapshots() {
      const transport = yield* makeSessionTransport(options);

      for (const invalid of ["query/secret", `${queryId}\n`]) {
        const error = yield* Effect.flip(transport.getQueryStatus(invalid));
        assert.equal(error.kind, "configuration");
        assert.equal(error.operation, "status");
        assert.equal(error.queryId, undefined);
        assert.ok(!error.message.includes(invalid));
      }

      assert.equal(yield* transport.getQueryStatus(queryId), "NO_QUERY_DATA");
      assert.equal(yield* transport.getQueryStatus(queryId), "NO_QUERY_DATA");
      assert.equal(yield* transport.getQueryStatus(queryId), "ABORTING_NEW");

      for (let index = 0; index < 2; index += 1) {
        const error = yield* Effect.flip(transport.getQueryStatus(queryId));
        assert.equal(error.kind, "protocol");
        assert.equal(error.operation, "status");
        assert.equal(error.queryId, queryId);
      }

      assert.equal(
        yield* transport.getQueryStatus(queryId),
        "FAILED_WITH_ERROR"
      );
      assert.ok(yield* transport.reusable);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(new Set(guids).size, 6);
});

test(
  "concurrent SQL and monitoring renew one expired token and retry only their own request",
  { timeout: 3000 },
  async () => {
    const trace: { auth: string | undefined; url: string }[] = [];
    await Effect.runPromise(
      Effect.gen(function* concurrency() {
        const submitted = yield* Deferred.make<boolean>();
        const observed = yield* Deferred.make<boolean>();

        const http = HttpClient.make((request, url) =>
          Effect.gen(function* response() {
            const initial = basic(request, url);

            if (initial !== undefined) {
              return initial;
            }

            const auth = request.headers.authorization;
            trace.push({ auth, url: url.href });

            if (url.pathname === "/session/token-request") {
              assert.equal(auth, 'Snowflake Token="master-old"');

              return ok(request, { sessionToken: "session-new" });
            }

            if (url.pathname === queryPath) {
              if (auth === 'Snowflake Token="session-old"') {
                yield* Deferred.succeed(submitted, true);
                yield* Deferred.await(observed);

                return expired(request);
              }

              assert.equal(auth, 'Snowflake Token="session-new"');

              return ok(request, {
                queryId,
                queryResultFormat: "json",
                rowset: [],
                rowtype: [],
                statementTypeId: 4096,
              });
            }

            assert.equal(url.pathname, statusPath);

            if (auth === 'Snowflake Token="session-old"') {
              yield* Deferred.succeed(observed, true);

              return expired(request);
            }

            assert.equal(auth, 'Snowflake Token="session-new"');

            return ok(request, {
              queries: [{ id: queryId, status: "RUNNING" }],
            });
          })
        );

        yield* Effect.gen(function* run() {
          const transport = yield* makeSessionTransport(options);
          const query = yield* Effect.forkChild(transport.query("SELECT 1"));
          yield* Deferred.await(submitted);
          assert.equal(yield* transport.getQueryStatus(queryId), "RUNNING");
          assert.equal((yield* Fiber.join(query)).queryId, queryId);
          assert.ok(yield* transport.reusable);
        }).pipe(
          Effect.scoped,
          Effect.provideService(HttpClient.HttpClient, http)
        );
      })
    );

    const requests = (path: string) =>
      trace.filter(({ url }) => new URL(url).pathname === path);

    assert.equal(requests("/session/token-request").length, 1);

    for (const path of [queryPath, statusPath]) {
      const [old, fresh, ...extra] = requests(path);
      assert.equal(old?.url, fresh?.url);
      assert.equal(old?.auth, 'Snowflake Token="session-old"');
      assert.equal(fresh?.auth, 'Snowflake Token="session-new"');
      assert.equal(extra.length, 0);
    }
  }
);

test("a timed-out status aborts only its HTTP request and leaves the physical session usable", async () => {
  await Effect.runPromise(
    Effect.gen(function* deadline() {
      const dispatched = yield* Deferred.make<boolean>();
      let signal: AbortSignal | undefined;

      const http = HttpClient.make((request, url, abortSignal) => {
        const response = basic(request, url);

        if (response !== undefined) {
          return Effect.succeed(response);
        }

        assert.equal(url.pathname, statusPath);
        signal = abortSignal;

        return Deferred.succeed(dispatched, true).pipe(
          Effect.andThen(Effect.never)
        );
      });

      yield* Effect.gen(function* observe() {
        const transport = yield* makeSessionTransport({
          ...options,
          queryTimeout: "1 second",
        });

        const status = yield* Effect.forkChild(
          Effect.flip(transport.getQueryStatus(queryId))
        );

        yield* Deferred.await(dispatched);
        yield* TestClock.adjust("1 second");
        const error = yield* Fiber.join(status);
        assert.equal(error.operation, "status");
        assert.equal(error.kind, "transport");
        assert.equal(error.queryId, queryId);
        assert.equal(error.timedOut, true);
        assert.equal(signal?.aborted, true);
        assert.ok(yield* transport.reusable);
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("only an explicit token expiry renews and once even when the replay is rejected", async () => {
  let snapshots = 0;
  let renewals = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const initial = basic(request, url);

      if (initial !== undefined) {
        return initial;
      }

      if (url.pathname === "/session/token-request") {
        renewals += 1;

        return ok(request, {
          masterToken: "master-new",
          sessionToken: "session-new",
        });
      }

      assert.equal(url.pathname, statusPath);
      snapshots += 1;

      if (snapshots === 1) {
        return HttpClientResponse.fromWeb(
          request,
          new Response("private server text", { status: 403 })
        );
      }

      return expired(request);
    })
  );

  await Effect.runPromise(
    Effect.gen(function* noRetries() {
      const transport = yield* makeSessionTransport(options);
      const denied = yield* Effect.flip(transport.getQueryStatus(queryId));
      assert.equal(denied.kind, "http");
      assert.equal(denied.status, 403);
      assert.equal(denied.operation, "status");
      assert.equal(denied.queryId, queryId);
      assert.ok(!JSON.stringify(denied).includes("private server text"));
      assert.equal(renewals, 0);

      const expiredAgain = yield* Effect.flip(
        transport.getQueryStatus(queryId)
      );

      assert.equal(expiredAgain.kind, "statement");
      assert.equal(expiredAgain.code, "390112");
      assert.equal(expiredAgain.operation, "status");
      assert.equal(yield* transport.reusable, false);
    }).pipe(
      Effect.scoped,
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.filterStatusOk(http)
      )
    )
  );
  assert.equal(snapshots, 3);
  assert.equal(renewals, 1);
});
