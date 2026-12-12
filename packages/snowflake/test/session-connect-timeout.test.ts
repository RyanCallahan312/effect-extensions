import assert from "node:assert/strict";
import { test } from "node:test";

import { Clock, Deferred, Effect, Fiber, Redacted } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";
import { TestClock } from "effect/testing";

import { openSession } from "../src/session-js.ts";
import { make as makePool } from "../src/session-pool.ts";
import { layerWithHttpClient } from "../src/session-sql.ts";
import { make, SessionError } from "../src/session.ts";

const config = {
  account: "fixture",
  connectTimeout: "1 second",
  token: Redacted.make("local"),
  username: "fixture",
} as const;

const loginPath = "/session/v1/login-request";
const queryPath = "/queries/v1/query-request";

const defaultConfig = {
  account: config.account,
  token: config.token,
  username: config.username,
};

test("classifies the default 30-second headers and 5-second body deadlines as connection timeouts", async () => {
  await Effect.runPromise(
    Effect.forEach(
      [false, true],
      (headersArrive) =>
        Effect.gen(function* checkDefaultDeadline() {
          const started = yield* Deferred.make<AbortSignal>();
          const pendingBody = Promise.withResolvers<undefined>();

          const http = HttpClient.make((request, url, signal) =>
            Effect.gen(function* respond() {
              assert.equal(url.pathname, loginPath);
              yield* Deferred.succeed(started, signal);

              if (!headersArrive) {
                return yield* Effect.never;
              }

              const body = new ReadableStream({
                pull: () => pendingBody.promise,
              });

              return HttpClientResponse.fromWeb(request, new Response(body));
            })
          );

          const running = yield* Effect.forkChild(
            SqlClient.pipe(
              Effect.provide(layerWithHttpClient(defaultConfig)),
              Effect.provideService(HttpClient.HttpClient, http)
            )
          );

          const signal = yield* Deferred.await(started);
          yield* TestClock.adjust(
            headersArrive ? "4999 millis" : "29999 millis"
          );
          assert.equal(signal.aborted, false);
          yield* TestClock.adjust("1 millis");
          const failure = yield* Effect.flip(Fiber.join(running));
          assert.equal(failure.reason._tag, "ConnectionError");
          const { cause } = failure.reason;
          assert.ok(cause instanceof SessionError);
          assert.equal(cause.kind, "transport");
          assert.equal(cause.operation, "login");
          assert.equal(cause.timedOut, true);
          assert.equal(
            cause.message,
            headersArrive
              ? "Snowflake connector login body timed out"
              : "Snowflake connector login timed out"
          );
          assert.equal(signal.aborted, true);
        }),
      { discard: true }
    ).pipe(Effect.provide(TestClock.layer()))
  );
});

test("classifies a login HTTP 408 as a connection error and keeps malformed login distinct", async () => {
  await Effect.runPromise(
    Effect.forEach(
      [408, 200],
      (status) =>
        Effect.gen(function* classifyLoginFailure() {
          const http = HttpClient.make((request) =>
            Effect.succeed(
              HttpClientResponse.fromWeb(
                request,
                new Response("bad body", { status })
              )
            )
          );

          const failure = yield* SqlClient.pipe(
            Effect.provide(layerWithHttpClient(defaultConfig)),
            Effect.provideService(HttpClient.HttpClient, http),
            Effect.flip
          );

          assert.equal(
            failure.reason._tag,
            status === 408 ? "ConnectionError" : "UnknownError"
          );
          const { cause } = failure.reason;
          assert.ok(cause instanceof SessionError);
          assert.equal(cause.kind, status === 408 ? "http" : "protocol");
          assert.equal(cause.status, status === 408 ? 408 : undefined);
          assert.equal(cause.timedOut, undefined);
        }),
      { discard: true }
    )
  );
});

test("rejects invalid connect deadlines even for a lazy pool", async () => {
  const http = HttpClient.make(() => Effect.die("unexpected HTTP request"));

  await Effect.runPromise(
    Effect.forEach(
      [0, -1, Number.POSITIVE_INFINITY, Number.NaN],
      (connectTimeout) =>
        makePool({ ...config, connectTimeout }).pipe(
          Effect.scoped,
          Effect.provideService(HttpClient.HttpClient, http),
          Effect.flip,
          Effect.tap((error) =>
            Effect.sync(() => {
              assert.equal(error.kind, "configuration");
              assert.equal(error.operation, "configure");
              assert.match(error.message, /connect timeout/u);
            })
          )
        )
    )
  );
});

test("times out physical credential acquisition and classifies it as a SQL connection error", async () => {
  await Effect.runPromise(
    Effect.gen(function* checkCredentialDeadline() {
      const requested = yield* Deferred.make<boolean>();
      const stopped = yield* Deferred.make<boolean>();

      const token = Deferred.succeed(requested, true).pipe(
        Effect.andThen(Effect.never),
        Effect.onInterrupt(() => Deferred.succeed(stopped, true))
      );

      const http = HttpClient.make(() => Effect.die("unexpected HTTP request"));

      const acquire = SqlClient.pipe(
        Effect.provide(layerWithHttpClient({ ...config, token })),
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const running = yield* Effect.forkChild(acquire);
      yield* Deferred.await(requested);
      yield* TestClock.adjust("1 second");
      const failure = yield* Effect.flip(Fiber.join(running));
      assert.equal(failure.reason._tag, "ConnectionError");
      const { cause } = failure.reason;
      assert.ok(cause instanceof SessionError);
      assert.equal(cause.operation, "login");
      assert.equal(cause.timedOut, true);
      assert.equal(cause.requestId, undefined);
      assert.equal(cause.queryId, undefined);
      assert.equal(yield* Deferred.await(stopped), true);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("shares one monotonic connect deadline across credentials and the response body even with a frozen wall clock", async () => {
  await Effect.runPromise(
    Effect.gen(function* checkLoginBodyDeadline() {
      const bodyStarted = yield* Deferred.make<AbortSignal>();
      const tokenStarted = yield* Deferred.make<boolean>();
      const paths: string[] = [];
      const body = Promise.withResolvers<undefined>();

      const token = Deferred.succeed(tokenStarted, true).pipe(
        Effect.andThen(Effect.delay(Effect.succeed(config.token), "750 millis"))
      );

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* respond() {
          paths.push(url.pathname);

          const stalled = new ReadableStream<Uint8Array>({
            pull() {
              return body.promise;
            },
          });

          yield* Deferred.succeed(bodyStarted, signal);

          return HttpClientResponse.fromWeb(request, new Response(stalled));
        })
      );

      const clock = yield* Clock.Clock;

      const running = yield* Effect.forkChild(
        make({ ...config, token }).pipe(
          Effect.scoped,
          Effect.provideService(Clock.Clock, {
            ...clock,
            currentTimeNanos: Effect.succeed(0n),
            currentTimeNanosUnsafe: () => 0n,
          }),
          Effect.provideService(HttpClient.HttpClient, http)
        )
      );

      yield* Deferred.await(tokenStarted);
      yield* TestClock.adjust("750 millis");
      const signal = yield* Deferred.await(bodyStarted);
      yield* TestClock.adjust("250 millis");
      assert.equal(signal.aborted, true);
      const failure = yield* Effect.flip(Fiber.join(running));
      assert.equal(failure.operation, "login");
      assert.equal(failure.timedOut, true);
      assert.equal(failure.requestId, undefined);
      assert.deepEqual(paths, [loginPath]);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("a pool can reconnect after login times out and retains the independent query deadline", async () => {
  await Effect.runPromise(
    Effect.gen(function* checkPoolRecovery() {
      const firstLogin = yield* Deferred.make<AbortSignal>();
      const submit = yield* Deferred.make<AbortSignal>();
      const paths: string[] = [];
      let attempts = 0;

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* respond() {
          paths.push(url.pathname);

          if (url.pathname === loginPath) {
            attempts += 1;

            if (attempts === 1) {
              yield* Deferred.succeed(firstLogin, signal);

              return yield* Effect.never;
            }

            return HttpClientResponse.fromWeb(
              request,
              Response.json({ data: { token: "new-session" }, success: true })
            );
          }

          if (url.pathname === queryPath) {
            yield* Deferred.succeed(submit, signal);

            return yield* Effect.never;
          }

          return HttpClientResponse.fromWeb(
            request,
            Response.json({ success: true })
          );
        })
      );

      yield* Effect.gen(function* runPool() {
        const pool = yield* makePool(
          { ...config, queryTimeout: "2 seconds" },
          { maxConnections: 1 }
        );

        const failed = yield* Effect.forkChild(pool.query("select 1"));
        const loginSignal = yield* Deferred.await(firstLogin);
        yield* TestClock.adjust("1 second");
        const loginError = yield* Effect.flip(Fiber.join(failed));
        assert.equal(loginError.operation, "login");
        assert.equal(loginError.timedOut, true);
        assert.equal(loginSignal.aborted, true);

        const running = yield* Effect.forkChild(pool.query("select 2"));
        const querySignal = yield* Deferred.await(submit);
        yield* TestClock.adjust("1 second");
        assert.equal(querySignal.aborted, false);
        yield* TestClock.adjust("1 second");
        const queryError = yield* Effect.flip(Fiber.join(running));
        assert.equal(queryError.operation, "query");
        assert.equal(queryError.timedOut, true);
        assert.match(queryError.requestId ?? "", /^[a-f0-9-]{36}$/u);
        assert.equal(querySignal.aborted, true);
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );
      assert.deepEqual(paths.slice(0, 4), [
        loginPath,
        loginPath,
        queryPath,
        "/queries/v1/abort-request",
      ]);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("aborts JS openSession while its credential callback is pending with no deadline", async () => {
  const controller = new AbortController();
  const requested = Promise.withResolvers<boolean>();
  const parked = Promise.withResolvers<string>();
  const reason = new Error("local caller abort");

  const opening = openSession(
    {
      account: config.account,
      token: () => {
        requested.resolve(true);

        return parked.promise;
      },
      username: config.username,
    },
    { signal: controller.signal }
  );

  await requested.promise;
  controller.abort(reason);
  await assert.rejects(opening, (error) => error === reason);
});
