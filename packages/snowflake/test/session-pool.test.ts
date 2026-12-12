import assert from "node:assert/strict";
import { test } from "node:test";

import {
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Queue,
  Redacted,
  Schema,
  Scope,
  Stream,
} from "effect";
import { FetchHttpClient, HttpClient, HttpClientResponse } from "effect/http";
import type { HttpClientRequest } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";
import { TestClock } from "effect/testing";

import {
  ChunkBudget,
  chunkBudgetState,
} from "../src/internal/session-chunks.ts";
import { ReserveSession } from "../src/internal/session-reservation.ts";
import { make, ready, stats } from "../src/session-pool.ts";
import {
  layerWithHttpClient,
  poolLayerWithHttpClient,
} from "../src/session-sql.ts";
import {
  ConnectorSession,
  withSession,
  withTransaction,
} from "../src/session.ts";

const config = {
  account: "fixture",
  token: Redacted.make("local-token"),
  username: "fixture",
};

const Statement = Schema.Struct({ sqlText: Schema.String });
const decodeStatement = Schema.decodeUnknownSync(Statement);

const response = (
  request: HttpClientRequest.HttpClientRequest,
  data: Schema.Json,
  status = 200
) => HttpClientResponse.fromWeb(request, Response.json(data, { status }));

const result = (
  request: HttpClientRequest.HttpClientRequest,
  id: number,
  sql?: string,
  metadata?: Readonly<Record<string, Schema.Json>>
) =>
  response(request, {
    data: {
      queryId: `query-${id}`,
      queryResultFormat: "json",
      rowset: [[String(id)]],
      rowtype: [{ name: "CONNECTION", scale: 0, type: "fixed" }],
      statementTypeId:
        sql === "BEGIN TRANSACTION" || sql === "COMMIT" ? 20_480 : 4096,
      ...metadata,
    },
    success: true,
  });

const fixture = (
  onQuery?: (
    sql: string,
    request: HttpClientRequest.HttpClientRequest,
    id: number,
    signal: AbortSignal
  ) => Effect.Effect<HttpClientResponse.HttpClientResponse>,
  onAbort?: (
    request: HttpClientRequest.HttpClientRequest
  ) => Effect.Effect<HttpClientResponse.HttpClientResponse>,
  onLogin?: (
    request: HttpClientRequest.HttpClientRequest,
    id: number,
    signal: AbortSignal
  ) => Effect.Effect<HttpClientResponse.HttpClientResponse>,
  onLogout?: (
    request: HttpClientRequest.HttpClientRequest,
    id: number,
    signal: AbortSignal
  ) => Effect.Effect<HttpClientResponse.HttpClientResponse>
) => {
  let logins = 0;
  const traces: string[] = [];

  const http = HttpClient.make((request, url, signal) =>
    Effect.suspend(() => {
      if (url.pathname === "/session/v1/login-request") {
        logins += 1;
        traces.push(`login:${logins}`);

        return (
          onLogin?.(request, logins, signal) ??
          Effect.succeed(
            response(request, {
              data: { token: `session-${logins}` },
              success: true,
            })
          )
        );
      }

      const auth = request.headers.authorization;

      const id = Number(
        /"session-(?<id>\d+)"/u.exec(auth ?? "")?.groups?.["id"]
      );

      assert.ok(Number.isSafeInteger(id));

      if (url.pathname === "/session") {
        traces.push(`logout:${id}`);

        return (
          onLogout?.(request, id, signal) ??
          Effect.succeed(response(request, { success: true }))
        );
      }

      if (url.pathname === "/queries/v1/abort-request") {
        traces.push(`abort:${id}`);

        return (
          onAbort?.(request) ??
          Effect.succeed(response(request, { success: true }))
        );
      }

      assert.equal(url.pathname, "/queries/v1/query-request");
      assert.ok(
        "body" in request.body && request.body.body instanceof Uint8Array
      );

      const { sqlText } = decodeStatement(
        JSON.parse(new TextDecoder().decode(request.body.body))
      );

      traces.push(`${id}:${sqlText}`);

      return (
        onQuery?.(sqlText, request, id, signal) ??
        Effect.succeed(result(request, id))
      );
    })
  );

  return { http, traces };
};

test(
  "pooled streams share one byte limit and interruption returns partial body bytes",
  { timeout: 5000 },
  async () => {
    const reading = Promise.withResolvers<true>();
    const cancelled = Promise.withResolvers<true>();
    const budget = chunkBudgetState(8);

    const { http } = fixture((sql, request, id) =>
      Effect.succeed(
        result(request, id, sql, {
          chunks: [{ rowCount: 1, url: `https://storage.example.test/${sql}` }],
          total: 2,
        })
      )
    );

    const fetch: typeof globalThis.fetch = (input) => {
      const { pathname } = new URL(
        input instanceof Request ? input.url : input
      );

      if (pathname !== "/park") {
        return Promise.resolve(new Response('["123"]'));
      }

      const body = new ReadableStream(
        {
          cancel: () => cancelled.resolve(true),
          pull: () => reading.resolve(true),
          start: (controller) =>
            controller.enqueue(new TextEncoder().encode('["12')),
        },
        { highWaterMark: 0 }
      );

      return Promise.resolve(new Response(body));
    };

    await Effect.runPromise(
      Effect.gen(function* checkSharedBudget() {
        const pool = yield* make(config, { maxConnections: 2 }).pipe(
          Effect.provideService(ChunkBudget, budget)
        );

        const first = yield* Effect.forkChild(
          Stream.runDrain(pool.streamValues("park"))
        );

        yield* Effect.promise(() => reading.promise);
        assert.equal(budget.decoded, 4);

        const error = yield* Effect.flip(
          Stream.runDrain(pool.streamValues("concurrent"))
        );

        assert.equal(error.queryId, "query-2");
        assert.equal(error.chunkIndex, 1);
        assert.match(error.message, /prefetched chunks/u);
        assert.equal(budget.decoded, 4);

        const independent = yield* make(config, { maxConnections: 1 });
        assert.deepEqual(yield* independent.queryValues("separate"), [
          [3n],
          [123n],
        ]);
        assert.equal(budget.decoded, 4);

        yield* Fiber.interrupt(first);
        yield* Effect.promise(() => cancelled.promise);
        assert.equal(budget.decoded, 0);
        const rows = yield* pool.queryValues("again");
        assert.deepEqual(rows[1], [123n]);
        assert.equal(budget.decoded, 0);
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http),
        Effect.provideService(FetchHttpClient.Fetch, fetch)
      )
    );
  }
);

test("Effect readiness logs in lazily, returns the lease, and never submits SQL", async () => {
  const { http, traces } = fixture();

  await Effect.runPromise(
    Effect.gen(function* confirmReadiness() {
      const pool = yield* make(config, { maxConnections: 1 });
      assert.deepEqual(traces, []);

      const invalid = yield* Effect.flip(ready(pool, { timeout: 0 }));
      assert.equal(invalid.operation, "configure");
      assert.deepEqual(traces, []);

      yield* ready(pool);
      assert.deepEqual(traces, ["login:1"]);
      assert.equal((yield* stats(pool)).idle, 1);
      yield* ready(pool);
      assert.deepEqual(traces, ["login:1"]);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(traces, ["login:1", "logout:1"]);
});

const readinessDeadlines = [
  { expected: 5000, label: "default readiness timeout" },
  {
    budget: 25,
    expected: 25,
    label: "caller readiness timeout",
    poolBudget: 30,
  },
  { expected: 30, label: "pool acquisition timeout", poolBudget: 30 },
  { expected: 15, label: "physical login timeout", loginBudget: 15 },
] as const;

for (const scenario of readinessDeadlines) {
  test(`Effect readiness honors the ${scenario.label}`, async () => {
    await Effect.runPromise(
      Effect.gen(function* boundReadiness() {
        const started = yield* Deferred.make<AbortSignal>();
        const finish = yield* Deferred.make<boolean>();

        const { http, traces } = fixture(
          undefined,
          undefined,
          (request, id, signal) =>
            Deferred.succeed(started, signal).pipe(
              Effect.andThen(Deferred.await(finish)),
              Effect.as(
                response(request, {
                  data: { token: `session-${id}` },
                  success: true,
                })
              )
            )
        );

        const connectTimeout =
          "loginBudget" in scenario ? scenario.loginBudget : undefined;

        const acquireTimeout =
          "poolBudget" in scenario ? scenario.poolBudget : undefined;

        const budget =
          "budget" in scenario ? { timeout: scenario.budget } : undefined;

        const pool = yield* make(
          connectTimeout === undefined ? config : { ...config, connectTimeout },
          acquireTimeout === undefined ? {} : { acquireTimeout }
        ).pipe(Effect.provideService(HttpClient.HttpClient, http));

        const waiting = yield* Effect.forkChild(
          Effect.flip(ready(pool, budget))
        );

        const signal = yield* Deferred.await(started);
        yield* TestClock.adjust(scenario.expected - 1);
        assert.equal((yield* stats(pool)).waiting, 1);
        assert.equal(signal.aborted, false);
        yield* TestClock.adjust(1);

        const error = yield* Fiber.join(waiting);
        assert.equal(
          error.operation,
          connectTimeout === undefined ? "reserve" : "login"
        );
        assert.equal(error.timedOut, true);
        assert.equal((yield* stats(pool)).waiting, 0);
        assert.equal(signal.aborted, connectTimeout !== undefined);
        assert.deepEqual(traces, ["login:1"]);

        yield* Deferred.succeed(finish, true);
      }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
    );
  });
}

test("bounds excess work, releases interrupted and timed out waiters, and leaves an active checkout untouched", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyPoolQueue() {
      const entered = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const { http, traces } = fixture((sql, request, id) =>
        sql === "hold"
          ? Deferred.succeed(entered, true).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as(result(request, id))
            )
          : Effect.succeed(result(request, id))
      );

      const scope = yield* Scope.fork(yield* Effect.scope, "sequential");

      const pool = yield* make(config, {
        acquireTimeout: "1 second",
        maxConnections: 1,
        maxWaiting: 1,
      }).pipe(
        Scope.provide(scope),
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const hold = yield* pool.queryValues("hold").pipe(Effect.forkChild);
      yield* Deferred.await(entered);

      const interrupted = yield* pool
        .queryValues("interrupted")
        .pipe(Effect.forkChild({ startImmediately: true }));

      yield* TestClock.adjust(0);
      assert.deepEqual(yield* stats(pool), {
        borrowed: 1,
        idle: 0,
        open: 1,
        renewalFailures: 0,
        renewals: 0,
        retired: 0,
        waiting: 1,
      });
      const full = yield* pool.query("overflow").pipe(Effect.flip);
      assert.equal(full.kind, "capacity");
      assert.equal(full.operation, "reserve");
      assert.match(full.message, /wait queue is full/u);
      yield* Fiber.interrupt(interrupted);
      assert.equal((yield* stats(pool)).waiting, 0);

      const expires = yield* pool
        .query("expires")
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));

      yield* TestClock.adjust("1 second");
      const timeout = yield* Fiber.join(expires);
      assert.equal(timeout.operation, "reserve");
      assert.equal(timeout.timedOut, true);
      assert.equal((yield* stats(pool)).waiting, 0);
      assert.equal((yield* stats(pool)).borrowed, 1);
      yield* Deferred.succeed(release, true);
      assert.deepEqual(yield* Fiber.join(hold), [[1n]]);
      assert.equal((yield* stats(pool)).idle, 1);
      assert.deepEqual(yield* pool.queryValues("after"), [[1n]]);
      yield* Scope.close(scope, Exit.void);
      assert.equal((yield* stats(pool)).open, 0);
      assert.deepEqual(traces, ["login:1", "1:hold", "1:after", "logout:1"]);
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );
});

test("a timed out checkout leaves a shared login running, and a failed login frees admission", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyLoginDeadline() {
      const entering = yield* Deferred.make<AbortSignal>();
      const finish = yield* Deferred.make<boolean>();

      const { http, traces } = fixture(
        undefined,
        undefined,
        (request, id, signal) =>
          id === 1
            ? Deferred.succeed(entering, signal).pipe(
                Effect.andThen(Deferred.await(finish)),
                Effect.as(response(request, { success: false }, 401))
              )
            : Effect.succeed(
                response(request, {
                  data: { token: `session-${id}` },
                  success: true,
                })
              )
      );

      const pool = yield* make(config, {
        acquireTimeout: "1 second",
        maxConnections: 1,
        maxWaiting: 0,
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      const first = yield* pool
        .query("before login")
        .pipe(Effect.flip, Effect.forkChild);

      const loginSignal = yield* Deferred.await(entering);
      const starting = yield* stats(pool);
      assert.equal(starting.open, 0);
      assert.equal(starting.waiting, 1);
      const unavailable = yield* pool.query("no extra slot").pipe(Effect.flip);
      assert.match(unavailable.message, /wait queue is full/u);
      yield* TestClock.adjust("1 second");
      assert.equal((yield* Fiber.join(first)).timedOut, true);
      assert.equal(loginSignal.aborted, false);
      assert.equal((yield* stats(pool)).waiting, 0);

      const second = yield* pool
        .query("during login")
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));

      yield* TestClock.adjust(0);
      yield* Deferred.succeed(finish, true);
      assert.equal((yield* Fiber.join(second)).operation, "login");
      assert.equal((yield* stats(pool)).waiting, 0);
      assert.equal((yield* stats(pool)).open, 0);
      assert.deepEqual(yield* pool.queryValues("fresh login"), [[2n]]);
      assert.deepEqual(traces, ["login:1", "login:2", "2:fresh login"]);
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );
});

test("keeps the warm minimum and evicts only the idle excess connection", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* idleEviction() {
      const entered = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const { http, traces } = fixture((sql, request, id) =>
        sql === "first"
          ? Effect.andThen(
              Deferred.succeed(entered, true),
              Deferred.await(release)
            ).pipe(Effect.as(result(request, id)))
          : Effect.succeed(result(request, id))
      );

      const pool = yield* make(config, {
        idleTimeToLive: "1 second",
        maxConnections: 2,
        minConnections: 1,
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      yield* TestClock.adjust(0);
      assert.deepEqual(traces, ["login:1"]);

      const held = yield* Effect.forkChild(pool.queryValues("first"));
      yield* Deferred.await(entered);
      assert.deepEqual(yield* pool.queryValues("second"), [[2n]]);
      yield* Deferred.succeed(release, true);
      assert.deepEqual(yield* Fiber.join(held), [[1n]]);
      yield* TestClock.adjust("999 millis");
      assert.equal(
        traces.filter((trace) => trace.startsWith("logout")).length,
        0
      );
      yield* TestClock.adjust("1 millis");
      yield* TestClock.adjust("1 second");
      assert.equal(
        traces.filter((trace) => trace.startsWith("logout")).length,
        1
      );
      yield* TestClock.adjust("5 seconds");
      assert.equal(
        traces.filter((trace) => trace.startsWith("logout")).length,
        1
      );

      return traces;
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );

  assert.equal(
    completedTrace.filter((trace) => trace.startsWith("logout")).length,
    2
  );
});

test("an expired connection finishes its active lease and retires on release", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* activeLifetime() {
      const entered = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const { http, traces } = fixture((sql, request, id) =>
        sql === "hold"
          ? Deferred.succeed(entered, true).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as(result(request, id))
            )
          : Effect.succeed(result(request, id))
      );

      const pool = yield* make(config, {
        maxConnections: 1,
        maxLifetime: "1 second",
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      const hold = yield* pool.queryValues("hold").pipe(Effect.forkChild);
      yield* Deferred.await(entered);
      yield* TestClock.adjust("1 second");
      assert.deepEqual(traces, ["login:1", "1:hold"]);
      assert.equal((yield* stats(pool)).borrowed, 1);
      yield* Deferred.succeed(release, true);
      assert.deepEqual(yield* Fiber.join(hold), [[1n]]);
      assert.equal((yield* stats(pool)).retired, 1);
      assert.deepEqual(yield* pool.queryValues("new"), [[2n]]);

      return traces;
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );

  assert.deepEqual(completedTrace, [
    "login:1",
    "1:hold",
    "logout:1",
    "login:2",
    "2:new",
    "logout:2",
  ]);
});

test("checkout times out while the pool owns a stale session's logout", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* timeoutWhileRetiring() {
      const logoutStarted = yield* Deferred.make<AbortSignal>();
      const finishLogout = yield* Deferred.make<boolean>();

      const { http, traces } = fixture(
        undefined,
        undefined,
        undefined,
        (request, id, signal) => {
          const reply = response(request, { success: true });

          return id === 1
            ? Deferred.succeed(logoutStarted, signal).pipe(
                Effect.andThen(Deferred.await(finishLogout)),
                Effect.as(reply)
              )
            : Effect.succeed(reply);
        }
      );

      const pool = yield* make(config, {
        acquireTimeout: "25 millis",
        maxConnections: 1,
        maxLifetime: "100 millis",
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      assert.deepEqual(yield* pool.queryValues("first"), [[1n]]);
      yield* TestClock.adjust("100 millis");

      const waiter = yield* Effect.forkChild(
        Effect.flip(pool.queryValues("never submit"))
      );

      yield* Effect.gen(function* verifyWaiterDeadline() {
        const signal = yield* Deferred.await(logoutStarted);
        yield* TestClock.adjust("25 millis");

        const snapshot = yield* stats(pool);
        assert.equal(snapshot.waiting, 0);
        assert.equal(snapshot.borrowed, 1);
        assert.equal(signal.aborted, false);
        assert.deepEqual(traces, ["login:1", "1:first", "logout:1"]);

        const error = yield* Fiber.join(waiter);
        assert.equal(error.timedOut, true);
        assert.equal(error.operation, "reserve");
      }).pipe(Effect.ensuring(Deferred.succeed(finishLogout, true)));

      assert.deepEqual(yield* pool.queryValues("after retirement"), [[2n]]);

      return traces;
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );

  assert.deepEqual(completedTrace, [
    "login:1",
    "1:first",
    "logout:1",
    "login:2",
    "2:after retirement",
    "logout:2",
  ]);
});

test("a burst of stale warm sessions is replaced before reuse within the physical connection limit", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* replaceStaleWarmSessions() {
      const { http, traces } = fixture();

      const pool = yield* make(config, {
        idleTimeToLive: "1 second",
        maxConnections: 2,
        maxLifetime: "2 seconds",
        minConnections: 2,
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      yield* TestClock.adjust("3 seconds");
      assert.deepEqual(traces, ["login:1", "login:2"]);
      assert.equal((yield* stats(pool)).idle, 2);

      const rows = yield* Effect.forEach(
        ["A", "B", "C", "D"],
        (label) => pool.queryValues(label),
        { concurrency: "unbounded" }
      );

      for (const row of rows) {
        assert.ok(row[0]?.[0] === 3n || row[0]?.[0] === 4n);
      }

      const afterBurst = yield* stats(pool);
      assert.equal(afterBurst.retired, 2);
      assert.equal(afterBurst.idle, 2);
      assert.equal(afterBurst.waiting, 0);

      return traces;
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );

  const live = new Set<string>();

  for (const trace of completedTrace) {
    const [action, token] = trace.split(":");

    if (action === "login") {
      assert.ok(token);
      live.add(token);
      assert.ok(live.size <= 2);
    } else if (action === "logout") {
      assert.ok(token);
      assert.equal(live.delete(token), true);
    } else {
      assert.ok(action && live.has(action));
    }
  }

  assert.equal(live.size, 0);
});

test("concurrent pool reads, writes, streams and injected failures drain to baseline over repeated rounds", async () => {
  await Effect.runPromise(
    Effect.gen(function* mixedPoolWorkload() {
      const cancellations = yield* Queue.unbounded<AbortSignal>();
      let activeRequests = 0;
      let peakRequests = 0;

      const { http, traces } = fixture((sql, request, id, signal) =>
        Effect.suspend(() => {
          activeRequests += 1;
          peakRequests = Math.max(peakRequests, activeRequests);

          const finish = Effect.sync(() => {
            activeRequests -= 1;
          });

          if (sql === "SELECT pending") {
            return Queue.offer(cancellations, signal).pipe(
              Effect.andThen(Effect.never),
              Effect.ensuring(finish)
            );
          }

          const reply =
            sql === "SELECT expired"
              ? response(request, { code: "390112", success: false })
              : result(
                  request,
                  id,
                  sql,
                  sql.startsWith("INSERT")
                    ? { statementTypeId: 0x30_00 }
                    : undefined
                );

          return Effect.yieldNow.pipe(
            Effect.as(reply),
            Effect.ensuring(finish)
          );
        })
      );

      const scope = yield* Scope.fork(yield* Effect.scope, "sequential");

      const pool = yield* make(
        { ...config, parameters: { AUTOCOMMIT: true } },
        { maxConnections: 3, maxWaiting: 5, minConnections: 1 }
      ).pipe(
        Scope.provide(scope),
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const rounds = 60;

      for (let round = 0; round < rounds; round += 1) {
        const cancelled = yield* pool
          .query("SELECT pending")
          .pipe(Effect.forkChild);

        const signal = yield* Queue.take(cancellations);

        const concurrent = yield* Effect.all(
          {
            failure: pool.query("SELECT expired").pipe(Effect.flip),
            read: pool.queryValues("SELECT id"),
            stream: pool
              .streamValues("SELECT streamed")
              .pipe(Stream.take(1), Stream.runCollect),
            write: pool.execute("INSERT INTO t VALUES (?)", [round]),
          },
          { concurrency: 4 }
        ).pipe(Effect.forkChild({ startImmediately: true }));

        yield* Fiber.interrupt(cancelled);
        assert.equal(signal.aborted, true);
        assert.ok(Exit.hasInterrupts(yield* Fiber.await(cancelled)));
        const workload = yield* Fiber.join(concurrent);
        assert.equal(workload.read.length, 1);
        assert.equal(workload.stream.length, 1);
        assert.ok(workload.write.queryId);
        assert.equal(workload.failure.code, "390112");
        const drained = yield* stats(pool);
        assert.equal(drained.borrowed, 0);
        assert.equal(drained.waiting, 0);
        assert.equal(activeRequests, 0);
        assert.ok(drained.open <= 3);
      }

      assert.ok(peakRequests > 1 && peakRequests <= 3);
      yield* Scope.close(scope, Exit.void);
      const closed = yield* stats(pool);
      assert.equal(closed.open, 0);
      assert.equal(closed.retired, rounds * 2);
      assert.equal(activeRequests, 0);
      assert.equal(
        traces.filter((trace) => trace.startsWith("login:")).length,
        traces.filter((trace) => trace.startsWith("logout:")).length
      );
    }).pipe(Effect.scoped, Effect.timeout("15 seconds"))
  );
});

test("an interrupted queue waiter does not take the next available connection", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* interruptedWaiter() {
      const entered = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const { http, traces } = fixture((sql, request, id) =>
        sql === "holding"
          ? Effect.andThen(
              Deferred.succeed(entered, true),
              Deferred.await(release)
            ).pipe(Effect.as(result(request, id)))
          : Effect.succeed(result(request, id))
      );

      const pool = yield* make(config, { maxConnections: 1 }).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const holding = yield* Effect.forkChild(pool.queryValues("holding"));
      yield* Deferred.await(entered);

      const waiting = yield* Effect.forkChild(
        pool.queryValues("must not run"),
        { startImmediately: true }
      );

      yield* Fiber.interrupt(waiting);
      assert.ok(Exit.hasInterrupts(yield* Fiber.await(waiting)));
      yield* Deferred.succeed(release, true);
      yield* Fiber.join(holding);
      assert.deepEqual(yield* pool.queryValues("next"), [[1n]]);

      return traces;
    }).pipe(Effect.scoped, Effect.timeout("3 seconds"))
  );

  assert.deepEqual(completedTrace, [
    "login:1",
    "1:holding",
    "1:next",
    "logout:1",
  ]);
});

test("closing the pool releases a reservation owned by a different scope", async () => {
  const { http, traces } = fixture();

  await Effect.runPromise(
    Effect.gen(function* shutdownReservation() {
      const scope = yield* Scope.make();
      const foreign = yield* Scope.make();
      const pool = yield* Scope.provide(make(config), scope);
      const reserve = pool[ReserveSession];
      assert.ok(reserve);
      const lease = yield* Scope.provide(reserve, foreign);
      assert.deepEqual(yield* lease.provide(pool.queryValues("pinned")), [
        [1n],
      ]);
      yield* Scope.close(scope, Exit.void);

      const failure = yield* Effect.flip(
        lease.provide(pool.queryValues("must not run"))
      );

      assert.match(failure.message, /closed/u);
      yield* Scope.close(foreign, Exit.void);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.timeout("3 seconds")
    )
  );

  assert.deepEqual(traces, ["login:1", "1:pinned", "logout:1"]);
});

test("pool shutdown releases a parked Effect stream pulled from an external scope", async () => {
  const { http, traces } = fixture();

  await Effect.runPromise(
    Effect.gen(function* shutdownParkedStream() {
      const scope = yield* Scope.make();
      const foreign = yield* Scope.make();
      const pool = yield* Scope.provide(make(config), scope);

      const pull = yield* Scope.provide(
        Stream.toPull(pool.streamValues("parked")),
        foreign
      );

      assert.deepEqual(yield* pull, [[1n]]);
      yield* Scope.close(scope, Exit.void);
      yield* Scope.close(foreign, Exit.void);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.timeout("3 seconds")
    )
  );

  assert.deepEqual(traces, ["login:1", "1:parked", "logout:1"]);
});

test("pool shutdown cancels active and queued queries", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* shutdownQueries() {
      const entered = yield* Deferred.make<AbortSignal>();

      const { http, traces } = fixture((sql, request, id, signal) =>
        sql === "active"
          ? Deferred.succeed(entered, signal).pipe(Effect.andThen(Effect.never))
          : Effect.succeed(result(request, id))
      );

      const scope = yield* Scope.make();

      const pool = yield* Scope.provide(
        make(config, { maxConnections: 1 }),
        scope
      ).pipe(Effect.provideService(HttpClient.HttpClient, http));

      const active = yield* Effect.forkChild(pool.queryValues("active"));
      const signal = yield* Deferred.await(entered);

      const waiting = yield* Effect.forkChild(
        pool.queryValues("must not run"),
        {
          startImmediately: true,
        }
      );

      yield* Scope.close(scope, Exit.void);
      assert.ok(Exit.isFailure(yield* Fiber.await(active)));
      assert.ok(Exit.isFailure(yield* Fiber.await(waiting)));
      assert.ok(signal.aborted);

      return traces;
    }).pipe(Effect.timeout("3 seconds"))
  );

  assert.deepEqual(completedTrace, [
    "login:1",
    "1:active",
    "abort:1",
    "logout:1",
  ]);
});

test("a pre-ack write interruption waits for failed abort cleanup before replacing the pooled session", async () => {
  const completedTrace = await Effect.runPromise(
    Effect.gen(function* verifyReplacement() {
      const dispatched = yield* Deferred.make<AbortSignal>();
      const cancelling = yield* Deferred.make<boolean>();
      const finishCancel = yield* Deferred.make<boolean>();

      const { http, traces } = fixture(
        (sql, request, id, signal) =>
          sql === "INSERT INTO target VALUES (1)"
            ? Deferred.succeed(dispatched, signal).pipe(
                Effect.andThen(Effect.never)
              )
            : Effect.succeed(result(request, id)),
        (request) =>
          Deferred.succeed(cancelling, true).pipe(
            Effect.andThen(Deferred.await(finishCancel)),
            Effect.as(response(request, { success: false }, 500))
          )
      );

      const pool = yield* make(config, { maxConnections: 1 }).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const active = yield* Effect.forkChild(
        pool.execute("INSERT INTO target VALUES (1)")
      );

      const signal = yield* Deferred.await(dispatched);

      const waiting = yield* Effect.forkChild(pool.queryValues("next"), {
        startImmediately: true,
      });

      const interrupt = yield* Effect.forkChild(Fiber.interrupt(active));

      yield* Deferred.await(cancelling);
      assert.ok(signal.aborted);
      assert.deepEqual(traces, [
        "login:1",
        "1:INSERT INTO target VALUES (1)",
        "abort:1",
      ]);
      yield* Deferred.succeed(finishCancel, true);
      yield* Fiber.join(interrupt);
      assert.ok(Exit.hasInterrupts(yield* Fiber.await(active)));
      assert.deepEqual(yield* Fiber.join(waiting), [[2n]]);
      assert.deepEqual(yield* pool.queryValues("reused"), [[2n]]);

      return traces;
    }).pipe(Effect.scoped, Effect.timeout("3 seconds"))
  );

  assert.deepEqual(completedTrace, [
    "login:1",
    "1:INSERT INTO target VALUES (1)",
    "abort:1",
    "logout:1",
    "login:2",
    "2:next",
    "2:reused",
    "logout:2",
  ]);
});

test("replace a broken connector session without replaying its SQL", async () => {
  const { http, traces } = fixture((sql, request, id) =>
    Effect.succeed(
      sql === "unknown outcome"
        ? response(request, { message: "private outcome" }, 500)
        : result(request, id)
    )
  );

  await Effect.runPromise(
    Effect.gen(function* replaceBroken() {
      const pool = yield* make(config, { maxConnections: 1 });
      const failure = yield* Effect.flip(pool.query("unknown outcome"));
      assert.equal(failure.status, 500);
      assert.doesNotMatch(JSON.stringify(failure), /private/u);
      assert.deepEqual(yield* pool.queryValues("after replacement"), [[2n]]);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(traces, [
    "login:1",
    "1:unknown outcome",
    "logout:1",
    "login:2",
    "2:after replacement",
    "logout:2",
  ]);
});

test("keeps temporary state throughout a checkout and replaces its session on release", async () => {
  const create = "CREATE TEMP TABLE temp_orders (n NUMBER)";

  const { http, traces } = fixture((sql, request, id) =>
    Effect.succeed(
      result(
        request,
        id,
        sql,
        sql === create ? { statementTypeId: 0x60_00 } : undefined
      )
    )
  );

  await Effect.runPromise(
    Effect.gen(function* temporaryState() {
      const session = yield* ConnectorSession;
      yield* withSession(
        Effect.gen(function* isolatedState() {
          yield* session.execute(create);
          assert.deepEqual(
            yield* session.queryValues("SELECT n FROM temp_orders"),
            [[1n]]
          );
        })
      );
      assert.deepEqual(yield* session.queryValues("SELECT 1"), [[2n]]);
    }).pipe(
      Effect.provide(poolLayerWithHttpClient(config, { maxConnections: 1 })),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
  assert.deepEqual(traces, [
    "login:1",
    `1:${create}`,
    "1:SELECT n FROM temp_orders",
    "logout:1",
    "login:2",
    "2:SELECT 1",
    "logout:2",
  ]);
});

for (const adapter of ["connector", "SQL"]) {
  test(
    `interrupting a joined ${adapter} statement retires the uncertain checkout without waiting for its child`,
    { timeout: 5000 },
    async () => {
      const entered = Deferred.makeUnsafe<AbortSignal>();

      const { http, traces } = fixture((sql, request, id, signal) =>
        sql === "SELECT parked"
          ? Deferred.succeed(entered, signal).pipe(Effect.andThen(Effect.never))
          : Effect.succeed(result(request, id, sql))
      );

      await Effect.runPromise(
        Effect.gen(function* interruptJoinedChild() {
          const session = yield* ConnectorSession;
          const sql = yield* SqlClient;

          const body = Effect.gen(function* joinParked() {
            const child = yield* Effect.forkChild(
              session.execute("SELECT parked")
            );

            yield* Fiber.join(child);
          });

          const tx = yield* Effect.forkChild(
            adapter === "connector"
              ? withTransaction(body)
              : sql.withTransaction(body)
          );

          const signal = yield* Deferred.await(entered);
          const stop = yield* Effect.forkChild(Fiber.interrupt(tx));
          yield* TestClock.adjust("1 millis");
          assert.equal(signal.aborted, true);
          yield* Fiber.join(stop);
          assert.ok(Exit.hasInterrupts(yield* Fiber.await(tx)));
          assert.equal((yield* stats(session)).borrowed, 0);
          assert.deepEqual(yield* session.queryValues("SELECT 2"), [[2n]]);
        }).pipe(
          Effect.provide(
            poolLayerWithHttpClient(config, { maxConnections: 1 })
          ),
          Effect.provideService(HttpClient.HttpClient, http),
          Effect.provide(TestClock.layer())
        )
      );
      assert.deepEqual(traces, [
        "login:1",
        "1:BEGIN TRANSACTION",
        "1:SELECT parked",
        "abort:1",
        "logout:1",
        "login:2",
        "2:SELECT 2",
        "logout:2",
      ]);
    }
  );
}

test("a queued checkout cannot inherit a retired session while the last lease is released", async () => {
  await Effect.runPromise(
    Effect.gen(function* queuedAfterRetirement() {
      const entered = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const { http, traces } = fixture((sql, request, id) =>
        sql === "change"
          ? Deferred.succeed(entered, true).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as(result(request, id, sql, { finalRoleName: "OTHER" }))
            )
          : Effect.succeed(result(request, id))
      );

      const pool = yield* make(config, {
        maxConnections: 1,
        minConnections: 0,
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      const first = yield* Effect.forkChild(pool.queryValues("change"));
      yield* Deferred.await(entered);

      const queued = yield* Effect.forkChild(pool.queryValues("next"), {
        startImmediately: true,
      });

      yield* TestClock.adjust(0);
      assert.equal((yield* stats(pool)).waiting, 1);
      yield* Deferred.succeed(release, true);
      assert.deepEqual(yield* Fiber.join(first), [[1n]]);
      assert.deepEqual(yield* Fiber.join(queued), [[2n]]);
      assert.equal((yield* stats(pool)).retired, 1);
      assert.deepEqual(traces, [
        "login:1",
        "1:change",
        "logout:1",
        "login:2",
        "2:next",
      ]);
    }).pipe(Effect.scoped, Effect.provide(TestClock.layer()))
  );
});

test("a SQL rejection retires a pooled session when its reported role changed", async () => {
  const { http, traces } = fixture((sql, request, id) =>
    Effect.succeed(
      sql === "SELECT 1"
        ? result(request, id)
        : response(request, {
            code: "002003",
            data: {
              finalRoleName: sql === "changed" ? "OTHER" : null,
              queryId: "rejected",
              sqlState: "42S02",
              statementTypeId: 4096,
            },
            success: false,
          })
    )
  );

  await Effect.runPromise(
    Effect.gen(function* errorsWithContext() {
      const pool = yield* make(config, { maxConnections: 1 });
      yield* Effect.flip(pool.query("syntax"));
      assert.deepEqual(yield* pool.queryValues("SELECT 1"), [[1n]]);
      yield* Effect.flip(pool.query("changed"));
      assert.deepEqual(yield* pool.queryValues("SELECT 1"), [[2n]]);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.equal(traces.filter((trace) => trace.startsWith("logout:")).length, 2);
});

for (const operation of ["query", "submitAsync"] as const) {
  test(`${operation} retires a failed CALL before the next borrower can observe session changes`, async () => {
    const call = "CALL FAIL_AFTER_STATE_CHANGE()";
    let changedSession: number | undefined;

    const { http, traces } = fixture((sql, request, id) => {
      if (sql === call) {
        changedSession = id;

        return Effect.succeed(
          response(request, {
            code: "002003",
            data: {
              queryId: "00000000-0000-0000-0000-000000000001",
              sqlState: "42S02",
              ...(operation === "submitAsync" && {
                finalRoleName: "CHANGED",
                statementTypeId: 4096,
              }),
            },
            success: false,
          })
        );
      }

      return Effect.succeed(
        result(request, id, sql, {
          rowset: [[id === changedSession ? "99" : "0"]],
        })
      );
    });

    await Effect.runPromise(
      Effect.gen(function* isolateFailedCall() {
        const pool = yield* make(config, { maxConnections: 1 });
        assert.ok(pool.submitAsync);

        const rejected =
          operation === "submitAsync"
            ? yield* Effect.flip(pool.submitAsync(call))
            : yield* Effect.flip(pool.query(call));

        assert.equal(rejected.sqlState, "42S02");
        assert.deepEqual(yield* pool.queryValues("SELECT STATE"), [[0n]]);
        assert.equal((yield* stats(pool)).retired, 1);
      }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
    );
    assert.deepEqual(traces, [
      "login:1",
      `1:${call}`,
      "logout:1",
      "login:2",
      "2:SELECT STATE",
      "logout:2",
    ]);
  });
}

const isolationCases = [
  { metadata: { finalRoleName: "OTHER" }, sql: "USE ROLE OTHER" },
  { metadata: { finalSchemaName: "OTHER" }, sql: "USE SCHEMA OTHER" },
  { metadata: { finalWarehouseName: "OTHER" }, sql: "USE WAREHOUSE OTHER" },
  { metadata: { statementTypeId: 0x50_00 }, sql: "BEGIN TRANSACTION" },
  {
    metadata: { statementTypeId: 0x43_00 },
    sql: "ALTER SESSION SET DATE_OUTPUT_FORMAT = 'YYYY-MM-DD'",
  },
] satisfies readonly {
  metadata: Readonly<Record<string, Schema.Json>>;
  sql: string;
}[];

for (const { metadata, sql } of isolationCases) {
  test(`${sql} retires only the session used by its reservation`, async () => {
    const { http, traces } = fixture((statement, request, id) =>
      Effect.succeed(
        result(request, id, statement, statement === sql ? metadata : undefined)
      )
    );

    await Effect.runPromise(
      Effect.gen(function* verifyIsolation() {
        const session = yield* ConnectorSession;
        yield* withSession(
          Effect.gen(function* dirtyReservation() {
            yield* session.execute(sql);
            assert.deepEqual(yield* session.queryValues("inside reservation"), [
              [1n],
            ]);
          })
        );
        assert.deepEqual(yield* session.queryValues("after reservation"), [
          [2n],
        ]);
        assert.equal((yield* stats(session)).retired, 1);
      }).pipe(
        Effect.provide(poolLayerWithHttpClient(config, { maxConnections: 1 })),
        Effect.provideService(HttpClient.HttpClient, http)
      )
    );
    assert.deepEqual(traces, [
      "login:1",
      `1:${sql}`,
      "1:inside reservation",
      "logout:1",
      "login:2",
      "2:after reservation",
      "logout:2",
    ]);
  });
}

test("omitting the transaction service checks out a separate session while stale transaction context stays revoked", async () => {
  const { http, traces } = fixture();

  await Effect.runPromise(
    Effect.gen(function* verifyIndependentCheckout() {
      const sql = yield* SqlClient;
      const raw = yield* ConnectorSession;

      const context = yield* sql.withTransaction(
        Effect.gen(function* verifyPinnedCheckout() {
          assert.deepEqual(yield* sql`inside`, [{ CONNECTION: 1n }]);
          assert.deepEqual(
            yield* sql`independent`.pipe(
              Effect.updateContext((currentContext: Context.Context<never>) =>
                Context.omit(sql.transactionService)(currentContext)
              )
            ),
            [{ CONNECTION: 2n }]
          );
          assert.deepEqual(yield* raw.queryValues("still pinned"), [[1n]]);

          return yield* Effect.context<never>();
        })
      );

      yield* sql`stale`.pipe(Effect.provideContext(context), Effect.flip);
      yield* raw
        .query("stale-raw")
        .pipe(Effect.provideContext(context), Effect.flip);
      const reserved = yield* Effect.scoped(sql.reserve);
      yield* reserved
        .executeValues("expired reservation", [])
        .pipe(Effect.flip);
    }).pipe(
      Effect.provide(poolLayerWithHttpClient(config, { maxConnections: 2 })),
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.timeout("3 seconds")
    )
  );

  assert.deepEqual(
    traces.filter((trace) => !trace.startsWith("logout:")),
    [
      "login:1",
      "1:BEGIN TRANSACTION",
      "1:inside",
      "login:2",
      "2:independent",
      "1:still pinned",
      "1:COMMIT",
    ]
  );
});

test("a size-one SQL pool releases its transaction checkout before afterCommit starts a new transaction", async () => {
  const { http, traces } = fixture();

  await Effect.runPromise(
    Effect.gen(function* verifyAfterCommit() {
      const sql = yield* SqlClient;
      yield* sql.withTransaction(
        Effect.gen(function* originalTransaction() {
          yield* sql`inside`;
          yield* sql.afterCommit(
            sql.withTransaction(sql`callback`).pipe(Effect.asVoid, Effect.orDie)
          );
        })
      );
    }).pipe(
      Effect.provide(poolLayerWithHttpClient(config, { maxConnections: 1 })),
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.timeout("3 seconds")
    )
  );

  assert.deepEqual(traces, [
    "login:1",
    "1:BEGIN TRANSACTION",
    "1:inside",
    "1:COMMIT",
    "1:BEGIN TRANSACTION",
    "1:callback",
    "1:COMMIT",
    "logout:1",
  ]);
});

for (const pooled of [false, true]) {
  test(`connector SQL naming and bypasses on the ${pooled ? "pooled" : "single"} layer`, async () => {
    const { http, traces } = fixture();
    const mapped: string[] = [];

    const naming = {
      ...config,
      transformQueryNames: (name: string) => name.toUpperCase(),
      transformResultNames: (name: string) => {
        mapped.push(name);

        return name.toLowerCase();
      },
    };

    const layer = pooled
      ? poolLayerWithHttpClient(naming, { maxConnections: 1 })
      : layerWithHttpClient(naming);

    await Effect.runPromise(
      Effect.gen(function* verifyNames() {
        const sql = yield* SqlClient;
        const plain = sql.withoutTransforms();
        assert.equal(plain.withoutTransforms(), plain);
        assert.equal(plain.safe, plain);
        assert.equal(plain.transactionService, sql.transactionService);
        assert.equal(
          sql.onDialectOrElse({ orElse: () => "fallback", pg: () => "pg" }),
          "fallback"
        );
        assert.equal(
          plain.onDialectOrElse({ orElse: () => "fallback", pg: () => "pg" }),
          "fallback"
        );
        assert.deepEqual(yield* sql`select ${sql("camelCase")}`, [
          { connection: 1n },
        ]);
        assert.deepEqual(yield* plain`select ${plain("camelCase")}`, [
          { CONNECTION: 1n },
        ]);
        assert.deepEqual(
          yield* sql`select ${sql("statementBypass")}`.withoutTransform,
          [{ CONNECTION: 1n }]
        );
        assert.deepEqual(yield* sql`select ${sql("unprepared")}`.unprepared, [
          { connection: 1n },
        ]);
        assert.deepEqual(
          yield* Stream.runCollect(sql`select ${sql("streamed")}`.stream),
          [{ connection: 1n }]
        );
        assert.deepEqual(
          yield* Stream.runCollect(plain`select ${plain("streamed")}`.stream),
          [{ CONNECTION: 1n }]
        );

        yield* plain.withTransaction(
          Effect.gen(function* txNames() {
            assert.deepEqual(yield* sql`select ${sql("txMapped")}`, [
              { connection: 1n },
            ]);
            assert.deepEqual(yield* plain`select ${plain("txPlain")}`, [
              { CONNECTION: 1n },
            ]);
            const conn = yield* Effect.scoped(plain.reserve);
            const transform = undefined;
            assert.deepEqual(yield* conn.execute("reserved", [], transform), [
              { CONNECTION: 1n },
            ]);
            assert.deepEqual(
              yield* conn.executeUnprepared("reserved-custom", [], (rows) =>
                rows.map((row) => ({ ...row, custom: true }))
              ),
              [{ CONNECTION: 1n, custom: true }]
            );
            yield* sql.afterCommit(
              sql`select ${sql("afterCommit")}`.pipe(
                Effect.asVoid,
                Effect.orDie
              )
            );
          })
        );
      }).pipe(
        Effect.provide(layer),
        Effect.provideService(HttpClient.HttpClient, http),
        Effect.timeout("3 seconds")
      )
    );

    assert.deepEqual(mapped, [
      "CONNECTION",
      "CONNECTION",
      "CONNECTION",
      "CONNECTION",
      "CONNECTION",
    ]);
    assert.deepEqual(traces, [
      "login:1",
      '1:select "CAMELCASE"',
      '1:select "camelCase"',
      '1:select "statementBypass"',
      '1:select "UNPREPARED"',
      '1:select "STREAMED"',
      '1:select "streamed"',
      "1:BEGIN TRANSACTION",
      '1:select "TXMAPPED"',
      '1:select "txPlain"',
      "1:reserved",
      "1:reserved-custom",
      "1:COMMIT",
      '1:select "AFTERCOMMIT"',
      "logout:1",
    ]);
  });
}

test("a configured mapper failure reaches SQL queries and streams as a sanitized typed error", async () => {
  const { http } = fixture();

  await Effect.runPromise(
    Effect.gen(function* verifyMappingFailure() {
      const sql = yield* SqlClient;
      const statement = sql`mapped`;
      const queryFailure = yield* Effect.flip(statement);

      const streamFailure = yield* Effect.flip(
        Stream.runCollect(statement.stream)
      );

      assert.equal(queryFailure.reason.operation, "decode");
      assert.equal(streamFailure.reason.operation, "decode");
      assert.doesNotMatch(
        JSON.stringify([queryFailure, streamFailure]),
        /private callback text/u
      );
      assert.deepEqual(yield* statement.withoutTransform, [{ CONNECTION: 1n }]);
    }).pipe(
      Effect.provide(
        layerWithHttpClient({
          ...config,
          transformResultNames: () => {
            throw new Error("private callback text");
          },
        })
      ),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
});
