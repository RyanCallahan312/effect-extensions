import assert from "node:assert/strict";
import { test } from "node:test";

import { Clock, Deferred, Effect, Fiber, Random, Redacted } from "effect";
import type { Schema } from "effect";
import { HttpClient, HttpClientError, HttpClientResponse } from "effect/http";
import type { HttpClientRequest } from "effect/http";
import { TestClock } from "effect/testing";

import { makeSessionTransport } from "../src/internal/session-transport.ts";

const id = "12345678-1234-ffff-2222-123456789abc";
const otherId = "12345678-1234-ffff-2222-123456789000";
const path = `/queries/${id}/result`;

const config = {
  account: "fixture",
  auth: { token: Redacted.make("oauth"), type: "OAUTH" },
  username: "fixture",
} as const;

const json = (
  request: HttpClientRequest.HttpClientRequest,
  data: Schema.Json,
  status = 200
) => HttpClientResponse.fromWeb(request, Response.json(data, { status }));

const terminal = {
  queryId: id,
  queryResultFormat: "json",
  rowset: [["created"]],
  rowtype: [{ name: "status", type: "text" }],
  statementTypeId: 24_576,
};

const basic = (request: HttpClientRequest.HttpClientRequest, url: URL) => {
  if (url.pathname === "/session/v1/login-request") {
    return json(request, {
      data: { masterToken: "master", token: "old" },
      success: true,
    });
  }

  if (url.pathname === "/session") {
    return json(request, { success: true });
  }
};

test("restores a cached result via authenticated GET with pending status, retry and credential renewal", async () => {
  const gets: string[] = [];
  let renewals = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const initial = basic(request, url);

      if (initial !== undefined) {
        return initial;
      }

      if (url.pathname === "/session/token-request") {
        renewals += 1;
        assert.equal(request.headers.authorization, 'Snowflake Token="master"');

        return json(request, { data: { sessionToken: "new" }, success: true });
      }

      assert.equal(url.pathname, path);
      assert.equal(request.method, "GET");
      assert.equal(request.body._tag, "Empty");
      gets.push(url.search);

      if (gets.length === 1) {
        assert.equal(request.headers.authorization, 'Snowflake Token="old"');
        assert.match(
          url.searchParams.get("request_guid") ?? "",
          /^[\da-f-]{36}$/u
        );

        return json(request, { code: "390112", success: false });
      }

      assert.equal(request.headers.authorization, 'Snowflake Token="new"');

      if (gets.length === 2) {
        return json(request, { success: false }, 503);
      }

      if (gets.length === 3) {
        return json(request, {
          code: "333333",
          data: { getResultUrl: `${path}?cursor=opaque%2Bvalue`, queryId: id },
          success: false,
        });
      }

      return json(request, { data: terminal, success: true });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* restore() {
      const transport = yield* makeSessionTransport(config);
      const invalid = yield* Effect.flip(transport.getResult("invalid/secret"));
      assert.equal(invalid.operation, "result");
      assert.equal(invalid.kind, "configuration");
      assert.equal(invalid.queryId, undefined);

      const lookup = yield* Effect.forkChild(
        transport.getResult(id.toUpperCase())
      );

      yield* TestClock.adjust("1 second");
      const result = yield* Fiber.join(lookup);
      assert.equal(result.format, "json");
      assert.equal(result.queryId, id);
      assert.deepEqual(result.rows, [["created"]]);
      assert.ok(yield* transport.reusable);
    }).pipe(
      Effect.scoped,
      Effect.provide(TestClock.layer()),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
  assert.equal(renewals, 1);
  assert.equal(gets.length, 4);
  assert.equal(gets[0], gets[1]);
  assert.equal(gets[1], gets[2]);
  assert.equal(gets[3], "?cursor=opaque%2Bvalue");
});

test("rejects foreign result URLs, crossed query IDs and missing results without poisoning the session", async () => {
  const cases: readonly (readonly [
    Schema.Json,
    number,
    "protocol" | "statement" | "http",
  ])[] = [
    [
      { data: { getResultUrl: `https://foreign.test${path}`, queryId: id } },
      202,
      "protocol",
    ],
    [{ data: { queryId: otherId } }, 202, "protocol"],
    [
      { data: { ...terminal, queryId: otherId }, success: true },
      200,
      "protocol",
    ],
    [
      { code: "390110", message: "private server detail", success: false },
      200,
      "statement",
    ],
    [{}, 404, "http"],
  ];

  let gets = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const initial = basic(request, url);

      if (initial !== undefined) {
        return initial;
      }

      assert.equal(url.pathname, path);
      const entry = cases[gets];
      gets += 1;
      assert.ok(entry);

      return json(request, entry[0], entry[1]);
    })
  );

  await Effect.runPromise(
    Effect.gen(function* invalid() {
      const transport = yield* makeSessionTransport(config);

      for (const kind of cases.map((entry) => entry[2])) {
        const error = yield* Effect.flip(transport.getResult(id));
        assert.equal(error.kind, kind);
        assert.equal(error.operation, "result");
        assert.equal(error.queryId, id);
        assert.ok(!JSON.stringify(error).includes("private server detail"));
        assert.ok(yield* transport.reusable);
      }
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.equal(gets, cases.length);
});

test("only a fresh GET retries a dropped request, unreadable body or transient status with exponential jitter", async () => {
  const reads: number[] = [];
  const urls = new Set<string>();

  const http = HttpClient.make((request, url) =>
    Effect.gen(function* read() {
      const login = basic(request, url);

      if (login !== undefined) {
        return login;
      }

      assert.equal(url.pathname, path);
      assert.equal(request.method, "GET");
      urls.add(url.href);
      reads.push(yield* Clock.currentTimeMillis);

      if (reads.length === 1) {
        // @effect-diagnostics-next-line unstableApiUsage:off
        return yield* new HttpClientError.HttpClientError({
          // @effect-diagnostics-next-line unstableApiUsage:off
          reason: new HttpClientError.TransportError({ request }),
        });
      }

      if (reads.length === 2) {
        return HttpClientResponse.fromWeb(
          request,
          new Response(
            new ReadableStream({
              start(controller) {
                controller.error(new Error("private body"));
              },
            })
          )
        );
      }

      if (reads.length === 3) {
        return json(request, {}, 504);
      }

      return json(request, { data: terminal, success: true });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* retryResult() {
      const transport = yield* makeSessionTransport(config);
      const get = yield* Effect.forkChild(transport.getResult(id));
      yield* TestClock.adjust("3 seconds");
      assert.equal((yield* Fiber.join(get)).queryId, id);
      assert.ok(yield* transport.reusable);
    }).pipe(
      Random.withSeed("connector-jitter"),
      Effect.scoped,
      Effect.provide(TestClock.layer()),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
  assert.equal(urls.size, 1);
  assert.equal(reads.length, 4);

  for (const [index, delay] of [250, 500, 1000].entries()) {
    const from = reads[index];
    const to = reads[index + 1];
    assert.ok(from !== undefined && to !== undefined);
    assert.ok(to - from >= delay * 0.8 && to - from <= delay * 1.2);
  }

  assert.notDeepEqual(reads, [0, 250, 750, 1750]);
});

test("the 60-second GET budget interrupts an in-flight retry without aborting the detached job", async () => {
  let reads = 0;
  let interrupted = false;

  const http = HttpClient.make((request, url) => {
    const initial = basic(request, url);

    if (initial !== undefined) {
      return Effect.succeed(initial);
    }

    assert.equal(url.pathname, path);
    assert.equal(request.method, "GET");
    reads += 1;

    if (reads === 1) {
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          new Response(null, {
            headers: { "retry-after": "59" },
            status: 429,
          })
        )
      );
    }

    return Effect.never.pipe(
      Effect.onInterrupt(() =>
        Effect.sync(() => {
          interrupted = true;
        })
      )
    );
  });

  await Effect.runPromise(
    Effect.gen(function* budget() {
      const transport = yield* makeSessionTransport(config);

      const lookup = yield* Effect.forkChild(
        Effect.flip(transport.getResult(id))
      );

      yield* TestClock.adjust("58999 millis");
      assert.equal(reads, 1);
      yield* TestClock.adjust("1 millis");
      assert.equal(reads, 2);
      assert.equal(interrupted, false);
      yield* TestClock.adjust("1 second");
      const failure = yield* Fiber.join(lookup);
      assert.equal(failure.timedOut, true);
      assert.equal(failure.operation, "result");
      assert.equal(failure.queryId, id);
      assert.equal(interrupted, true);
      assert.ok(yield* transport.reusable);
    }).pipe(
      Effect.scoped,
      Effect.provide(TestClock.layer()),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );
});

test("local timeout and interruption stop only result retrieval", async () => {
  for (const timedOut of [false, true]) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Run each independent virtual-clock case to completion.
    await Effect.runPromise(
      Effect.gen(function* localCancellation() {
        const dispatched = yield* Deferred.make<AbortSignal>();

        const http = HttpClient.make((request, url, signal) => {
          const initial = basic(request, url);

          if (initial !== undefined) {
            return Effect.succeed(initial);
          }

          assert.equal(url.pathname, path);
          assert.equal(request.method, "GET");

          return Deferred.succeed(dispatched, signal).pipe(
            Effect.andThen(Effect.never)
          );
        });

        yield* Effect.gen(function* waitForResult() {
          const transport = yield* makeSessionTransport(
            timedOut ? { ...config, queryTimeout: "1 second" } : config
          );

          const request = yield* Effect.forkChild(transport.getResult(id));
          const signal = yield* Deferred.await(dispatched);

          if (timedOut) {
            yield* TestClock.adjust("1 second");
            const error = yield* Effect.flip(Fiber.join(request));
            assert.equal(error.timedOut, true);
            assert.equal(error.operation, "result");
            assert.equal(error.queryId, id);
          } else {
            yield* Fiber.interrupt(request);
          }

          assert.equal(signal.aborted, true);
          assert.ok(yield* transport.reusable);
        }).pipe(
          Effect.scoped,
          Effect.provideService(HttpClient.HttpClient, http)
        );
      }).pipe(Effect.provide(TestClock.layer()))
    );
  }
});

test("uses the same result across mixed-case pending and terminal UUIDs", async () => {
  const pendingId = id.replace("ffff", "FfFf");
  const terminalId = id.toUpperCase();
  const next = `/queries/${terminalId}/result?cursor=expiry%2Btoken`;
  const paths: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const initial = basic(request, url);

      if (initial !== undefined) {
        return initial;
      }

      assert.equal(request.method, "GET");
      paths.push(url.pathname);

      if (paths.length === 1) {
        return json(
          request,
          { data: { getResultUrl: next, queryId: pendingId } },
          202
        );
      }

      assert.equal(url.pathname + url.search, next);

      return json(request, {
        data: { ...terminal, queryId: terminalId },
        success: true,
      });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* restoreMixedCase() {
      const transport = yield* makeSessionTransport(config);
      const result = yield* transport.getResult(id);
      assert.equal(result.queryId, terminalId);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.deepEqual(paths, [path, `/queries/${terminalId}/result`]);
});
