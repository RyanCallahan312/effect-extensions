import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Fiber, Redacted } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { TestClock } from "effect/testing";

import { makeSessionTransport } from "../src/internal/session-transport.ts";

const options = {
  account: "fixture",
  auth: { token: Redacted.make("fixture-token"), type: "OAUTH" },
  resultFormat: "json",
  username: "fixture",
} as const;

const queryId = "00000000-0000-0000-0000-000000000001";
const loginPath = "/session/v1/login-request";
const submitPath = "/queries/v1/query-request";
const resultPath = `/queries/${queryId}/result`;
const abortPath = `/queries/${queryId}/abort-request`;
const logoutPath = "/session";

const terminal = {
  data: {
    queryId,
    queryResultFormat: "json",
    rowset: [["ok"]],
    rowtype: [{ name: "RESULT", type: "text" }],
    statementTypeId: 4096,
  },
  success: true,
};

const pendingHttp = (paths: string[], pending: () => Response) => {
  let reads = 0;

  return HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ data: { token: "session" }, success: true })
        );
      }

      if (url.pathname === submitPath) {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ data: { queryId } }, { status: 202 })
        );
      }

      if (url.pathname === resultPath) {
        reads += 1;

        return HttpClientResponse.fromWeb(
          request,
          reads === 1 ? pending() : Response.json(terminal)
        );
      }

      assert.ok(url.pathname === logoutPath || url.pathname === abortPath);

      return HttpClientResponse.fromWeb(
        request,
        Response.json({ success: true })
      );
    })
  );
};

test("accepts an empty 202 body once the connector query is correlated", async () => {
  const paths: string[] = [];
  const http = pendingHttp(paths, () => new Response(null, { status: 202 }));

  const result = await Effect.runPromise(
    Effect.gen(function* readKnownPendingQuery() {
      const session = yield* makeSessionTransport(options);

      return yield* session.query("select 1");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(result.queryId, queryId);
  assert.deepEqual(paths, [
    loginPath,
    submitPath,
    resultPath,
    resultPath,
    logoutPath,
  ]);
});

for (const [label, payload] of Object.entries({
  "JSON null": "null",
  "invalid failure code": JSON.stringify({
    code: "390112",
    data: { queryId },
    success: false,
  }),
  "invalid success field": JSON.stringify({
    data: { queryId },
    success: "true",
  }),
  "malformed JSON": "private-malformed-json",
  "unclassified rejection": JSON.stringify({
    data: { queryId },
    success: false,
  }),
})) {
  test(`rejects pending body with ${label}`, async () => {
    const paths: string[] = [];

    const http = pendingHttp(
      paths,
      () => new Response(payload, { status: 202 })
    );

    const failure = await Effect.runPromise(
      Effect.gen(function* rejectPendingBody() {
        const session = yield* makeSessionTransport(options);

        return yield* Effect.flip(session.query("select 1"));
      }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
    );

    assert.equal(failure.kind, "protocol");
    assert.equal(failure.queryId, queryId);
    assert.equal(failure.acknowledgementUnknown, undefined);
    assert.equal(failure.queryOutcomeUnknown, true);
    assert.doesNotMatch(JSON.stringify(failure), /private-malformed/u);
    assert.deepEqual(paths, [
      loginPath,
      submitPath,
      resultPath,
      abortPath,
      logoutPath,
    ]);
  });
}

test("times out a stalled 202 body and releases its reader before cleanup", async () => {
  const paths: string[] = [];
  const reading = Promise.withResolvers<boolean>();
  let released = false;

  const body = new ReadableStream(
    {
      cancel() {
        released = true;
      },
      pull() {
        reading.resolve(true);

        return Promise.withResolvers<never>().promise;
      },
    },
    { highWaterMark: 0 }
  );

  const http = pendingHttp(paths, () => new Response(body, { status: 202 }));

  const failure = await Effect.runPromise(
    Effect.gen(function* timeOutPendingBody() {
      const session = yield* makeSessionTransport(options);

      const running = yield* Effect.forkChild(
        Effect.flip(session.query("select 1"))
      );

      yield* Effect.promise(() => reading.promise);
      yield* TestClock.adjust("5 seconds");

      return yield* Fiber.join(running);
    }).pipe(
      Effect.scoped,
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.equal(released, true);
  assert.equal(failure.kind, "transport");
  assert.equal(failure.timedOut, true);
  assert.equal(failure.queryId, queryId);
  assert.equal(failure.acknowledgementUnknown, undefined);
  assert.equal(failure.queryOutcomeUnknown, true);
  assert.deepEqual(paths, [
    loginPath,
    submitPath,
    resultPath,
    abortPath,
    logoutPath,
  ]);
});

test("bounds a connector pending body independently of a misleading advertised size", async () => {
  const paths: string[] = [];
  let released = false;

  const stream = new ReadableStream(
    {
      cancel() {
        released = true;
      },
      pull(controller) {
        controller.enqueue(new Uint8Array(1024 * 1024 + 1));
      },
    },
    { highWaterMark: 0 }
  );

  const http = pendingHttp(
    paths,
    () =>
      new Response(stream, { headers: { "content-length": "2" }, status: 202 })
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* rejectLargePendingBody() {
      const session = yield* makeSessionTransport(options);

      return yield* Effect.flip(session.query("select 1"));
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(released, true);
  assert.equal(failure.kind, "protocol");
  assert.match(failure.message, /exceeded its byte limit/u);
  assert.deepEqual(paths, [
    loginPath,
    submitPath,
    resultPath,
    abortPath,
    logoutPath,
  ]);
});
