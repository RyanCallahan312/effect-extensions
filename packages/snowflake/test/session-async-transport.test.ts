import assert from "node:assert/strict";
import { test } from "node:test";

import { Deferred, Effect, Fiber, Redacted } from "effect";
import type { Schema } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import type { HttpClientRequest } from "effect/http";

import { makeSessionTransport } from "../src/internal/session-transport.ts";
import { CurrentQueryTag } from "../src/query-tag.ts";

const config = {
  account: "fixture",
  auth: { token: Redacted.make("oauth"), type: "OAUTH" },
  username: "fixture",
} as const;

const ids = [
  "00000000-0000-0000-0000-00000000000a",
  "00000000-0000-0000-0000-00000000000b",
  "00000000-0000-0000-0000-00000000000c",
] as const;

const submitPath = "/queries/v1/query-request";
const loginPath = "/session/v1/login-request";
const logoutPath = "/session";
const abortPath = "/queries/v1/abort-request";

const json = (
  request: HttpClientRequest.HttpClientRequest,
  data: Schema.Json,
  status = 200
) => HttpClientResponse.fromWeb(request, Response.json(data, { status }));

const login = (request: HttpClientRequest.HttpClientRequest) =>
  json(request, { data: { token: "session" }, success: true });

const terminal = (queryId: string) => ({
  data: {
    queryId,
    queryResultFormat: "json",
    rowset: [["ok"]],
    rowtype: [{ name: "RESULT", type: "text" }],
    statementTypeId: 4096,
  },
  success: true,
});

const readBody = (request: HttpClientRequest.HttpClientRequest) => {
  assert.ok("body" in request.body && request.body.body instanceof Uint8Array);

  return JSON.parse(new TextDecoder().decode(request.body.body));
};

test("returns canonical query IDs for both async codes and HTTP 202, then logs out after known completion", async () => {
  const paths: string[] = [];
  const sequences: number[] = [];
  const postIds = new Set<string | null>();

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return login(request);
      }

      assert.equal(request.headers.authorization, 'Snowflake Token="session"');

      if (url.pathname === logoutPath) {
        return json(request, { success: true });
      }

      if (url.pathname === submitPath) {
        assert.equal(request.method, "POST");
        postIds.add(url.searchParams.get("requestId"));
        const body = readBody(request);
        assert.equal(body.parameters.MULTI_STATEMENT_COUNT, 1);
        sequences.push(body.sequenceId);

        if (body.asyncExec === false) {
          return json(request, terminal(ids[0]));
        }

        assert.equal(body.asyncExec, true);
        const queryId = ids[body.sequenceId - 1];
        assert.ok(queryId);
        assert.equal(body.sqlText, "SELECT ?");
        assert.equal(body.parameters.QUERY_TAG, "async job");
        assert.deepEqual(body.bindings, { 1: { type: "FIXED", value: "9" } });

        if (body.sequenceId === 3) {
          return json(request, { data: { queryId } }, 202);
        }

        return json(request, {
          code: body.sequenceId === 1 ? "333334" : "333333",
          data: {
            getResultUrl: `/queries/${queryId}/result`,
            queryId: queryId.toUpperCase(),
          },
          success: true,
        });
      }

      assert.equal(request.method, "GET");

      if (url.pathname === `/queries/${ids[1]}/result`) {
        return json(request, terminal(ids[1]));
      }

      assert.ok(
        url.pathname === `/monitoring/queries/${ids[0]}` ||
          url.pathname === `/monitoring/queries/${ids[2]}`
      );

      return json(request, {
        data: { queries: [{ status: "SUCCESS" }] },
        success: true,
      });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* submits() {
      const transport = yield* makeSessionTransport(config);

      for (const id of ids) {
        assert.equal(
          yield* transport
            .submitAsync("SELECT ?", { 1: { type: "FIXED", value: "9" } })
            .pipe(Effect.provideService(CurrentQueryTag, "async job")),
          id
        );
      }

      assert.deepEqual(paths, [loginPath, submitPath, submitPath, submitPath]);
      assert.equal(yield* transport.reusable, false);
      yield* transport.query("SELECT 1");
      yield* transport.getQueryStatus(ids[0]);
      yield* transport.getResult(ids[1]);
      yield* transport.getQueryStatus(ids[2]);
      assert.equal(yield* transport.reusable, false);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.deepEqual(sequences, [1, 2, 3, 4]);
  assert.equal(postIds.size, 4);
  assert.equal(paths.at(-1), logoutPath);
});

test("later interrupted async submit cancels only its request and leaves the earlier accepted job detached", async () => {
  const paths: string[] = [];
  await Effect.runPromise(
    Effect.gen(function* preAck() {
      const dispatched = yield* Deferred.make<string>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* respond() {
          paths.push(url.pathname);

          if (url.pathname === loginPath) {
            return login(request);
          }

          if (url.pathname === submitPath) {
            if (readBody(request).sqlText === "SELECT 1") {
              return json(request, {
                code: "333334",
                data: { queryId: ids[0] },
                success: true,
              });
            }

            const requestId = url.searchParams.get("requestId");
            assert.ok(requestId);
            yield* Deferred.succeed(dispatched, requestId);

            return yield* Effect.never;
          }

          assert.equal(url.pathname, abortPath);
          assert.deepEqual(readBody(request), {
            requestId: yield* Deferred.await(dispatched),
          });

          return json(request, { success: true });
        })
      );

      yield* Effect.gen(function* disconnect() {
        const transport = yield* makeSessionTransport(config);
        assert.equal(yield* transport.submitAsync("SELECT 1"), ids[0]);

        const waiting = yield* Effect.forkChild(
          transport.submitAsync("SELECT 2")
        );

        yield* Deferred.await(dispatched);
        yield* Fiber.interrupt(waiting);
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );
    })
  );
  assert.deepEqual(paths, [loginPath, submitPath, submitPath, abortPath]);
});

test("accepts an immediate completed result and rejects inconsistent or absent acknowledgements", async () => {
  const fixtures = [
    {
      accepted: true,
      data: {
        ...terminal(ids[0]),
        data: { ...terminal(ids[0]).data, statementTypeId: 12_544 },
      },
      status: 200,
    },
    {
      accepted: false,
      data: {
        code: "333334",
        data: { getResultUrl: `/queries/${ids[1]}/result`, queryId: ids[0] },
        success: true,
      },
      status: 200,
    },
    {
      accepted: false,
      data: {
        data: {
          getResultUrl: `https://foreign.test/queries/${ids[0]}/result`,
          queryId: ids[0],
        },
      },
      status: 202,
    },
    { accepted: false, data: { data: {}, success: true }, status: 202 },
    {
      accepted: false,
      data: { code: "333333", data: { queryId: "opaque" }, success: true },
      status: 200,
    },
  ];

  await Promise.all(
    fixtures.map(({ accepted, data, status }) => {
      const paths: string[] = [];

      const http = HttpClient.make((request, url) =>
        Effect.sync(() => {
          paths.push(url.pathname);

          if (url.pathname === loginPath) {
            return login(request);
          }

          if (url.pathname === logoutPath) {
            return json(request, { success: true });
          }

          assert.equal(url.pathname, submitPath);

          return json(request, data, status);
        })
      );

      return Effect.runPromise(
        Effect.gen(function* attempt() {
          const transport = yield* makeSessionTransport(config);

          if (accepted) {
            assert.equal(yield* transport.submitAsync("SELECT 1"), ids[0]);
          } else {
            const error = yield* Effect.flip(transport.submitAsync("SELECT 1"));
            assert.equal(error.operation, "submit");
            assert.equal(error.kind, "protocol");
            assert.ok(error.requestId);
          }
        }).pipe(
          Effect.scoped,
          Effect.provideService(HttpClient.HttpClient, http),
          Effect.tap(() =>
            Effect.sync(() =>
              assert.deepEqual(
                paths,
                accepted
                  ? [loginPath, submitPath, logoutPath]
                  : [loginPath, submitPath]
              )
            )
          )
        )
      );
    })
  );
});

test("close during an outstanding acknowledgement leaves the remote session in place", async () => {
  const paths: string[] = [];
  await Effect.runPromise(
    Effect.gen(function* closeDuringHandoff() {
      const dispatched = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* respond() {
          paths.push(url.pathname);

          if (url.pathname === loginPath) {
            return login(request);
          }

          assert.equal(url.pathname, submitPath);
          yield* Deferred.succeed(dispatched, true);
          yield* Deferred.await(release);

          return json(request, {
            code: "333334",
            data: { queryId: ids[0] },
            success: true,
          });
        })
      );

      yield* Effect.gen(function* handoff() {
        const transport = yield* makeSessionTransport(config);

        const submitted = yield* Effect.forkChild(
          transport.submitAsync("SELECT 1")
        );

        yield* Deferred.await(dispatched);
        yield* transport.close;
        yield* Deferred.succeed(release, true);
        assert.equal(yield* Fiber.join(submitted), ids[0]);
        assert.equal(yield* transport.reusable, false);
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );
    })
  );
  assert.deepEqual(paths, [loginPath, submitPath]);
});

test("a dropped acknowledgement leaves the remote session in place and blocks transaction entry", async () => {
  const paths: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return login(request);
      }

      assert.equal(url.pathname, submitPath);

      const stream = new ReadableStream({
        start(controller) {
          controller.error(new Error("private wire diagnostic"));
        },
      });

      return HttpClientResponse.fromWeb(request, new Response(stream));
    })
  );

  await Effect.runPromise(
    Effect.gen(function* droppedAck() {
      const transport = yield* makeSessionTransport(config);

      const failure = yield* Effect.flip(
        transport.submitAsync("INSERT INTO T VALUES (1)")
      );

      assert.equal(failure.operation, "submit");
      assert.equal(failure.kind, "transport");
      assert.equal(failure.acknowledgementUnknown, true);
      assert.equal(failure.queryOutcomeUnknown, undefined);
      assert.ok(failure.requestId);
      assert.ok(!JSON.stringify(failure).includes("private wire diagnostic"));
      assert.equal(yield* transport.reusable, false);

      const reserved = yield* transport.reservation;
      assert.ok(reserved.beginTransaction);
      const txError = yield* Effect.flip(reserved.beginTransaction);
      assert.equal(txError.operation, "transaction");
      assert.equal(txError.kind, "protocol");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.deepEqual(paths, [loginPath, submitPath]);
});

test("only acknowledged pre-handoff cancellation permits subsequent server logout", async () => {
  await Promise.all(
    [false, true].map((abortAccepted) =>
      Effect.runPromise(
        Effect.gen(function* cancelBeforeAck() {
          const dispatched = yield* Deferred.make<string>();
          const paths: string[] = [];

          const http = HttpClient.make((request, url) =>
            Effect.gen(function* respond() {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return login(request);
              }

              if (url.pathname === submitPath) {
                const requestId = url.searchParams.get("requestId");
                assert.ok(requestId);
                yield* Deferred.succeed(dispatched, requestId);

                return yield* Effect.never;
              }

              if (url.pathname === abortPath) {
                assert.deepEqual(readBody(request), {
                  requestId: yield* Deferred.await(dispatched),
                });

                return json(request, { success: abortAccepted });
              }

              assert.equal(url.pathname, logoutPath);

              return json(request, { success: true });
            })
          );

          yield* Effect.gen(function* localAbort() {
            const transport = yield* makeSessionTransport(config);

            const pending = yield* Effect.forkChild(
              transport.submitAsync("SELECT 1")
            );

            yield* Deferred.await(dispatched);
            yield* Fiber.interrupt(pending);
            assert.equal(yield* transport.reusable, false);
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );
          const expected: string[] = [loginPath, submitPath, abortPath];

          if (abortAccepted) {
            expected.push(logoutPath);
          }

          assert.deepEqual(paths, expected);
        })
      )
    )
  );
});

test("a confirmed SQL compilation rejection leaves the physical session usable", async () => {
  const paths: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return login(request);
      }

      if (url.pathname === logoutPath) {
        return json(request, { success: true });
      }

      assert.equal(url.pathname, submitPath);

      return json(request, {
        code: "001003",
        data: { queryId: ids[0], sqlState: "42000" },
        success: false,
      });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* compileFailure() {
      const transport = yield* makeSessionTransport(config);

      const failure = yield* Effect.flip(
        transport.submitAsync("SELECT INVALID SQL")
      );

      assert.equal(failure.operation, "submit");
      assert.equal(failure.kind, "statement");
      assert.equal(failure.queryId, ids[0]);
      assert.equal(failure.sqlState, "42000");
      // The original owner can keep working, but absent statement metadata
      // cannot prove that another borrower should inherit the session.
      assert.equal(yield* transport.reusable, false);
      const reserved = yield* transport.reservation;
      assert.ok(reserved.beginTransaction);
      yield* reserved.beginTransaction;
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.deepEqual(paths, [loginPath, submitPath, logoutPath]);
});
