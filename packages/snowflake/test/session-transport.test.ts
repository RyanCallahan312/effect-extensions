import assert from "node:assert/strict";
import { test } from "node:test";
import { gzipSync } from "node:zlib";

import { Clock, Deferred, Effect, Fiber, Logger, Redacted } from "effect";
import type { Schema } from "effect";
import { FetchHttpClient, HttpClient, HttpClientResponse } from "effect/http";
import type { HttpClientRequest } from "effect/http";
import { TestClock } from "effect/testing";

import { maxArrowBytes } from "../src/internal/arrow.ts";
import {
  makeSessionTransport,
  SessionError,
} from "../src/internal/session-transport.ts";
import type {
  SessionResult,
  SessionTransportOptions,
} from "../src/internal/session-transport.ts";
import { driverVersion } from "../src/internal/version.ts";
import { CurrentQueryTag } from "../src/session.ts";

const options = {
  account: "example",
  auth: { token: Redacted.make("private-oauth"), type: "OAUTH" },
  database: "TEST_DATABASE",
  host: "example.region.snowflakecomputing.com:443",
  role: "TEST_ROLE",
  schema: "TEST_SCHEMA",
  username: "private-user",
  warehouse: "TEST_WAREHOUSE",
} as const satisfies SessionTransportOptions;

const loginPath = "/session/v1/login-request";
const queryPath = "/queries/v1/query-request";
const logoutPath = "/session";
const sessionToken = "private-session-token";
const login = { data: { token: sessionToken }, success: true };

const columns = [{ name: "NAME", type: "text" }];

const inline = {
  queryId: "test-query",
  queryResultFormat: "arrow",
  rowsetBase64: "AQI=",
  rowtype: columns,
  statementTypeId: 4096,
  total: 1,
};

const arrow = (result: SessionResult) => {
  assert.equal(result.format, "arrow");

  return result;
};

const storageUrl =
  "https://bucket.storage.test/result?scope=private%2fkey&signature=private%20x~y&flag";

const json = (
  request: HttpClientRequest.HttpClientRequest,
  data: Schema.Json,
  status = 200
) => HttpClientResponse.fromWeb(request, Response.json(data, { status }));

const body = (request: HttpClientRequest.HttpClientRequest) => {
  assert.ok("body" in request.body && request.body.body instanceof Uint8Array);

  return JSON.parse(new TextDecoder().decode(request.body.body));
};

const chunkSessionHttp = (data: Schema.Json) =>
  HttpClient.make((request, url) => {
    if (url.pathname === loginPath) {
      return Effect.succeed(json(request, login));
    }

    if (url.pathname === logoutPath) {
      return Effect.succeed(json(request, { success: true }));
    }

    assert.equal(url.pathname, queryPath);
    assert.equal(
      request.headers.authorization,
      `Snowflake Token="${sessionToken}"`
    );

    return Effect.succeed(json(request, { data, success: true }));
  });

test("describes metadata with ordered duplicate names and bound inputs through renewal and polling", async () => {
  const renewPath = "/session/token-request";
  const statusPath = "/queries/test-query/result";
  const submitted: { body: ReturnType<typeof body>; url: string }[] = [];
  const paths: string[] = [];

  const rowtype = [
    { name: "mixed Case", nullable: true, type: "text" },
    { name: "mixed Case", precision: 38, scale: 6, type: "fixed" },
  ];

  const bindings = { 1: { type: "FIXED", value: "4" } } as const;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return json(request, {
          data: { masterToken: "master", token: sessionToken },
          success: true,
        });
      }

      if (url.pathname === renewPath) {
        return json(request, {
          data: { masterToken: "next-master", sessionToken: "next-session" },
          success: true,
        });
      }

      if (url.pathname === statusPath) {
        assert.equal(request.method, "GET");
        assert.equal(request.body._tag, "Empty");

        return json(request, {
          data: {
            numberOfBinds: 1,
            queryId: inline.queryId,
            queryResultFormat: "arrow",
            returned: 0,
            rowsetBase64: "",
            rowtype,
            total: 0,
          },
          success: true,
        });
      }

      if (url.pathname === logoutPath) {
        return json(request, { success: true });
      }

      assert.equal(url.pathname, queryPath);
      const sent = body(request);
      assert.equal(sent.describeOnly, true);
      submitted.push({ body: sent, url: url.href });

      if (submitted.length === 1) {
        return json(request, { code: "390112", success: false });
      }

      assert.equal(
        request.headers.authorization,
        'Snowflake Token="next-session"'
      );

      if (submitted.length === 2) {
        return json(request, { data: { queryId: inline.queryId } }, 202);
      }

      const command = {
        queryId: "ddl-description",
        queryResultFormat: "json",
        rowset: [],
        rowtype: [],
        statementTypeId: 24_576,
      };

      return json(request, {
        data:
          submitted.length === 3
            ? { ...command, numberOfBinds: 0 }
            : { ...command, finalSchemaName: "DIFFERENT" },
        success: true,
      });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* describe() {
      const session = yield* makeSessionTransport(options);

      const metadata = yield* session
        .describe("SELECT ? AS VALUE", bindings)
        .pipe(Effect.provideService(CurrentQueryTag, "metadata-probe"));

      assert.deepEqual(metadata, {
        columns: rowtype,
        numberOfBinds: 1,
        queryId: inline.queryId,
      });
      assert.ok(Object.isFrozen(metadata) && Object.isFrozen(metadata.columns));
      assert.ok(metadata.columns.every(Object.isFrozen));

      const ddl = yield* session.describe("CREATE TEMP TABLE T (ID INT)");
      assert.deepEqual(ddl, {
        columns: [],
        numberOfBinds: 0,
        queryId: "ddl-description",
      });
      assert.equal(yield* session.reusable, true);
      const drift = yield* session.describe("CREATE TEMP TABLE U (ID INT)");
      assert.deepEqual(drift, { columns: [], queryId: "ddl-description" });
      assert.equal(yield* session.reusable, false);
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(submitted[0], submitted[1]);
  assert.equal(submitted[0]?.body.sqlText, "SELECT ? AS VALUE");
  assert.deepEqual(submitted[0]?.body.bindings, bindings);
  assert.deepEqual(submitted[0]?.body.parameters, {
    MULTI_STATEMENT_COUNT: 1,
    QUERY_TAG: "metadata-probe",
  });
  assert.deepEqual(paths, [
    loginPath,
    queryPath,
    renewPath,
    queryPath,
    statusPath,
    queryPath,
    queryPath,
    logoutPath,
  ]);
});

test("rejects malformed or row-bearing descriptions before decoding or downloading anything", async () => {
  const sample = { queryId: "description", rowtype: columns };

  const invalid = [
    { queryId: "description" },
    { ...sample, queryId: "unsafe/id" },
    { ...sample, rowset: [["private-result"]] },
    { ...sample, rowsetBase64: "AQI=" },
    { ...sample, chunks: [{ rowCount: 1, url: storageUrl }] },
    { ...sample, resultIds: "unexpected-result" },
    { ...sample, returned: 1 },
    { ...sample, total: 1 },
    { ...sample, numberOfBinds: -1 },
    { ...sample, numberOfBinds: 1.5 },
    { ...sample, numberOfBinds: Number.MAX_SAFE_INTEGER + 1 },
    { ...sample, numberOfBinds: "1" },
  ];

  await Effect.runPromise(
    Effect.forEach(
      invalid,
      (data) =>
        Effect.gen(function* rejectPayload() {
          const paths: string[] = [];

          const http = HttpClient.make((request, url) =>
            Effect.sync(() => {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === logoutPath) {
                return json(request, { success: true });
              }

              assert.equal(url.pathname, queryPath);
              assert.equal(body(request).describeOnly, true);

              return json(request, { data, success: true });
            })
          );

          yield* Effect.gen(function* failDescription() {
            const session = yield* makeSessionTransport(options);

            const error = yield* Effect.flip(
              session.describe("SELECT 'private SQL'")
            );

            assert.equal(error.kind, "protocol");
            assert.equal(error.operation, "describe");
            assert.match(error.requestId ?? "", /^[a-f0-9-]{36}$/u);
            assert.equal(
              error.queryId,
              data.queryId === "description" ? "description" : undefined
            );
            assert.doesNotMatch(
              JSON.stringify(error),
              /private-|private SQL|storage.test/u
            );
            assert.equal(yield* session.reusable, false);
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );
          assert.deepEqual(paths, [loginPath, queryPath, logoutPath]);
        }),
      { discard: true }
    )
  );
});

test("a timed-out description aborts its validated query ID without submitting plain SQL", async () => {
  const status = "/queries/test-query/result";
  const abort = "/queries/test-query/abort-request";

  await Effect.runPromise(
    Effect.gen(function* verifyDescribeCancellation() {
      const reading = yield* Deferred.make<AbortSignal>();
      const paths: string[] = [];
      let requestId: string | null = null;

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* respond() {
          paths.push(url.pathname);

          if (url.pathname === loginPath) {
            return json(request, login);
          }

          if (url.pathname === queryPath) {
            assert.equal(body(request).describeOnly, true);
            requestId = url.searchParams.get("requestId");

            return json(request, { data: { queryId: inline.queryId } }, 202);
          }

          if (url.pathname === status) {
            yield* Deferred.succeed(reading, signal);

            return yield* Effect.never;
          }

          assert.ok(url.pathname === abort || url.pathname === logoutPath);
          assert.equal(request.body._tag, "Empty");

          return json(request, { success: true });
        })
      );

      yield* Effect.gen(function* timedDescription() {
        const session = yield* makeSessionTransport({
          ...options,
          queryTimeout: "1 second",
        });

        const running = yield* Effect.forkChild(
          session.describe("SELECT N FROM T")
        );

        const signal = yield* Deferred.await(reading);
        yield* TestClock.adjust("1 second");
        const error = yield* Effect.flip(Fiber.join(running));
        assert.equal(error.operation, "describe");
        assert.equal(error.timedOut, true);
        assert.equal(error.queryId, inline.queryId);
        assert.equal(error.requestId, requestId);
        assert.equal(signal.aborted, true);
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );

      assert.deepEqual(paths, [
        loginPath,
        queryPath,
        status,
        abort,
        logoutPath,
      ]);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("scopes connector query tags to concurrent and nested fibers without changing login or replaying their SQL", async () => {
  const tokenPath = "/session/token-request";
  const statusPath = "/queries/test-query/result";

  await Effect.runPromise(
    Effect.gen(function* verifyQueryTags() {
      const polling = yield* Deferred.make<boolean>();
      const finishPoll = yield* Deferred.make<boolean>();
      const submitted: { data: ReturnType<typeof body>; url: string }[] = [];
      const paths: string[] = [];

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* respond() {
          paths.push(url.pathname);

          if (url.pathname === loginPath) {
            assert.equal(
              body(request).data.SESSION_PARAMETERS.QUERY_TAG,
              "login-default"
            );

            return json(request, {
              data: { masterToken: "master", token: sessionToken },
              success: true,
            });
          }

          if (url.pathname === tokenPath) {
            return json(request, {
              data: { masterToken: "rotated-master", sessionToken: "rotated" },
              success: true,
            });
          }

          if (url.pathname === statusPath) {
            assert.equal(request.method, "GET");
            assert.equal(request.body._tag, "Empty");
            assert.equal(url.search, "");
            yield* Deferred.succeed(polling, true);
            yield* Deferred.await(finishPoll);

            return json(request, { data: inline, success: true });
          }

          if (url.pathname === logoutPath) {
            return json(request, { success: true });
          }

          assert.equal(url.pathname, queryPath);
          const data = body(request);
          submitted.push({ data, url: url.href });

          if (submitted.length === 1) {
            return json(request, { code: "390112", success: false });
          }

          assert.equal(
            request.headers.authorization,
            'Snowflake Token="rotated"'
          );

          if (submitted.length === 2) {
            return json(request, { data: { queryId: inline.queryId } }, 202);
          }

          return json(request, { data: inline, success: true });
        })
      );

      yield* Effect.gen(function* queueTaggedQueries() {
        const session = yield* makeSessionTransport({
          ...options,
          parameters: { QUERY_TAG: "login-default" },
        });

        const first = yield* Effect.forkChild(
          session
            .query("select 'first'")
            .pipe(Effect.provideService(CurrentQueryTag, "tag first"))
        );

        yield* Deferred.await(polling);

        const second = yield* Effect.forkChild(
          session
            .query("select 'second'")
            .pipe(Effect.provideService(CurrentQueryTag, "tag second")),
          { startImmediately: true }
        );

        assert.equal(submitted.length, 2);
        yield* Deferred.succeed(finishPoll, true);
        yield* Fiber.join(first);
        yield* Fiber.join(second);

        yield* Effect.gen(function* nested() {
          yield* session
            .query("select 'empty'")
            .pipe(Effect.provideService(CurrentQueryTag, ""));
          yield* session.query("select 'outer'");
        }).pipe(Effect.provideService(CurrentQueryTag, "outer"));

        const malformedTag = JSON.parse('{"private-tag":"hidden"}');

        const failure = yield* session
          .query("select 'invalid'")
          .pipe(
            Effect.provideService(CurrentQueryTag, malformedTag),
            Effect.flip
          );

        assert.equal(failure.kind, "configuration");
        assert.equal(failure.operation, "configure");
        assert.equal(failure.requestId, undefined);
        assert.doesNotMatch(JSON.stringify(failure), /private-tag|hidden/u);
        yield* session.query("select 'untagged'");
      }).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );

      assert.deepEqual(submitted[0], submitted[1]);
      assert.deepEqual(
        submitted.map(({ data }) => [
          data.sqlText,
          data.parameters,
          data.sequenceId,
        ]),
        [
          [
            "select 'first'",
            { MULTI_STATEMENT_COUNT: 1, QUERY_TAG: "tag first" },
            1,
          ],
          [
            "select 'first'",
            { MULTI_STATEMENT_COUNT: 1, QUERY_TAG: "tag first" },
            1,
          ],
          [
            "select 'second'",
            { MULTI_STATEMENT_COUNT: 1, QUERY_TAG: "tag second" },
            2,
          ],
          ["select 'empty'", { MULTI_STATEMENT_COUNT: 1, QUERY_TAG: "" }, 3],
          [
            "select 'outer'",
            { MULTI_STATEMENT_COUNT: 1, QUERY_TAG: "outer" },
            4,
          ],
          ["select 'untagged'", { MULTI_STATEMENT_COUNT: 1 }, 5],
        ]
      );
      assert.deepEqual(paths, [
        loginPath,
        queryPath,
        tokenPath,
        queryPath,
        statusPath,
        queryPath,
        queryPath,
        queryPath,
        queryPath,
        logoutPath,
      ]);
    }).pipe(Effect.timeout("2 seconds"))
  );
});

test("logs in with scoped OAuth, binds query values and logs out with only the session token", async () => {
  const paths: string[] = [];
  const requestIds: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      assert.equal(url.origin, "https://example.region.snowflakecomputing.com");
      assert.equal(request.method, "POST");
      assert.equal(request.headers.accept, "application/snowflake");
      paths.push(url.pathname);
      requestIds.push(url.searchParams.get("requestId") ?? "");

      if (url.pathname === loginPath) {
        assert.equal(request.headers.authorization, undefined);
        assert.equal(request.headers.client_app_id, "effect-snowflake");
        assert.equal(request.headers.client_app_version, driverVersion);
        assert.equal(url.searchParams.get("databaseName"), "TEST_DATABASE");
        assert.equal(url.searchParams.get("schemaName"), "TEST_SCHEMA");
        assert.equal(url.searchParams.get("roleName"), "TEST_ROLE");
        assert.equal(url.searchParams.get("warehouse"), "TEST_WAREHOUSE");
        assert.deepEqual(body(request), {
          data: {
            ACCOUNT_NAME: "example",
            AUTHENTICATOR: "OAUTH",
            CLIENT_APP_ID: "effect-snowflake",
            CLIENT_APP_VERSION: driverVersion,
            LOGIN_NAME: "private-user",
            SESSION_PARAMETERS: {
              CLIENT_TELEMETRY_ENABLED: false,
              PYTHON_CONNECTOR_QUERY_RESULT_FORMAT: "ARROW",
            },
            TOKEN: "private-oauth",
          },
        });

        return json(request, login);
      }

      assert.equal(
        request.headers.authorization,
        `Snowflake Token="${sessionToken}"`
      );

      if (url.pathname === queryPath) {
        const { querySubmissionTime, ...query } = body(request);
        assert.ok(Number.isSafeInteger(querySubmissionTime));
        assert.deepEqual(query, {
          asyncExec: false,
          bindings: { 1: { type: "TEXT", value: "private-bound-value" } },
          parameters: { MULTI_STATEMENT_COUNT: 1 },
          sequenceId: 1,
          sqlText: "select ?",
        });

        return json(request, { data: inline, success: true });
      }

      assert.equal(url.pathname, logoutPath);
      assert.equal(url.searchParams.get("delete"), "true");

      return json(request, { success: true });
    })
  );

  const result = await Effect.runPromise(
    Effect.gen(function* getInlineResult() {
      const session = yield* makeSessionTransport(options);

      return yield* session.query("select ?", {
        1: { type: "TEXT", value: "private-bound-value" },
      });
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(result, {
    bytes: Uint8Array.of(1, 2),
    columns,
    format: "arrow",
    queryId: "test-query",
    statementTypeId: 4096,
    total: 1,
  });
  assert.deepEqual(paths, [loginPath, queryPath, logoutPath]);
  assert.equal(new Set(requestIds).size, 3);
  assert.ok(requestIds.every((id) => /^[a-f\d-]{36}$/u.test(id)));
});

test("normalizes Snowflake session parameters and sends them as scalar login values", async () => {
  let loginRequests = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      if (url.pathname === loginPath) {
        loginRequests += 1;
        assert.deepEqual(body(request).data.SESSION_PARAMETERS, {
          CLIENT_TELEMETRY_ENABLED: false,
          PYTHON_CONNECTOR_QUERY_RESULT_FORMAT: "ARROW",
          QUERY_TAG: "benchmark",
          STATEMENT_TIMEOUT_IN_SECONDS: 60,
          USE_CACHED_RESULT: false,
        });

        return json(request, login);
      }

      assert.equal(url.pathname, logoutPath);

      return json(request, { success: true });
    })
  );

  await Effect.runPromise(
    makeSessionTransport({
      ...options,
      parameters: {
        Query_Tag: "benchmark",
        statement_timeout_in_seconds: 60,
        use_cached_result: false,
      },
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
  assert.equal(loginRequests, 1);
});

test("rejects malformed, duplicate or driver-owned session parameters before login", async () => {
  const http = HttpClient.make(() => Effect.die("unexpected request"));
  let accessorRead = false;

  const cases = [
    null,
    [],
    new Date(),
    { "private-invalid-name": true },
    { QUERY_TAG: "second", query_tag: "private-value" },
    { query_tag: { value: "private-value" } },
    { statement_timeout_in_seconds: Number.POSITIVE_INFINITY },
    { statement_timeout_in_seconds: Number.NaN },
    { statement_timeout_in_seconds: Number.MAX_SAFE_INTEGER + 1 },
    { multi_statement_count: 2 },
    { python_connector_query_result_format: "JSON" },
    { go_query_result_format: "JSON" },
    { client_telemetry_enabled: true },
    { client_out_of_band_telemetry_enabled: true },
    { client_session_keep_alive: true },
    { [Symbol("private-name")]: "private-value" },
    {
      get query_tag() {
        accessorRead = true;

        return "private-value";
      },
    },
  ];

  const failures = await Effect.runPromise(
    Effect.forEach((parameters: (typeof cases)[number]) => {
      const config = { ...options };
      Reflect.set(config, "parameters", parameters);

      return Effect.flip(makeSessionTransport(config)).pipe(
        Effect.scoped,
        Effect.provideService(HttpClient.HttpClient, http)
      );
    })(cases)
  );

  assert.equal(accessorRead, false);

  for (const failure of failures) {
    assert.equal(failure.kind, "configuration");
    assert.equal(failure.operation, "configure");
    assert.doesNotMatch(JSON.stringify(failure), /private/u);
  }
});

test("uses a key pair provider once and runs queries sequentially with distinct sequence IDs", async () => {
  const sequences: number[] = [];
  let acquisitions = 0;

  const result = await Effect.runPromise(
    Effect.gen(function* checkSequences() {
      const firstStarted = yield* Deferred.make<boolean>();
      const finishFirst = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* respond() {
          if (url.pathname === loginPath) {
            assert.equal(body(request).data.AUTHENTICATOR, "SNOWFLAKE_JWT");
            assert.equal(body(request).data.TOKEN, "private-jwt");

            return json(request, login);
          }

          if (url.pathname === logoutPath) {
            return json(request, { success: true });
          }

          const { sequenceId } = body(request);
          sequences.push(sequenceId);

          if (sequenceId === 1) {
            yield* Deferred.succeed(firstStarted, true);
            yield* Deferred.await(finishFirst);
          }

          return json(request, {
            data: { ...inline, rowsetBase64: "", total: 0 },
            success: true,
          });
        })
      );

      const session = yield* makeSessionTransport({
        ...options,
        auth: {
          token: Effect.sync(() => {
            acquisitions += 1;

            return Redacted.make("private-jwt");
          }),
          type: "SNOWFLAKE_JWT",
        },
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      const first = yield* Effect.forkChild(session.query("select 1"));
      yield* Deferred.await(firstStarted);

      const second = yield* Effect.forkChild(session.query("select 2"), {
        startImmediately: true,
      });

      assert.deepEqual(sequences, [1]);
      yield* Deferred.succeed(finishFirst, true);

      return [yield* Fiber.join(first), yield* Fiber.join(second)];
    }).pipe(Effect.scoped, Effect.timeout("2 seconds"))
  );

  assert.deepEqual(sequences, [1, 2]);
  assert.equal(acquisitions, 1);
  const [first] = result;
  assert.ok(first);
  assert.equal(arrow(first).bytes.byteLength, 0);
  assert.deepEqual(first.columns, columns);
  assert.equal(arrow(first).total, 0);
});

test("rejects malformed pending status, JSON and malformed Arrow without retrying SQL", async () => {
  const cases = [
    {
      code: "333333",
      data: { getResultUrl: "https://private-poll.test/" },
      kind: "protocol",
    },
    {
      data: { ...inline, rowsetBase64: "private-invalid-ipc?" },
      kind: "protocol",
      reusable: true,
    },
    { data: { ...inline, rowsetBase64: "" }, kind: "protocol", reusable: true },
    {
      data: { ...inline, rowsetBase64: "", rowtype: null, total: 0 },
      kind: "protocol",
      reusable: true,
    },
  ];

  await Effect.runPromise(
    Effect.forEach(
      cases,
      ({ kind, reusable, ...payload }) =>
        Effect.gen(function* invalidQuery() {
          const paths: string[] = [];

          const http = HttpClient.make((request, url) =>
            Effect.sync(() => {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === logoutPath) {
                return json(request, { success: true });
              }

              return json(request, {
                ...(paths.filter((path) => path === queryPath).length === 1
                  ? payload
                  : { data: inline }),
                success: true,
              });
            })
          );

          const error = yield* Effect.gen(function* queryTwice() {
            const session = yield* makeSessionTransport(options);
            const failure = yield* Effect.flip(session.query("select 1"));

            if (reusable) {
              const result = yield* session.query("select 2");
              assert.equal(result.queryId, inline.queryId);
            } else {
              const closed = yield* Effect.flip(session.query("select 2"));
              assert.match(closed.message, /closed/u);
            }

            return failure;
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );

          assert.equal(error.kind, kind);
          assert.doesNotMatch(JSON.stringify(error), /private/u);
          assert.deepEqual(
            paths,
            reusable
              ? [loginPath, queryPath, queryPath, logoutPath]
              : [loginPath, queryPath, logoutPath]
          );
        }),
      { discard: true }
    )
  );
});

test("downloads Arrow lazily without forwarding session auth or ambient request credentials", async () => {
  const seen: string[] = [];
  const payload = Uint8Array.of(1, 2, 3, 4);

  const fetch: typeof globalThis.fetch = (input, init) => {
    const url = String(input);
    seen.push(url);
    assert.equal(url, storageUrl);
    assert.equal(init?.method, "GET");
    assert.equal(init?.credentials, "omit");
    assert.equal(init?.redirect, "manual");
    assert.equal(init?.referrerPolicy, "no-referrer");
    assert.deepEqual(
      [...new Headers(init?.headers)],
      [
        ["x-amz-server-side-encryption-customer-algorithm", "AES256"],
        ["x-amz-server-side-encryption-customer-key", "private-sse-key"],
      ]
    );

    // Simulate both untagged gzip and gzip already decoded by native Fetch.
    return Promise.resolve(
      seen.length === 1
        ? new Response(new Uint8Array(gzipSync(payload)))
        : new Response(payload, { headers: { "content-encoding": "gzip" } })
    );
  };

  const http = chunkSessionHttp({
    ...inline,
    chunks: [
      {
        compressedSize: 80,
        rowCount: 2,
        uncompressedSize: 96,
        url: storageUrl,
      },
    ],
    qrmk: "private-sse-key",
    rowsetBase64: "",
    total: 2,
  });

  const result = await Effect.runPromise(
    Effect.gen(function* submitChunkedQuery() {
      const session = yield* makeSessionTransport(options);

      return yield* session.query("select 1");
    }).pipe(
      Effect.scoped,
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.provideService(FetchHttpClient.RequestInit, {
        credentials: "include",
        headers: {
          authorization: "private-access-token",
          cookie: "private-cookie",
        },
      })
    )
  );

  const chunk = arrow(result).chunks?.[0];
  assert.ok(chunk);
  assert.equal(arrow(result).bytes.length, 0);
  assert.equal(arrow(result).total, 2);
  assert.equal(chunk.rowCount, 2);
  assert.equal(chunk.compressedSize, 80);
  assert.equal(chunk.uncompressedSize, 96);
  assert.deepEqual(seen, []);
  assert.doesNotMatch(JSON.stringify(result), /private/u);

  assert.deepEqual(await Effect.runPromise(chunk.download), payload);
  assert.deepEqual(await Effect.runPromise(chunk.download), payload);
  assert.equal(seen.length, 2);
});

test("rejects unsafe destinations, forbidden headers and malformed counts before download", async () => {
  const chunk = { rowCount: 1, url: storageUrl };

  const cases = [
    { chunks: [{ ...chunk, url: "http://bucket.storage.test/private" }] },
    {
      chunks: [
        { ...chunk, url: "https://private-user@bucket.storage.test/result" },
      ],
    },
    { chunks: [{ ...chunk, url: "https://1.2.3.4/private" }] },
    { chunks: [{ ...chunk, url: "https://127.0.0.1/private" }] },
    {
      chunks: [{ ...chunk, url: "https://bucket.storage.test/result#private" }],
    },
    {
      chunks: [
        { ...chunk, url: "https://bucket.storage.test/private\nresult" },
      ],
    },
    { chunkHeaders: { Authorization: "private-oauth" }, chunks: [chunk] },
    { chunkHeaders: { Cookie: "private-cookie" }, chunks: [chunk] },
    {
      chunkHeaders: { "x-goog-encryption-key": "private\nheader" },
      chunks: [chunk],
    },
    { chunks: [{ ...chunk, rowCount: -1 }] },
    { chunks: [{ ...chunk, rowCount: 2 }] },
    { chunks: [{ ...chunk, compressedSize: maxArrowBytes + 1 }] },
  ];

  await Effect.runPromise(
    Effect.forEach(
      cases,
      (overrides) =>
        Effect.gen(function* malformedChunk() {
          const session = yield* makeSessionTransport(options);
          const failure = yield* Effect.flip(session.query("select 1"));
          assert.equal(failure.kind, "protocol");
          assert.doesNotMatch(JSON.stringify(failure), /private/u);
        }).pipe(
          Effect.scoped,
          Effect.provideService(
            HttpClient.HttpClient,
            chunkSessionHttp({
              ...inline,
              rowsetBase64: "",
              ...overrides,
            })
          ),
          Effect.provideService(FetchHttpClient.Fetch, () =>
            assert.fail("unexpected GET")
          )
        ),
      { discard: true }
    )
  );
});

const jsonWithChunks = {
  chunks: [{ rowCount: 2, url: storageUrl }],
  queryId: inline.queryId,
  queryResultFormat: "json",
  rowset: [["inline"]],
  rowtype: columns,
  statementTypeId: 4096,
};

test("prepares lazy authenticated JSON chunk descriptors and returns unwrapped storage bytes", async () => {
  const wire = '["snow"],[null]';
  const bytes = new TextEncoder().encode(wire);
  const zipped = Uint8Array.from(gzipSync(bytes));
  const seen: string[] = [];

  const fetch: typeof globalThis.fetch = (url, init) => {
    const headers = new Headers(init?.headers);
    assert.equal(String(url), storageUrl);
    assert.equal(init?.credentials, "omit");
    assert.equal(init?.redirect, "manual");
    assert.equal(headers.get("authorization"), null);
    assert.equal(
      headers.get("x-amz-server-side-encryption-customer-key"),
      "private-key"
    );
    seen.push(String(url));

    return Promise.resolve(new Response(zipped));
  };

  await Effect.runPromise(
    Effect.gen(function* downloadJsonFragments() {
      const session = yield* makeSessionTransport(options);
      const result = yield* session.query("select 1");
      assert.equal(result.format, "json");
      assert.deepEqual(result.rows, [["inline"]]);
      assert.equal(result.total, 3);
      assert.equal(result.queryId, inline.queryId);
      assert.deepEqual(seen, []);
      assert.doesNotMatch(JSON.stringify(result), /private/u);

      const chunk = result.chunks?.[0];
      assert.ok(chunk);
      assert.equal(chunk.rowCount, 2);
      assert.equal(chunk.compressedSize, zipped.byteLength);
      assert.equal(chunk.uncompressedSize, bytes.byteLength);
      assert.deepEqual(yield* chunk.download, bytes);
      assert.equal(seen.length, 1);
    }).pipe(
      Effect.scoped,
      Effect.provideService(
        HttpClient.HttpClient,
        chunkSessionHttp({
          ...jsonWithChunks,
          chunks: [
            {
              ...jsonWithChunks.chunks[0],
              compressedSize: zipped.byteLength,
              uncompressedSize: bytes.byteLength,
            },
          ],
          qrmk: "private-key",
        })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );
});

test("accepts a wholly remote JSON result and keeps DML affected counts separate from output counts", async () => {
  const { rowset, ...remoteOnly } = jsonWithChunks;

  const cases = [
    { data: { ...remoteOnly, total: 2 }, expectedRows: [], expectedTotal: 2 },
    {
      data: { ...jsonWithChunks, rowset, statementTypeId: 12_544, total: 99 },
      expectedRows: rowset,
      expectedTotal: 3,
    },
  ];

  await Effect.runPromise(
    Effect.forEach(
      cases,
      ({ data, expectedRows, expectedTotal }) =>
        Effect.gen(function* verifyJsonManifest() {
          const session = yield* makeSessionTransport(options);
          const result = yield* session.query("select 1");
          assert.equal(result.format, "json");
          assert.deepEqual(result.rows, expectedRows);
          assert.equal(result.total, expectedTotal);
        }).pipe(
          Effect.scoped,
          Effect.provideService(HttpClient.HttpClient, chunkSessionHttp(data)),
          Effect.provideService(FetchHttpClient.Fetch, () =>
            assert.fail("unexpected GET")
          )
        ),
      { discard: true }
    )
  );
});

test("rejects invalid JSON chunk layouts, counts and destinations before storage access", async () => {
  const cases = [
    { total: 2 },
    { total: "3" },
    { rowsetBase64: "AQI=" },
    { rowtype: [] },
    { rowset: [["bad", "width"]] },
    { rowset: ["private-invalid-row"] },
    { rowset: [[{ value: "private" }]] },
    { rowset: [[1]] },
    { rowset: [[false]] },
    {
      chunks: [
        { rowCount: Number.MAX_SAFE_INTEGER, url: storageUrl },
        { rowCount: 2, url: storageUrl },
      ],
    },
    {
      chunks: [
        { rowCount: 2, uncompressedSize: maxArrowBytes + 1, url: storageUrl },
      ],
    },
    { chunks: [{ rowCount: 2, url: "http://private.invalid/path" }] },
    { chunkHeaders: { cookie: "private-secret" } },
  ];

  await Effect.runPromise(
    Effect.forEach(
      cases,
      (overrides) =>
        Effect.gen(function* invalidJsonManifest() {
          const session = yield* makeSessionTransport(options);
          const failure = yield* Effect.flip(session.query("select 1"));
          assert.equal(failure.kind, "protocol");
          assert.equal(failure.queryId, inline.queryId);
          assert.doesNotMatch(JSON.stringify(failure), /private/u);
        }).pipe(
          Effect.scoped,
          Effect.provideService(
            HttpClient.HttpClient,
            chunkSessionHttp({
              ...jsonWithChunks,
              ...overrides,
            })
          ),
          Effect.provideService(FetchHttpClient.Fetch, () =>
            assert.fail("unexpected GET")
          )
        ),
      { discard: true }
    )
  );
});

test("only allows plaintext chunks at the configured loopback endpoint", async () => {
  const url = "http://127.0.0.1:19453/chunk";
  const local = { ...options, host: "127.0.0.1:19453" };

  const data = {
    chunks: [{ rowCount: 1, url }],
    queryId: inline.queryId,
    queryResultFormat: inline.queryResultFormat,
    rowtype: columns,
    total: 1,
  };

  const fetch: typeof globalThis.fetch = (target, init) => {
    assert.equal(String(target), url);
    assert.deepEqual([...new Headers(init?.headers)], []);

    return Promise.resolve(new Response(Uint8Array.of(11)));
  };

  const bytes = await Effect.runPromise(
    Effect.gen(function* localChunk() {
      const session = yield* makeSessionTransport(local);
      const { chunks } = arrow(yield* session.query("select 1"));
      const chunk = chunks?.[0];
      assert.ok(chunk);

      return yield* chunk.download;
    }).pipe(
      Effect.scoped,
      Effect.provideService(HttpClient.HttpClient, chunkSessionHttp(data)),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.deepEqual(bytes, Uint8Array.of(11));

  await Effect.runPromise(
    Effect.forEach(
      [
        {
          ...data,
          chunks: [{ rowCount: 1, url: "http://127.0.0.1:19454/chunk" }],
        },
        { ...data, qrmk: "private-key" },
      ],
      (result) =>
        Effect.gen(function* unsafeLoopback() {
          const session = yield* makeSessionTransport(local);
          const failure = yield* Effect.flip(session.query("select 1"));

          assert.equal(failure.kind, "protocol");
          assert.doesNotMatch(JSON.stringify(failure), /private/u);
        }).pipe(
          Effect.scoped,
          Effect.provideService(
            HttpClient.HttpClient,
            chunkSessionHttp(result)
          ),
          Effect.provideService(FetchHttpClient.Fetch, () =>
            assert.fail("unexpected GET")
          )
        ),
      { discard: true }
    )
  );
});

test("honors explicit cloud encryption headers ahead of the legacy result key", async () => {
  const expectedStorage = new URL(storageUrl).origin;

  const fetch: typeof globalThis.fetch = (_input, init) => {
    assert.equal(new URL(String(_input)).origin, expectedStorage);
    assert.deepEqual(
      [...new Headers(init?.headers)],
      [
        ["x-goog-encryption-algorithm", "AES256"],
        ["x-goog-encryption-key", "private-goog-key"],
        ["x-goog-encryption-key-sha256", "private-goog-checksum"],
      ]
    );

    return Promise.resolve(new Response(Uint8Array.of(12)));
  };

  const http = chunkSessionHttp({
    ...inline,
    chunkHeaders: {
      "X-Goog-Encryption-Algorithm": "AES256",
      "X-Goog-Encryption-Key": "private-goog-key",
      "X-Goog-Encryption-Key-Sha256": "private-goog-checksum",
    },
    chunks: [{ rowCount: 1, url: storageUrl }],
    qrmk: "private-ignored-key",
    total: 2,
  });

  const bytes = await Effect.runPromise(
    Effect.gen(function* encryptedChunk() {
      const session = yield* makeSessionTransport(options);
      const chunk = arrow(yield* session.query("select 1")).chunks?.[0];
      assert.ok(chunk);

      return yield* chunk.download;
    }).pipe(
      Effect.scoped,
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.deepEqual(bytes, Uint8Array.of(12));
});

test("cancels an interrupted Arrow download and bounds and redacts failed chunk bodies", async () => {
  const reading = Promise.withResolvers<boolean>();
  const canceled = Promise.withResolvers<boolean>();

  const stalled = new ReadableStream<Uint8Array>(
    {
      cancel() {
        canceled.resolve(true);
      },
      pull() {
        reading.resolve(true);
      },
    },
    { highWaterMark: 0 }
  );

  let calls = 0;
  const signals: AbortSignal[] = [];

  const responses = [
    new Response(stalled),
    new Response("private-oversized-data", {
      headers: { "content-length": String(maxArrowBytes + 1) },
    }),
    Response.redirect("https://private-redirect.test/"),
    new Response("private-cloud-error", { status: 403 }),
    new Response(Uint8Array.of(31, 139, 0)),
    new Response(
      new ReadableStream({
        pull(controller) {
          controller.error(
            new TypeError("private-decompression-error", {
              cause: { code: "Z_DATA_ERROR" },
            })
          );
        },
      }),
      { headers: { "content-encoding": "gzip" } }
    ),
  ];

  const fetch: typeof globalThis.fetch = (_input, init) => {
    const response = responses[calls];
    calls += 1;
    assert.ok(response);
    assert.ok(init?.signal);
    signals.push(init.signal);

    return Promise.resolve(response);
  };

  await Effect.runPromise(
    Effect.gen(function* failures() {
      const session = yield* makeSessionTransport(options);
      const { chunks } = arrow(yield* session.query("select 1"));
      const chunk = chunks?.[0];
      assert.ok(chunk);
      const running = yield* Effect.forkChild(chunk.download);
      yield* Effect.promise(() => reading.promise);
      yield* Fiber.interrupt(running);
      assert.equal(yield* Effect.promise(() => canceled.promise), true);

      const results = yield* Effect.forEach([1, 2, 3, 4, 5], () =>
        Effect.flip(chunk.download)
      );

      assert.deepEqual(
        results.map(({ kind, status }) => [kind, status]),
        [
          ["protocol", undefined],
          ["http", 302],
          ["http", 403],
          ["protocol", undefined],
          ["protocol", undefined],
        ]
      );
      assert.doesNotMatch(JSON.stringify(results), /private/u);
    }).pipe(
      Effect.scoped,
      Effect.timeout("2 seconds"),
      Effect.provideService(
        HttpClient.HttpClient,
        chunkSessionHttp({
          ...inline,
          chunks: [{ rowCount: 1, url: storageUrl }],
          total: 2,
        })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );
  assert.equal(calls, 6);
  assert.equal(signals[1]?.aborted, true);
  assert.equal(signals[3]?.aborted, true);
});

const retryableChunkHttp = () =>
  chunkSessionHttp({
    ...inline,
    chunks: [{ rowCount: 1, url: storageUrl }],
    total: 2,
  });

const getChunk = Effect.gen(function* getChunkForTest() {
  const session = yield* makeSessionTransport(options);
  const chunk = arrow(yield* session.query("select 1")).chunks?.[0];
  assert.ok(chunk);

  return chunk;
}).pipe(
  Effect.scoped,
  Effect.provideService(HttpClient.HttpClient, retryableChunkHttp())
);

test("retries transient fetch and stream failures on the same scoped GET", async () => {
  const signals: AbortSignal[] = [];

  const fetch: typeof globalThis.fetch = (url, init) => {
    assert.equal(String(url), storageUrl);
    assert.equal(init?.method, "GET");
    assert.ok(init.signal);
    assert.ok(signals.every((signal) => signal.aborted));
    signals.push(init.signal);

    if (signals.length === 1) {
      return Promise.reject(new Error("private-transient-network-error"));
    }

    if (signals.length === 2) {
      return Promise.resolve(
        new Response(
          new ReadableStream({
            pull(controller) {
              controller.error(new Error("private-transient-body-error"));
            },
          })
        )
      );
    }

    return Promise.resolve(new Response(Uint8Array.of(17)));
  };

  await Effect.runPromise(
    Effect.gen(function* transientReads() {
      const chunk = yield* getChunk;

      const running = yield* Effect.forkChild(chunk.download, {
        startImmediately: true,
      });

      yield* TestClock.adjust("249 millis");
      assert.equal(signals.length, 1);
      yield* TestClock.adjust("1 millis");
      assert.equal(signals.length, 2);
      yield* TestClock.adjust("499 millis");
      assert.equal(signals.length, 2);
      yield* TestClock.adjust("1 millis");
      assert.deepEqual(yield* Fiber.join(running), Uint8Array.of(17));
      assert.equal(signals.length, 3);
      assert.ok(signals.every((signal) => signal.aborted));
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.provide(TestClock.layer())
    )
  );
});

test("honors delta and date Retry-After before repeating the chunk GET", async () => {
  await Effect.runPromise(
    Effect.gen(function* retryAfterReads() {
      const now = yield* Clock.currentTimeMillis;

      const responses = [
        new Response("private-429", {
          headers: { "retry-after": "2" },
          status: 429,
        }),
        new Response("private-503", {
          headers: { "retry-after": new Date(now + 6000).toUTCString() },
          status: 503,
        }),
        new Response(Uint8Array.of(18)),
      ];

      const signals: AbortSignal[] = [];

      const fetch: typeof globalThis.fetch = (url, init) => {
        assert.equal(String(url), storageUrl);
        assert.ok(init?.signal);
        assert.ok(signals.every((signal) => signal.aborted));
        const response = responses[signals.length];
        assert.ok(response);
        signals.push(init.signal);

        return Promise.resolve(response);
      };

      const chunk = yield* getChunk.pipe(
        Effect.provideService(FetchHttpClient.Fetch, fetch)
      );

      const running = yield* Effect.forkChild(chunk.download, {
        startImmediately: true,
      });

      yield* TestClock.adjust("1999 millis");
      assert.equal(signals.length, 1);
      yield* TestClock.adjust("1 millis");
      assert.equal(signals.length, 2);
      yield* TestClock.adjust("3999 millis");
      assert.equal(signals.length, 2);
      yield* TestClock.adjust("1 millis");
      assert.deepEqual(yield* Fiber.join(running), Uint8Array.of(18));
      assert.equal(signals.length, 3);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("a Retry-After beyond the overall deadline fails without another GET", async () => {
  const signals: AbortSignal[] = [];

  const fetch: typeof globalThis.fetch = (_url, init) => {
    assert.ok(init?.signal);
    signals.push(init.signal);

    return Promise.resolve(
      new Response("private-rate-limit", {
        headers: { "retry-after": "6000" },
        status: 429,
      })
    );
  };

  await Effect.runPromise(
    Effect.gen(function* deadline() {
      const chunk = yield* getChunk;

      const running = yield* Effect.forkChild(Effect.flip(chunk.download), {
        startImmediately: true,
      });

      yield* TestClock.adjust("59999 millis");
      assert.equal(signals.length, 1);
      assert.equal(signals[0]?.aborted, true);
      yield* TestClock.adjust("1 millis");
      const failure = yield* Fiber.join(running);
      assert.equal(failure.kind, "transport");
      assert.match(failure.message, /timed out/u);
      assert.doesNotMatch(JSON.stringify(failure), /private/u);
      assert.equal(signals.length, 1);
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.provide(TestClock.layer())
    )
  );
});

test("bounds retries and interruption during backoff leaves the chunk idle", async () => {
  const reads: AbortSignal[] = [];

  const fetch: typeof globalThis.fetch = (_url, init) => {
    assert.ok(init?.signal);
    reads.push(init.signal);

    return Promise.resolve(
      new Response("private-storage-error", { status: 502 })
    );
  };

  await Effect.runPromise(
    Effect.gen(function* retryLimit() {
      const { download } = yield* getChunk;

      const bounded = yield* Effect.forkChild(Effect.flip(download), {
        startImmediately: true,
      });

      yield* TestClock.adjust("2 seconds");
      const error = yield* Fiber.join(bounded);
      assert.equal(error.status, 502);
      assert.equal(reads.length, 3);

      const interrupted = yield* Effect.forkChild(download, {
        startImmediately: true,
      });

      yield* TestClock.adjust("249 millis");
      assert.equal(reads.length, 4);
      yield* Fiber.interrupt(interrupted);
      yield* TestClock.adjust("2 seconds");
      assert.equal(reads.length, 4);
      assert.ok(reads.every((signal) => signal.aborted));
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.provide(TestClock.layer())
    )
  );
});

test("keeps the serial session after a confirmed SQL compilation failure", async () => {
  const sequences: number[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      if (url.pathname === loginPath) {
        return json(request, login);
      }

      if (url.pathname === logoutPath) {
        return json(request, { success: true });
      }

      const { sequenceId } = body(request);
      sequences.push(sequenceId);

      return json(
        request,
        sequenceId === 1
          ? {
              code: "001003",
              data: { sqlState: "42000" },
              message: "private compilation error",
              success: false,
            }
          : { data: inline, success: true }
      );
    })
  );

  const result = await Effect.runPromise(
    Effect.gen(function* retryNewQuery() {
      const session = yield* makeSessionTransport(options);
      const compilation = yield* Effect.flip(session.query("select from"));
      assert.equal(compilation.code, "001003");
      assert.equal(compilation.sqlState, "42000");
      assert.doesNotMatch(JSON.stringify(compilation), /private/u);

      return yield* session.query("select 1");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(result.queryId, inline.queryId);
  assert.deepEqual(sequences, [1, 2]);
});

test("invalidates expired sessions and rejects missing or null success flags", async () => {
  const cases = [
    { code: "390112", data: { sqlState: "08001" }, success: false },
    { code: "390318", data: { sqlState: "28000" }, success: false },
    { data: inline, success: null },
    { data: inline },
  ];

  await Effect.runPromise(
    Effect.forEach(
      cases,
      (payload) =>
        Effect.gen(function* rejectQuery() {
          const paths: string[] = [];

          const http = HttpClient.make((request, url) =>
            Effect.sync(() => {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === logoutPath) {
                return json(request, { success: true });
              }

              return json(request, payload);
            })
          );

          yield* Effect.gen(function* queryTwice() {
            const session = yield* makeSessionTransport(options);
            const error = yield* Effect.flip(session.query("select 1"));
            const closed = yield* Effect.flip(session.query("select 2"));
            assert.equal(error.code, payload.code);
            assert.match(closed.message, /closed/u);
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );
          assert.deepEqual(paths, [loginPath, queryPath, logoutPath]);
        }),
      { discard: true }
    )
  );
});

test("rejects a foreign polling URL and preserves its error when abort fails", async () => {
  const paths: string[] = [];
  const messages: unknown[] = [];

  const logger = Logger.make(({ message }) => {
    messages.push(message);
  });

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      assert.equal(url.origin, "https://example.region.snowflakecomputing.com");
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return json(request, login);
      }

      if (url.pathname === logoutPath) {
        return json(request, { success: true });
      }

      if (url.pathname === queryPath) {
        return json(request, {
          code: "333334",
          data: {
            getResultUrl: "https://private.example/",
            queryId: "pending-query",
          },
          success: true,
        });
      }

      assert.equal(request.method, "POST");
      assert.equal(
        request.headers.authorization,
        `Snowflake Token="${sessionToken}"`
      );

      return json(request, { message: "private-cancel-error" }, 500);
    })
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* pendingQuery() {
      const session = yield* makeSessionTransport(options);
      const pending = yield* Effect.flip(session.query("select 1"));
      const closed = yield* Effect.flip(session.query("select 2"));
      assert.match(closed.message, /closed/u);

      return pending;
    }).pipe(
      Effect.scoped,
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provideService(Logger.CurrentLoggers, new Set([logger]))
    )
  );

  assert.equal(failure.kind, "protocol");
  assert.equal(failure.queryId, "pending-query");
  assert.doesNotMatch(JSON.stringify(failure), /private/u);
  assert.deepEqual(paths, [
    loginPath,
    queryPath,
    "/queries/pending-query/abort-request",
    logoutPath,
  ]);
  assert.deepEqual(messages, [["Snowflake connector query abort failed"]]);
});

test("polls repeated pending connector responses and still submits each query only once", async () => {
  const requests: string[] = [];
  const sequenceIds: number[] = [];
  const statusPath = "/queries/test-query/result";
  let polls = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(
        `${request.method} ${url.pathname}${request.method === "GET" ? url.search : ""}`
      );

      if (url.pathname === loginPath) {
        return json(request, login);
      }

      if (url.pathname === logoutPath) {
        return json(request, { success: true });
      }

      assert.equal(
        request.headers.authorization,
        `Snowflake Token="${sessionToken}"`
      );

      if (request.method === "POST") {
        const { sequenceId } = body(request);
        sequenceIds.push(sequenceId);

        return json(
          request,
          sequenceId === 1
            ? {
                code: "333333",
                data: {
                  getResultUrl: `${statusPath}?feature=one%20two`,
                  queryId: inline.queryId,
                },
                success: true,
              }
            : { data: inline, success: true }
        );
      }

      polls += 1;

      if (polls === 1) {
        return HttpClientResponse.fromWeb(
          request,
          Response.json(
            { data: { queryId: inline.queryId } },
            { headers: { "retry-after": "1" }, status: 202 }
          )
        );
      }

      if (polls === 2) {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({}, { headers: { "retry-after": "1" }, status: 503 })
        );
      }

      if (polls === 3) {
        return json(request, {
          code: "333334",
          data: {
            getResultUrl: `https://example.region.snowflakecomputing.com${statusPath}`,
            queryId: inline.queryId,
          },
          success: true,
        });
      }

      return json(request, { data: inline, success: true });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* pollQuery() {
      const session = yield* makeSessionTransport(options);

      const running = yield* Effect.forkChild(session.query("select 1"), {
        startImmediately: true,
      });

      yield* TestClock.adjust("999 millis");
      assert.equal(polls, 1);
      yield* TestClock.adjust("1 millis");
      assert.equal(polls, 2);
      yield* TestClock.adjust("999 millis");
      assert.equal(polls, 2);
      yield* TestClock.adjust("1 millis");
      assert.equal(polls, 3);
      // Retrying a failed read does not count as a new pending poll.
      yield* TestClock.adjust("59 millis");
      assert.equal(polls, 3);
      yield* TestClock.adjust("1 millis");
      const result = yield* Fiber.join(running);
      assert.deepEqual(arrow(result).bytes, Uint8Array.of(1, 2));
      assert.deepEqual(
        arrow(yield* session.query("select 2")).bytes,
        arrow(result).bytes
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(TestClock.layer()),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );

  assert.deepEqual(sequenceIds, [1, 2]);
  assert.deepEqual(requests, [
    `POST ${loginPath}`,
    `POST ${queryPath}`,
    `GET ${statusPath}?feature=one%20two`,
    `GET ${statusPath}?feature=one%20two`,
    `GET ${statusPath}?feature=one%20two`,
    `GET ${statusPath}`,
    `POST ${queryPath}`,
    `POST ${logoutPath}`,
  ]);
});

test("correlates a failed response body or poll with the original submission and any known query ID", async () => {
  const statusPath = "/queries/test-query/result";
  const abortPath = "/queries/test-query/abort-request";

  const kinds = {
    body: "transport",
    metadata: "protocol",
    poll: "http",
  } as const;

  await Effect.runPromise(
    Effect.forEach(
      ["body", "poll", "metadata"] as const,
      (failure) =>
        Effect.gen(function* verifyCorrelation() {
          const paths: string[] = [];
          let id: string | null = null;

          const http = HttpClient.make((request, url) =>
            Effect.sync(() => {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === queryPath) {
                id = url.searchParams.get("requestId");
                assert.match(id ?? "", /^[0-9a-f-]{36}$/u);

                if (failure === "poll") {
                  return json(
                    request,
                    { data: { queryId: inline.queryId } },
                    202
                  );
                }

                if (failure === "metadata") {
                  return json(request, {
                    data: { queryId: inline.queryId, queryResultFormat: 42 },
                    success: true,
                  });
                }

                const stream = new ReadableStream({
                  start(controller) {
                    controller.error(new Error("private-dropped-body"));
                  },
                });

                return HttpClientResponse.fromWeb(
                  request,
                  new Response(stream)
                );
              }

              if (url.pathname === statusPath) {
                return json(request, { message: "private-unavailable" }, 502);
              }

              assert.ok(
                url.pathname === logoutPath || url.pathname === abortPath
              );

              return json(request, { success: true });
            })
          );

          yield* Effect.gen(function* execute() {
            const session = yield* makeSessionTransport(options);

            const query = yield* Effect.forkChild(
              Effect.flip(session.query("select 1"))
            );

            yield* TestClock.adjust("3 seconds");
            const error = yield* Fiber.join(query);
            assert.equal(error.kind, kinds[failure]);
            assert.equal(error.operation, "query");
            assert.equal(
              error.queryId,
              failure === "body" ? undefined : inline.queryId
            );
            assert.equal(error.requestId, id);
            assert.equal(error.status, failure === "poll" ? 502 : undefined);
            assert.equal(
              error.acknowledgementUnknown,
              failure === "body" ? true : undefined
            );
            assert.equal(
              error.queryOutcomeUnknown,
              failure === "poll" ? true : undefined
            );
            assert.doesNotMatch(JSON.stringify(error), /private-/u);
            const closed = yield* Effect.flip(session.query("select 2"));
            assert.match(closed.message, /closed/u);
            assert.equal(closed.requestId, undefined);
          }).pipe(
            Effect.scoped,
            Effect.provide(TestClock.layer()),
            Effect.provideService(HttpClient.HttpClient, http)
          );

          assert.deepEqual(
            paths,
            failure === "poll"
              ? [
                  loginPath,
                  queryPath,
                  ...Array.from({ length: 4 }, () => statusPath),
                  abortPath,
                  logoutPath,
                ]
              : [loginPath, queryPath, logoutPath]
          );
        }),
      { discard: true }
    )
  );
});

test("interrupts or times out a pending GET and aborts only the known query once", async () => {
  const statusPath = "/queries/test-query/result";
  const abortPath = "/queries/test-query/abort-request";
  await Effect.runPromise(
    Effect.forEach(
      [false, true],
      (useTimeout) =>
        Effect.gen(function* stopPendingQuery() {
          const paths: string[] = [];
          const gets = yield* Deferred.make<AbortSignal>();

          const http = HttpClient.make((request, url, signal) =>
            Effect.gen(function* respond() {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === queryPath) {
                return json(
                  request,
                  {
                    data: useTimeout
                      ? { getResultUrl: statusPath }
                      : { queryId: inline.queryId },
                  },
                  202
                );
              }

              if (url.pathname === statusPath) {
                assert.equal(request.method, "GET");
                yield* Deferred.succeed(gets, signal);

                return yield* Effect.never;
              }

              if (url.pathname !== logoutPath) {
                assert.equal(url.pathname, abortPath);
              }

              assert.equal(request.method, "POST");

              return json(request, { success: true });
            })
          );

          yield* Effect.gen(function* cancelQuery() {
            const session = yield* makeSessionTransport({
              ...options,
              queryTimeout: "1 second",
            });

            const running = yield* Effect.forkChild(session.query("select 1"));
            const signal = yield* Deferred.await(gets);

            if (useTimeout) {
              yield* TestClock.adjust("1 second");
              const failure = yield* Effect.flip(Fiber.join(running));
              assert.equal(failure.kind, "transport");
              assert.equal(failure.queryId, inline.queryId);
            } else {
              yield* Fiber.interrupt(running);
            }

            assert.equal(signal.aborted, true);
            const closed = yield* Effect.flip(session.query("select 2"));
            assert.match(closed.message, /closed/u);
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );
          assert.deepEqual(paths, [
            loginPath,
            queryPath,
            statusPath,
            abortPath,
            logoutPath,
          ]);
        }),
      { discard: true }
    ).pipe(Effect.provide(TestClock.layer()))
  );
});

test("accepts URL-only status and honors a Retry-After longer than 24 hours or a native timer", async () => {
  const statusPath = "/queries/test-query/result";

  await Effect.runPromise(
    Effect.forEach(
      [{}, { queryTimeout: "31 days" } as const],
      (settings) =>
        Effect.gen(function* longPendingQuery() {
          const paths: string[] = [];

          const http = HttpClient.make((request, url) =>
            Effect.sync(() => {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === logoutPath) {
                return json(request, { success: true });
              }

              if (url.pathname === queryPath) {
                return HttpClientResponse.fromWeb(
                  request,
                  Response.json(
                    {
                      code: "333333",
                      data: { getResultUrl: statusPath },
                      success: true,
                    },
                    { headers: { "retry-after": String(30 * 86_400) } }
                  )
                );
              }

              assert.equal(request.method, "GET");
              assert.equal(url.pathname, statusPath);

              return json(request, { data: inline, success: true });
            })
          );

          yield* Effect.gen(function* waitForQuery() {
            const session = yield* makeSessionTransport({
              ...options,
              ...settings,
            });

            const running = yield* Effect.forkChild(session.query("select 1"), {
              startImmediately: true,
            });

            yield* TestClock.adjust("29 days");
            assert.deepEqual(paths, [loginPath, queryPath]);
            yield* TestClock.adjust("1 day");
            assert.equal((yield* Fiber.join(running)).queryId, inline.queryId);
          }).pipe(
            Effect.scoped,
            Effect.provide(TestClock.layer()),
            Effect.provideService(HttpClient.HttpClient, http)
          );

          assert.deepEqual(paths, [
            loginPath,
            queryPath,
            statusPath,
            logoutPath,
          ]);
        }),
      { discard: true }
    )
  );
});

test("does not derive handles from unsafe or non-canonical result URLs", async () => {
  const urls = [
    "https://private.example/queries/test-query/result",
    "https://private-user@example.region.snowflakecomputing.com/queries/test-query/result",
    "//example.region.snowflakecomputing.com/queries/test-query/result",
    "/private/../queries/test-query/result",
    "/queries/test-query/result#private",
    "/queries/test-query/status",
  ];

  await Effect.runPromise(
    Effect.forEach(
      urls,
      (getResultUrl) =>
        Effect.gen(function* rejectUrl() {
          const paths: string[] = [];

          const http = HttpClient.make((request, url) =>
            Effect.sync(() => {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              if (url.pathname === logoutPath) {
                return json(request, { success: true });
              }

              assert.equal(url.pathname, queryPath);

              return json(request, { data: { getResultUrl } }, 202);
            })
          );

          const error = yield* Effect.gen(function* rejectedQuery() {
            const session = yield* makeSessionTransport(options);

            return yield* Effect.flip(session.query("select 1"));
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );

          assert.equal(error.kind, "protocol");
          assert.equal(error.queryId, undefined);
          assert.doesNotMatch(JSON.stringify(error), /private/u);
          assert.deepEqual(paths, [loginPath, queryPath, logoutPath]);
        }),
      { discard: true }
    )
  );
});

test("rejects an opaque pending handle case change and aborts the original query ID", async () => {
  const paths: string[] = [];
  const statusPath = "/queries/test-query/result";
  const abortPath = "/queries/test-query/abort-request";

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return json(request, login);
      }

      if (url.pathname === queryPath) {
        return json(request, {
          code: "333333",
          data: { getResultUrl: statusPath, queryId: inline.queryId },
          success: true,
        });
      }

      if (url.pathname === statusPath) {
        return json(
          request,
          {
            data: {
              getResultUrl: "/queries/TEST-QUERY/result",
            },
          },
          202
        );
      }

      assert.ok(url.pathname === abortPath || url.pathname === logoutPath);

      return json(request, { success: true });
    })
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* handleSwitch() {
      const session = yield* makeSessionTransport(options);

      return yield* Effect.flip(session.query("select 1"));
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(failure.kind, "protocol");
  assert.equal(failure.queryId, inline.queryId);
  assert.deepEqual(paths, [
    loginPath,
    queryPath,
    statusPath,
    abortPath,
    logoutPath,
  ]);
});

test("reports only safe server fields and logs a generic logout warning", async () => {
  const warnings: unknown[] = [];

  const logger = Logger.make(({ message }) => {
    warnings.push(message);
  });

  const http = HttpClient.make((request, url) => {
    if (url.pathname === loginPath) {
      return Effect.succeed(json(request, login));
    }

    if (url.pathname === logoutPath) {
      return Effect.succeed(json(request, { message: "private-logout" }, 500));
    }

    return Effect.succeed(
      json(request, {
        code: "002003",
        data: { queryId: "test-query" },
        message: "private-query",
        success: false,
      })
    );
  });

  const failure = await Effect.runPromise(
    Effect.gen(function* failStatement() {
      const session = yield* makeSessionTransport(options);

      return yield* session.query("select ?");
    }).pipe(
      Effect.scoped,
      Effect.flip,
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provideService(Logger.CurrentLoggers, new Set([logger]))
    )
  );

  assert.equal(failure.code, "002003");
  assert.equal(failure.queryId, "test-query");
  assert.doesNotMatch(JSON.stringify(failure), /private/u);
  assert.deepEqual(warnings, [["Snowflake connector logout failed"]]);
});

test("logs out if interrupted while reading a successful login response", async () => {
  const reading = Promise.withResolvers<boolean>();
  const release = Promise.withResolvers<boolean>();
  const paths: string[] = [];

  const loginStream = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        reading.resolve(true);
        await release.promise;
        controller.enqueue(new TextEncoder().encode(JSON.stringify(login)));
        controller.close();
      },
    },
    { highWaterMark: 0 }
  );

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === loginPath) {
        return HttpClientResponse.fromWeb(request, new Response(loginStream));
      }

      assert.equal(url.pathname, logoutPath);
      assert.equal(
        request.headers.authorization,
        `Snowflake Token="${sessionToken}"`
      );

      return json(request, { success: true });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* raceLogin() {
      const pending = yield* Effect.forkChild(
        makeSessionTransport(options).pipe(
          Effect.scoped,
          Effect.provideService(HttpClient.HttpClient, http)
        )
      );

      yield* Effect.promise(() => reading.promise);

      const stop = yield* Effect.forkChild(Fiber.interrupt(pending), {
        startImmediately: true,
      });

      release.resolve(true);
      yield* Fiber.join(stop);
    }).pipe(Effect.timeout("2 seconds"))
  );
  assert.deepEqual(paths, [loginPath, logoutPath]);
});

test("aborts an unacknowledged submission by its original request UUID on interrupt or timeout", async () => {
  const abortPath = "/queries/v1/abort-request";
  await Effect.runPromise(
    Effect.forEach(
      [false, true],
      (useTimeout) =>
        Effect.gen(function* stopQuery() {
          const paths: string[] = [];
          const started = yield* Deferred.make<AbortSignal>();
          let requestId: string | null = null;

          const http = HttpClient.make((request, url, signal) =>
            Effect.gen(function* respond() {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, login);
              }

              assert.equal(
                request.headers.authorization,
                `Snowflake Token="${sessionToken}"`
              );

              if (url.pathname === logoutPath) {
                return json(request, { success: true });
              }

              if (url.pathname === abortPath) {
                assert.equal(request.method, "POST");
                assert.equal(url.search, "");
                assert.deepEqual(body(request), { requestId });

                return json(request, { success: true }, useTimeout ? 403 : 200);
              }

              assert.equal(url.pathname, queryPath);
              requestId = url.searchParams.get("requestId");
              assert.match(requestId ?? "", /^[0-9a-f-]{36}$/u);
              assert.equal(body(request).sqlText, "INSERT INTO T VALUES (1)");
              yield* Deferred.succeed(started, signal);

              return yield* Effect.never;
            })
          );

          yield* Effect.gen(function* runQuery() {
            const session = yield* makeSessionTransport({
              ...options,
              queryTimeout: "1 second",
            });

            const running = yield* Effect.forkChild(
              session.query("INSERT INTO T VALUES (1)")
            );

            const signal = yield* Deferred.await(started);

            if (useTimeout) {
              yield* TestClock.adjust("1 second");
              const failure = yield* Effect.flip(Fiber.join(running));
              assert.equal(failure.kind, "transport");
              assert.equal(failure.requestId, requestId);
              assert.equal(failure.queryId, undefined);
              assert.equal(failure.timedOut, true);
            } else {
              yield* Fiber.interrupt(running);
            }

            assert.equal(signal.aborted, true);
            const closed = yield* Effect.flip(session.query("select 2"));
            assert.match(closed.message, /closed/u);
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );

          assert.deepEqual(paths, [
            loginPath,
            queryPath,
            abortPath,
            logoutPath,
          ]);
        }),
      { discard: true }
    ).pipe(Effect.provide(TestClock.layer()))
  );
});

test("request-ID abort uses the renewed token only after the rejected submission is dispatched again", async () => {
  const renewPath = "/session/token-request";
  const abortPath = "/queries/v1/abort-request";

  await Effect.runPromise(
    Effect.forEach(
      [false, true],
      (reissued) =>
        Effect.gen(function* cancelDuringRenewal() {
          const parked = yield* Deferred.make<boolean>();
          const paths: string[] = [];
          let id: string | null = null;
          let submissions = 0;

          const http = HttpClient.make((request, url) =>
            Effect.gen(function* respond() {
              paths.push(url.pathname);

              if (url.pathname === loginPath) {
                return json(request, {
                  data: { masterToken: "master", token: sessionToken },
                  success: true,
                });
              }

              if (url.pathname === queryPath) {
                submissions += 1;

                if (submissions === 1) {
                  id = url.searchParams.get("requestId");
                  assert.ok(id);

                  return json(request, { code: "390112", success: false });
                }

                assert.equal(url.searchParams.get("requestId"), id);
                assert.equal(
                  request.headers.authorization,
                  'Snowflake Token="rotated"'
                );
                yield* Deferred.succeed(parked, true);

                return yield* Effect.never;
              }

              if (url.pathname === renewPath) {
                assert.equal(
                  request.headers.authorization,
                  'Snowflake Token="master"'
                );

                if (reissued) {
                  return json(request, {
                    data: {
                      masterToken: "rotated-master",
                      sessionToken: "rotated",
                    },
                    success: true,
                  });
                }

                yield* Deferred.succeed(parked, true);

                return yield* Effect.never;
              }

              if (url.pathname === abortPath) {
                assert.equal(
                  request.headers.authorization,
                  'Snowflake Token="rotated"'
                );
                assert.deepEqual(body(request), { requestId: id });
              } else {
                assert.equal(url.pathname, logoutPath);
              }

              return json(request, { success: true });
            })
          );

          yield* Effect.gen(function* runQuery() {
            const session = yield* makeSessionTransport(options);
            const running = yield* Effect.forkChild(session.query("select 1"));
            yield* Deferred.await(parked);
            yield* Fiber.interrupt(running);
          }).pipe(
            Effect.scoped,
            Effect.provideService(HttpClient.HttpClient, http)
          );

          assert.deepEqual(
            paths,
            reissued
              ? [
                  loginPath,
                  queryPath,
                  renewPath,
                  queryPath,
                  abortPath,
                  logoutPath,
                ]
              : [loginPath, queryPath, renewPath, logoutPath]
          );
        }),
      { discard: true }
    ).pipe(Effect.timeout("2 seconds"))
  );
});

test("rejects malformed origins and sanitizes provider failures before issuing login", async () => {
  const http = HttpClient.make(() => Effect.die("unexpected request"));

  const error = new SessionError({
    kind: "configuration",
    message: "private-provider",
    operation: "configure",
  });

  const outcomes = await Effect.runPromise(
    Effect.all([
      Effect.flip(makeSessionTransport({ ...options, host: "private.test/x" })),
      Effect.flip(
        makeSessionTransport({
          ...options,
          auth: { token: Effect.fail(error), type: "OAUTH" },
        })
      ),
    ]).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(outcomes[0].operation, "configure");
  assert.equal(outcomes[1].operation, "login");
  assert.doesNotMatch(JSON.stringify(outcomes), /private/u);
});

test("disables redirects on the fetch client without exposing the target or credential", async () => {
  let calls = 0;

  const fetch = (_input: RequestInfo | URL, init?: RequestInit) => {
    calls += 1;
    assert.equal(init?.redirect, "error");
    assert.equal(init?.credentials, "omit");
    assert.equal(init?.referrerPolicy, "no-referrer");

    return Promise.resolve(Response.redirect("https://private-redirect.test/"));
  };

  const denied = await Effect.runPromise(
    makeSessionTransport(options).pipe(
      Effect.scoped,
      Effect.flip,
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.equal(calls, 1);
  assert.equal(denied.status, 302);
  assert.doesNotMatch(JSON.stringify(denied), /private/u);
});
