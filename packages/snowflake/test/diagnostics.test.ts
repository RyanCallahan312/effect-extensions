import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Fiber, Redacted, Stream, Tracer } from "effect";
import { FetchHttpClient } from "effect/http";
import { TestClock } from "effect/testing";

import { layer, SnowflakeClient } from "../src/client.ts";
import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { createClient } from "../src/js.ts";
import { openSession } from "../src/session-js.ts";
import * as SessionPool from "../src/session-pool.ts";
import { ConnectorSession, SessionError } from "../src/session.ts";

const queryId = "4455d28f-390c-471a-b472-b28da75a4096";
const requestId = "bd6b1547-0c08-46cc-964a-73db63256761";

test("connector diagnostics distinguish execution uncertainty from submission acknowledgement", () => {
  const fields = {
    kind: "transport",
    message: "private result error",
    operation: "query",
    queryId,
    queryOutcomeUnknown: true,
    requestId,
    timedOut: true,
  } as const;

  assert.deepEqual(getSnowflakeDiagnostics(new SessionError(fields)), {
    kind: "transport",
    operation: "query",
    outcome: "execution-unknown",
    queryId,
    queryOutcomeUnknown: true,
    requestId,
    timedOut: true,
  });
  assert.equal(
    getSnowflakeDiagnostics(
      new SessionError({ ...fields, commitUnknown: true })
    )?.outcome,
    "commit-unknown"
  );
});

const rejection = async (promise: Promise<unknown>) => {
  try {
    await promise;
  } catch (error) {
    assert.ok(error instanceof Error);

    return error;
  }

  return assert.fail("Expected a Snowflake error");
};

test("SQL API errors after acknowledgement keep the handle and original request ID", async (context) => {
  context.mock.method(
    globalThis,
    "fetch",
    (input: string, init: RequestInit) => {
      const url = new URL(input);

      if (init.method === "POST" && url.pathname === "/api/v2/statements") {
        assert.equal(url.searchParams.get("requestId"), requestId);

        return Promise.resolve(
          Response.json({ statementHandle: queryId }, { status: 202 })
        );
      }

      assert.equal(init.method, "GET");

      return Promise.resolve(
        Response.json(
          {
            code: "000904",
            message: "private query and bound values",
            sqlState: "42000",
            statementHandle: queryId,
          },
          { status: 422 }
        )
      );
    }
  );

  const client = createClient({ account: "fixture", token: "private-token" });

  try {
    const error = await rejection(
      client.query("SELECT ?", ["private-bind"], { submission: { requestId } })
    );

    const diagnostics = getSnowflakeDiagnostics(error);

    assert.deepEqual(diagnostics, {
      code: "000904",
      kind: "statement",
      operation: "poll",
      outcome: "rejected",
      queryId,
      requestId,
      sqlState: "42000",
      statementHandle: queryId,
      status: 422,
    });
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  } finally {
    await client.close();
  }
});

test("SQL API preserves the original request ID when no submit acknowledgement arrives", async (context) => {
  let posts = 0;
  context.mock.method(
    globalThis,
    "fetch",
    (input: string, init: RequestInit) => {
      assert.equal(init.method, "POST");
      assert.equal(new URL(input).searchParams.get("requestId"), requestId);
      posts += 1;

      return Promise.reject(new Error("private URL and token"));
    }
  );

  const client = createClient({ account: "fixture", token: "private-token" });

  try {
    const error = await rejection(
      client.query("INSERT INTO T VALUES (1)", [], {
        submission: { requestId },
      })
    );

    assert.deepEqual(getSnowflakeDiagnostics(error), {
      acknowledgementUnknown: true,
      kind: "transport",
      operation: "submit",
      outcome: "acknowledgement-unknown",
      requestId,
    });
    assert.equal(posts, 1);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  } finally {
    await client.close();
  }
});

for (const decodeSource of ["wire", "codec"] as const) {
  const check = (error: Error) => {
    assert.deepEqual(getSnowflakeDiagnostics(error), {
      columnIndex: 0,
      decodeSource,
      kind: "protocol",
      operation: "decode",
      outcome: "failed",
      partitionIndex: 1,
      rowIndex: 1,
      statementHandle: queryId,
    });
    assert.doesNotMatch(JSON.stringify(error), /private/u);

    return true;
  };

  test(`SQL API ${decodeSource} errors identify the tail partition and row`, async (context) => {
    const client = createClient({
      account: "fixture",
      fetch: (input) => {
        const url = new URL(input instanceof Request ? input.url : input);

        if (url.searchParams.get("partition") === "1") {
          return Promise.resolve(
            Response.json({
              data: [
                ["2"],
                [decodeSource === "wire" ? "private wire cell" : "3"],
              ],
              statementHandle: queryId,
            })
          );
        }

        return Promise.resolve(
          Response.json({
            data: [["1"]],
            resultSetMetaData: {
              numRows: 3,
              partitionInfo: [{ rowCount: 1 }, { rowCount: 2 }],
              rowType: [{ name: "ID", scale: 0, type: "FIXED" }],
            },
            statementHandle: queryId,
          })
        );
      },
      resultCodecs: () =>
        decodeSource === "codec"
          ? (value) => {
              assert.notEqual(value, 3n, "private codec failure");

              return value;
            }
          : undefined,
      token: "fixture-token",
    });

    context.after(client.close);

    await assert.rejects(client.queryValues("SELECT data"), check);
    const reader = client.streamValues("SELECT data")[Symbol.asyncIterator]();

    assert.deepEqual(await reader.next(), { done: false, value: [1n] });
    await assert.rejects(reader.next(), check);
  });
}

test("connector cancellation preserves safe HTTP diagnostics and discards the server message", async (context) => {
  context.mock.method(globalThis, "fetch", (input: string) => {
    const { pathname } = new URL(input);

    if (pathname === "/session/v1/login-request") {
      return Promise.resolve(
        Response.json({ data: { token: "private-token" }, success: true })
      );
    }

    if (pathname === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(pathname, `/queries/${queryId}/abort-request`);

    return Promise.resolve(
      Response.json(
        {
          code: "390114",
          data: { queryId, sqlState: "42501" },
          message: "private SQL or credential",
          success: false,
        },
        { status: 403 }
      )
    );
  });

  const session = await openSession({
    account: "fixture",
    token: "private-token",
    username: "fixture",
  });

  try {
    const failure = await rejection(session.cancelQuery(queryId));
    const diagnostics = getSnowflakeDiagnostics(failure);
    assert.deepEqual(diagnostics, {
      code: "390114",
      kind: "http",
      operation: "cancel",
      outcome: "rejected",
      queryId,
      sqlState: "42501",
      status: 403,
    });
    assert.doesNotMatch(JSON.stringify(failure), /private/u);
  } finally {
    await session.close();
  }
});

test("SQL API explicit cancellation has a local timeout and aborts its request", async () => {
  const started = Promise.withResolvers<AbortSignal>();

  const fetch: typeof globalThis.fetch = (input, init) => {
    assert.equal(
      new URL(String(input)).pathname,
      `/api/v2/statements/${queryId}/cancel`
    );
    assert.ok(init?.signal);

    started.resolve(init.signal);

    const response = Promise.withResolvers<Response>();

    init.signal.addEventListener(
      "abort",
      () => response.reject(new Error("private timeout")),
      { once: true }
    );

    return response.promise;
  };

  await Effect.runPromise(
    Effect.gen(function* checkCancelTimeout() {
      const client = yield* SnowflakeClient;

      const cancellation = yield* Effect.forkChild(
        Effect.flip(client.cancelStatement(queryId))
      );

      const signal = yield* Effect.promise(() => started.promise);

      yield* TestClock.adjust("5 seconds");
      const error = yield* Fiber.join(cancellation);
      assert.equal(signal.aborted, true);
      assert.deepEqual(getSnowflakeDiagnostics(error), {
        acknowledgementUnknown: true,
        kind: "transport",
        operation: "cancel",
        outcome: "timeout",
        queryId,
        statementHandle: queryId,
        timedOut: true,
      });
    }).pipe(
      Effect.provide(
        layer({ account: "fixture", token: Redacted.make("fixture") })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.provide(TestClock.layer())
    )
  );
});

test("connector spans report stages and query IDs without signed storage URLs", async () => {
  const spans: Tracer.NativeSpan[] = [];

  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  const fetch: typeof globalThis.fetch = (input) => {
    const url = new URL(String(input));

    switch (url.pathname) {
      case "/session/v1/login-request": {
        return Promise.resolve(
          Response.json({
            data: { token: "private-session-token" },
            success: true,
          })
        );
      }

      case "/session": {
        return Promise.resolve(Response.json({ success: true }));
      }

      case "/result-chunk": {
        assert.equal(url.searchParams.get("signature"), "private-signature");

        return Promise.resolve(new Response('["42"]'));
      }

      default: {
        assert.equal(url.pathname, "/queries/v1/query-request");

        return Promise.resolve(
          Response.json({
            data: {
              chunks: [
                {
                  rowCount: 1,
                  url: "https://storage.example.test/result-chunk?signature=private-signature",
                },
              ],
              queryId,
              queryResultFormat: "json",
              rowtype: [{ name: "ID", scale: 0, type: "fixed" }],
              statementTypeId: 4096,
              total: 1,
            },
            success: true,
          })
        );
      }
    }
  };

  const value = await Effect.runPromise(
    ConnectorSession.use((session) =>
      Stream.runCollect(
        session.streamValues("SELECT ? /* private SQL */", ["private-bind"])
      )
    ).pipe(
      Effect.provide(
        SessionPool.layer({
          account: "fixture",
          token: Redacted.make("private-credential"),
          username: "fixture",
        })
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.withTracer(tracer)
    )
  );

  assert.deepEqual(value, [[42n]]);
  const names = new Set(spans.map(({ name }) => name));

  for (const name of [
    "Snowflake.Connector.acquire",
    "Snowflake.Connector.http.login",
    "Snowflake.Connector.statement.query",
    "Snowflake.result.download",
    "Snowflake.result.decode.json",
    "Snowflake.Connector.close",
  ]) {
    assert.ok(names.has(name), name);
  }

  assert.equal(
    spans
      .find(({ name }) => name === "Snowflake.result.download")
      ?.attributes.get("snowflake.query_id"),
    queryId
  );
  assert.doesNotMatch(
    JSON.stringify(spans.map(({ attributes }) => [...attributes])),
    /private|https:\/\//iu
  );
});
