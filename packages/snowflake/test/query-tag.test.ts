import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted, Tracer } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import { CurrentQueryTag, layer, SnowflakeClient } from "../src/client.ts";
import { TraceQueryTag } from "../src/diagnostics.ts";
import { SnowflakeTransportError } from "../src/transport.ts";

const parameters = {
  QUERY_TAG: "configured",
  QuErY_tAg: "another-casing",
  TIMEZONE: "UTC",
  binary_output_format: "HEX",
};

const config = layer({
  account: "fixture",
  parameters,
  token: Redacted.make("fixture-token"),
});

const result = {
  data: [["1"]],
  resultSetMetaData: { rowType: [{ name: "ID", scale: 0, type: "FIXED" }] },
  statementHandle: "fixture-result",
};

const fixture = () => {
  const posts: {
    readonly url: URL;
    readonly body: {
      readonly statement: string;
      readonly parameters: Readonly<Record<string, string>>;
    };
  }[] = [];

  const gets: string[] = [];

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);
    const url = new URL(request.url);

    if (request.method === "GET") {
      assert.equal(url.pathname, "/api/v2/statements/fixture-result");
      assert.equal(await request.text(), "");
      gets.push(url.pathname);

      return Response.json(result);
    }

    assert.equal(request.method, "POST");
    assert.equal(url.pathname, "/api/v2/statements");

    const body = await request.json();

    posts.push({ body, url });

    if (body.statement === "SELECT detached") {
      return Response.json(
        { statementHandle: result.statementHandle },
        { status: 202 }
      );
    }

    if (body.statement.startsWith("BEGIN TRANSACTION")) {
      return Response.json({ statementHandles: ["start", "update", "commit"] });
    }

    return Response.json(result);
  };

  return { fetch, gets, posts };
};

const taggedParameters = (tag: string) => ({
  TIMEZONE: "UTC",
  binary_output_format: "HEX",
  query_tag: tag,
});

test("SQL API query tags scope per execution and Fiber without changing configured defaults", async () => {
  const server = fixture();

  await Effect.runPromise(
    Effect.gen(function* checkScopedTags() {
      const client = yield* SnowflakeClient;
      const sql = yield* SqlClient;
      const prepared = sql`SELECT prepared`.values;

      assert.deepEqual(
        yield* prepared.pipe(Effect.provideService(CurrentQueryTag, "tagged")),
        [[1n]]
      );
      assert.deepEqual(
        yield* Effect.all(
          [
            client
              .queryValues("SELECT left")
              .pipe(Effect.provideService(CurrentQueryTag, "left")),
            client
              .queryValues("SELECT right")
              .pipe(Effect.provideService(CurrentQueryTag, "right")),
          ],
          { concurrency: "unbounded" }
        ),
        [[[1n]], [[1n]]]
      );

      yield* client
        .queryValues("SELECT clear")
        .pipe(Effect.provideService(CurrentQueryTag, ""));
      yield* prepared;
    }).pipe(
      Effect.provide(config),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  const captured = server.posts.map(({ body }) => body);

  assert.deepEqual(captured[0], {
    parameters: taggedParameters("tagged"),
    statement: "SELECT prepared",
  });
  assert.deepEqual(
    captured
      .slice(1, 3)
      .toSorted((a, b) => a.statement.localeCompare(b.statement)),
    [
      { parameters: taggedParameters("left"), statement: "SELECT left" },
      { parameters: taggedParameters("right"), statement: "SELECT right" },
    ]
  );
  assert.deepEqual(captured[3], {
    parameters: taggedParameters(""),
    statement: "SELECT clear",
  });
  assert.deepEqual(captured[4], { parameters, statement: "SELECT prepared" });
});

test("SQL API keeps the scoped tag on detached retry and transaction submission only", async () => {
  const server = fixture();
  const requestId = "ea7b46ed-bdc1-8c32-d593-764fcad64e83";

  await Effect.runPromise(
    Effect.gen(function* checkDetachedAndBatch() {
      const client = yield* SnowflakeClient;

      const handle = yield* client.submitStatement(
        "SELECT detached",
        undefined,
        { requestId }
      );

      const retry = yield* client.submitStatement(
        "SELECT detached",
        undefined,
        {
          requestId,
          retry: true,
        }
      );

      assert.equal(handle, result.statementHandle);
      assert.equal(retry, handle);
      assert.deepEqual(
        yield* client
          .getResultValues(handle)
          .pipe(Effect.provideService(CurrentQueryTag, "unrelated reader")),
        [[1n]]
      );
      assert.deepEqual(
        yield* client.transactionBatch(["UPDATE target SET id = 2"]),
        ["update"]
      );
    }).pipe(
      Effect.provide(config),
      Effect.provideService(CurrentQueryTag, "original"),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.equal(server.posts.length, 3);

  const [initial, retried, transaction] = server.posts;

  assert.equal(initial?.url.searchParams.get("requestId"), requestId);
  assert.equal(initial?.url.searchParams.get("retry"), null);
  assert.equal(retried?.url.searchParams.get("requestId"), requestId);
  assert.equal(retried?.url.searchParams.get("retry"), "true");
  assert.deepEqual(initial?.body.parameters, taggedParameters("original"));
  assert.deepEqual(retried?.body, initial?.body);
  assert.deepEqual(transaction?.body.parameters, {
    ...taggedParameters("original"),
    MULTI_STATEMENT_COUNT: "3",
  });
  assert.deepEqual(server.gets, ["/api/v2/statements/fixture-result"]);
});

test("SQL API rejects a non-string query tag before making a request", async () => {
  const server = fixture();
  const invalidTag = { privateValue: "private tag" };
  const sql = SnowflakeClient.use((client) => client.query("SELECT invalid"));

  const error = await Effect.runPromise(
    sql.pipe(
      Effect.provide(config),
      // @ts-expect-error JavaScript callers can supply invalid context values.
      Effect.provideService(CurrentQueryTag, invalidTag),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch),
      Effect.flip
    )
  );

  assert.ok(error.reason.cause instanceof SnowflakeTransportError);
  assert.equal(error.reason.cause.operation, "submit");
  assert.equal(error.reason.cause.kind, "configuration");
  assert.doesNotMatch(error.reason.cause.message, /private/u);
  assert.deepEqual(server.posts, []);
});

test("driver spans correlate results with request IDs and opt into scoped tags", async () => {
  const spans: Tracer.NativeSpan[] = [];

  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  const server = fixture();

  const first = "3137604e-b623-472f-872d-d468bff38ebd";
  const second = "86ddbf85-e5eb-493e-ac3b-e7beb169afc5";

  await Effect.runPromise(
    Effect.gen(function* traceBoth() {
      const client = yield* SnowflakeClient;

      yield* client
        .queryValues("SELECT ? /* private-sql */", ["private-bind"], {
          requestId: first,
        })
        .pipe(Effect.provideService(CurrentQueryTag, "private-tag"));

      yield* client
        .queryValues("SELECT ?", ["private-bind"], {
          requestId: second,
        })
        .pipe(
          Effect.provideService(CurrentQueryTag, "export-request"),
          Effect.provideService(TraceQueryTag, true)
        );
    }).pipe(
      Effect.provide(config),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch),
      Effect.withTracer(tracer)
    )
  );

  const submissions = spans.filter(
    ({ name }) => name === "Snowflake.SqlApi.submission"
  );

  assert.equal(submissions.length, 2);
  assert.equal(submissions[0]?.attributes.get("snowflake.request_id"), first);
  assert.equal(submissions[1]?.attributes.get("snowflake.request_id"), second);
  assert.equal(
    submissions[1]?.attributes.get("snowflake.query_tag"),
    "export-request"
  );

  assert.ok(
    spans.some(
      ({ attributes, name }) =>
        name === "Snowflake.result.decode.json" &&
        attributes.get("snowflake.query_id") === result.statementHandle
    )
  );
  assert.doesNotMatch(
    JSON.stringify(spans.map(({ attributes }) => [...attributes])),
    /private-|fixture-token|https:\/\//u
  );
});
