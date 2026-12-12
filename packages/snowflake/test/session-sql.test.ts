import assert from "node:assert/strict";
import { test } from "node:test";

import {
  Context,
  Deferred,
  Effect,
  Fiber,
  Layer,
  Queue,
  Redacted,
  Schema,
  Stream,
} from "effect";
import { FetchHttpClient, HttpClient, HttpClientResponse } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";
import {
  SqlError,
  SqlSyntaxError,
  StatementTimeoutError,
} from "effect/sql/SqlError";
import * as SqlSchema from "effect/sql/SqlSchema";
import { TestClock } from "effect/testing";

import {
  layerWithHttpClient,
  poolLayerWithHttpClient,
  sqlLayer,
} from "../src/session-sql.ts";
import { ConnectorSession, SessionError } from "../src/session.ts";
import type { ConnectorSessionService } from "../src/session.ts";

test("adapts Snowflake tagged queries, positional values, and streams through one service", async () => {
  const amount = 9_007_199_254_740_993n;
  const named = [{ AMOUNT: amount }];
  const positional = [[amount]];

  const columnar = {
    batches: [{ get: () => amount, numRows: 1 }],
    format: "arrow" as const,
    names: ["AMOUNT"],
    numRows: 1,
    queryId: "query-id",
  };

  const requests: unknown[] = [];

  const failure = new SessionError({
    kind: "statement",
    message: "Snowflake rejected the statement",
    operation: "query",
    sqlState: "42000",
  });

  const session: ConnectorSessionService = {
    execute: (sql, params) =>
      Effect.sync(() => {
        requests.push(["raw", sql, params]);

        return columnar;
      }),
    query: (sql, params) =>
      Effect.sync(() => {
        requests.push(["query", sql, params]);

        return named;
      }),
    queryValues: (sql, params) =>
      Effect.sync(() => {
        requests.push(["values", sql, params]);

        return positional;
      }),
    stream: (sql, params) => {
      if (sql === "SELECT invalid") {
        return Stream.fail(failure);
      }

      requests.push(["stream", sql, params]);

      return Stream.fromArray(named);
    },
    streamArrowBatches: () => Stream.die("Unexpected result shape"),
    streamValues: () => Stream.die("Unexpected result shape"),
  };

  const layer = sqlLayer.pipe(
    Layer.provide(Layer.succeed(ConnectorSession, session))
  );

  await Effect.runPromise(
    Effect.gen(function* exerciseAdapter() {
      const sql = yield* SqlClient;
      const statement = sql`SELECT ${sql("MiXeD")} WHERE ID = ${amount}`;
      assert.deepEqual(yield* statement, named);
      assert.deepEqual(yield* statement.unprepared, named);
      assert.deepEqual(yield* statement.values, positional);
      assert.deepEqual(yield* statement.valuesUnprepared, positional);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), named);
      assert.equal(sql.withoutTransforms(), sql);

      const branches = {
        orElse: () => "fallback",
        snowflake: () => "snowflake",
      };

      assert.equal(sql.onDialectOrElse(branches), "snowflake");
      assert.equal(
        sql.onDialectOrElse({ orElse: () => "fallback" }),
        "fallback"
      );

      const streamError = yield* Stream.runDrain(
        sql`SELECT invalid`.stream
      ).pipe(Effect.flip);

      assert.ok(streamError instanceof SqlError);
      assert.ok(streamError.reason instanceof SqlSyntaxError);
      assert.equal(streamError.reason.cause, failure);

      assert.equal(yield* statement.raw, columnar);
      const reserve = yield* Effect.scoped(Effect.flip(sql.reserve));
      assert.equal(reserve.reason.operation, "reserve");

      const transaction = yield* Effect.flip(
        sql.withTransaction(Effect.die("Transaction body ran"))
      );

      assert.equal(transaction.reason.operation, "reserve");
    }).pipe(Effect.provide(layer))
  );
  const compiled = 'SELECT "MiXeD" WHERE ID = ?';
  assert.deepEqual(requests, [
    ["query", compiled, [amount]],
    ["query", compiled, [amount]],
    ["values", compiled, [amount]],
    ["values", compiled, [amount]],
    ["stream", compiled, [amount]],
    ["raw", compiled, [amount]],
  ]);
});

test("a connector deadline reaches Effect SQL with the original submission UUID", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyDeadline() {
      const submitted = yield* Deferred.make<string>();

      const http = HttpClient.make((request, url) => {
        if (url.pathname === "/queries/v1/query-request") {
          const requestId = url.searchParams.get("requestId");
          assert.ok(requestId);

          return Deferred.succeed(submitted, requestId).pipe(
            Effect.andThen(Effect.never)
          );
        }

        const data =
          url.pathname === "/session/v1/login-request"
            ? { token: "local" }
            : {};

        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            Response.json({ data, success: true })
          )
        );
      });

      const sessionLayer = layerWithHttpClient({
        account: "fixture",
        queryTimeout: "1 second",
        token: Redacted.make("fixture"),
        username: "fixture",
      }).pipe(Layer.provide(Layer.succeed(HttpClient.HttpClient, http)));

      yield* Effect.gen(function* expireAfterDispatch() {
        const sql = yield* SqlClient;
        const fiber = yield* Effect.forkChild(Effect.flip(sql`SELECT 1`));
        const requestId = yield* Deferred.await(submitted);
        yield* TestClock.adjust("1 second");
        const error = yield* Fiber.join(fiber);
        assert.ok(error.reason instanceof StatementTimeoutError);
        const detail = error.reason.cause;
        assert.ok(detail instanceof SessionError);
        assert.equal(detail.kind, "transport");
        assert.equal(detail.timedOut, true);
        assert.equal(detail.requestId, requestId);
        assert.equal(detail.queryId, undefined);
        assert.equal(detail.status, undefined);
      }).pipe(Effect.provide(sessionLayer));
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("the composed layers share one login and logout", async () => {
  const requests: string[] = [];
  const queries: unknown[] = [];

  const mockFetch: typeof fetch = async (input, init) => {
    const url = new URL(String(input));
    assert.equal(url.origin, "https://org-account.snowflakecomputing.com");
    requests.push(url.pathname);

    if (url.pathname === "/session/v1/login-request") {
      return Response.json({ data: { token: "session-token" }, success: true });
    }

    if (url.pathname === "/session") {
      assert.equal(url.searchParams.get("delete"), "true");

      return Response.json({ success: true });
    }

    assert.equal(url.pathname, "/queries/v1/query-request");
    const { bindings, sqlText } = await new Request(url, init).json();
    assert.equal(
      new Headers(init?.headers).get("authorization"),
      'Snowflake Token="session-token"'
    );
    queries.push({ bindings, sqlText });

    if (sqlText === "SELECT invalid") {
      return Response.json({
        code: "001003",
        data: { queryId: "rejected", sqlState: "42000" },
        success: false,
      });
    }

    return Response.json({
      data: {
        queryId: "empty",
        queryResultFormat: "arrow",
        rowsetBase64: "",
        rowtype: [{ name: "ID", type: "text" }],
        total: 0,
      },
      success: true,
    });
  };

  const http = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, mockFetch))
  );

  const layer = layerWithHttpClient({
    account: "org-account",
    token: Redacted.make("test-token"),
    transformResultNames: (name) => name.toLowerCase(),
    username: "test",
  }).pipe(Layer.provide(http));

  await Effect.runPromise(
    Effect.gen(function* checkSharedSession() {
      const sql = yield* SqlClient;
      const session = yield* ConnectorSession;
      assert.deepEqual(yield* sql`SELECT ID FROM TEST WHERE ID = ${42n}`, []);
      const badBind = yield* Effect.flip(sql`SELECT ${0}, ${Symbol("bad")}`);
      assert.ok(badBind.reason.cause instanceof SessionError);
      assert.equal(badBind.reason.cause.operation, "bind");
      assert.equal(badBind.reason.cause.parameterIndex, 1);
      assert.deepEqual(yield* session.queryValues("SELECT ID FROM TEST"), []);

      const raw = yield* sql`SELECT ID FROM TEST`.raw;
      assert.deepEqual(raw, {
        batches: [],
        columns: [{ name: "ID", type: "text" }],
        format: "arrow",
        names: ["ID"],
        numRows: 0,
        queryId: "empty",
        statementTypeId: undefined,
      });

      const rejected = yield* Effect.flip(sql`SELECT invalid`);
      assert.ok(rejected.reason instanceof SqlSyntaxError);
      assert.ok(rejected.reason.cause instanceof SessionError);
      assert.equal(rejected.reason.cause.queryId, "rejected");
      assert.equal(rejected.reason.cause.sqlState, "42000");
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(requests, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ]);
  assert.deepEqual(queries, [
    {
      bindings: { "1": { type: "FIXED", value: "42" } },
      sqlText: "SELECT ID FROM TEST WHERE ID = ?",
    },
    { bindings: undefined, sqlText: "SELECT ID FROM TEST" },
    { bindings: undefined, sqlText: "SELECT ID FROM TEST" },
    { bindings: undefined, sqlText: "SELECT invalid" },
  ]);
});

const bothClients = Effect.gen(function* bothClients() {
  const sql = yield* SqlClient;
  const session = yield* ConnectorSession;

  return { session, sql };
});

for (const [kind, makeLayer] of [
  ["single sessions", layerWithHttpClient],
  ["pools", poolLayerWithHttpClient],
] as const) {
  const configured = (account: string) =>
    makeLayer({
      account,
      host: `${account}.invalid`,
      token: Redacted.make("fixture"),
      transformQueryNames: (name) => `${account}_${name}`,
      transformResultNames: () => account,
      username: "fixture",
    });

  test(`configured SqlClient layers isolate ${kind} in the same layer graph`, async () => {
    const left = Context.Service<Effect.Success<typeof bothClients>>(
      "test/snowflake/left"
    );

    const right = Context.Service<Effect.Success<typeof bothClients>>(
      "test/snowflake/right"
    );

    const checkouts: string[] = [];
    const logouts: string[] = [];

    const http = HttpClient.make((request, { hostname, pathname }) =>
      Effect.sync(() => {
        const respond = (data: Schema.Json) =>
          HttpClientResponse.fromWeb(
            request,
            Response.json({ data, success: true })
          );

        if (pathname === "/session/v1/login-request") {
          checkouts.push(hostname);

          return respond({ token: hostname });
        }

        if (pathname === "/session") {
          logouts.push(hostname);

          return respond({});
        }

        assert.equal(pathname, "/queries/v1/query-request");
        assert.equal(
          request.headers.authorization,
          `Snowflake Token="${hostname}"`
        );

        return respond({
          queryId: "fixture",
          queryResultFormat: "json",
          rowset: [[hostname]],
          rowtype: [{ name: "HOST", type: "text" }],
          statementTypeId: 4096,
        });
      })
    );

    const layers = Layer.merge(
      Layer.effect(left, bothClients).pipe(Layer.provide(configured("alpha"))),
      Layer.effect(right, bothClients).pipe(Layer.provide(configured("beta")))
    ).pipe(Layer.provide(Layer.succeed(HttpClient.HttpClient, http)));

    await Effect.runPromise(
      Effect.gen(function* checkIsolation() {
        const alpha = yield* left;
        const beta = yield* right;
        assert.notEqual(alpha.sql, beta.sql);
        assert.notEqual(alpha.session, beta.session);

        const first = alpha.sql`SELECT ${alpha.sql("column")}`;
        const second = beta.sql`SELECT ${beta.sql("column")}`;
        assert.equal(first.compile()[0], 'SELECT "alpha_column"');
        assert.equal(second.compile()[0], 'SELECT "beta_column"');
        assert.deepEqual(yield* first, [{ alpha: "alpha.invalid" }]);
        assert.deepEqual(yield* second, [{ beta: "beta.invalid" }]);
        assert.deepEqual(yield* alpha.session.query("SELECT 1"), [
          { alpha: "alpha.invalid" },
        ]);
        assert.deepEqual(yield* beta.session.query("SELECT 1"), [
          { beta: "beta.invalid" },
        ]);
      }).pipe(Effect.provide(layers))
    );

    assert.deepEqual(checkouts.toSorted(), ["alpha.invalid", "beta.invalid"]);
    assert.deepEqual(logouts.toSorted(), ["alpha.invalid", "beta.invalid"]);
  });
}

test("replays the connector SqlClient tagged query contract through the public layer", async () => {
  const queries: { bindings: unknown; sqlText: string }[] = [];
  const lifecycle: string[] = [];

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const url = new URL(String(input));
    lifecycle.push(url.pathname);

    if (url.pathname === "/session/v1/login-request") {
      return Response.json({ data: { token: "fixture" }, success: true });
    }

    if (url.pathname === "/session") {
      return Response.json({ success: true });
    }

    assert.equal(url.pathname, "/queries/v1/query-request");
    const { bindings, sqlText } = await new Request(url, init).json();
    queries.push({ bindings, sqlText });

    return Response.json({
      data: {
        queryId: "q-1",
        queryResultFormat: "json",
        rowset: [["9007199254740993"]],
        rowtype: [{ name: "ORDER_ID", precision: 38, scale: 0, type: "fixed" }],
        total: 1,
      },
      success: true,
    });
  };

  const http = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch))
  );

  const layer = layerWithHttpClient({
    account: "fixture",
    token: Redacted.make("fixture"),
    transformQueryNames: (name) => name.toUpperCase(),
    transformResultNames: (name) => name.toLowerCase(),
    username: "fixture",
  }).pipe(Layer.provide(http));

  await Effect.runPromise(
    Effect.gen(function* verifyContract() {
      const sql = yield* SqlClient;
      const id = 9_007_199_254_740_993n;

      const select = (key: bigint) =>
        sql`SELECT "ORDER_ID" FROM ${sql('sales.order"items')} WHERE "ORDER_ID" = ${key}`;

      const projected = [{ order_id: id }];

      assert.deepEqual(yield* select(id), projected);
      assert.deepEqual(yield* select(id).values, [[id]]);
      assert.deepEqual(yield* Stream.runCollect(select(id).stream), projected);
      const plain = sql.withoutTransforms();
      assert.deepEqual(
        yield* plain`SELECT "ORDER_ID" FROM ${plain('sales.order"items')} WHERE "ORDER_ID" = ${id}`,
        [{ ORDER_ID: id }]
      );

      const find = SqlSchema.findOne({
        Request: Schema.BigInt,
        Result: Schema.Struct({ order_id: Schema.BigInt }),
        execute: select,
      });

      assert.deepEqual(yield* find(id), { order_id: id });

      const invalid = SqlSchema.findOne({
        Request: Schema.BigInt,
        Result: Schema.Struct({ order_id: Schema.Finite }),
        execute: select,
      });

      assert.ok(Schema.isSchemaError(yield* invalid(id).pipe(Effect.flip)));

      assert.deepEqual(
        yield* Stream.runCollect(
          sql.reactive(["orders"], select(id)).pipe(Stream.take(1))
        ),
        [projected]
      );
      yield* Effect.scoped(
        Effect.gen(function* readMailbox() {
          const queue = yield* sql.reactiveMailbox(["orders"], select(id));
          assert.deepEqual(yield* Queue.take(queue), projected);
        })
      );
    }).pipe(Effect.provide(layer))
  );

  assert.equal(queries.length, 8);

  for (const [index, query] of queries.entries()) {
    const table =
      index === 3 ? '"sales"."order""items"' : '"SALES"."ORDER""ITEMS"';

    assert.deepEqual(query, {
      bindings: { "1": { type: "FIXED", value: "9007199254740993" } },
      sqlText: `SELECT "ORDER_ID" FROM ${table} WHERE "ORDER_ID" = ?`,
    });
  }

  assert.equal(lifecycle[0], "/session/v1/login-request");
  assert.equal(lifecycle.at(-1), "/session");
  assert.equal(lifecycle.length, queries.length + 2);
});
