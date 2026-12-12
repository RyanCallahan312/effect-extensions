import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";

import { layerWithHttpClient as pooledLayer } from "../src/session-pool.ts";
import {
  ConnectorSession,
  CurrentQueryTag,
  insertRows,
  layerWithHttpClient,
  SessionError,
  withTransaction,
} from "../src/session.ts";

const config = {
  account: "array-fixture",
  token: Redacted.make("local-token"),
  transformQueryNames: (name: string) => name.toUpperCase(),
  transformResultNames: (name: string) => name.toLowerCase(),
  username: "fixture",
};

const input = {
  columns: ["id", 'note"label'],
  rows: [
    [9_007_199_254_740_993n, "private-bind"],
    [null, "second"],
  ],
  table: ["literal.dot", "target"],
} as const;

const insertSql =
  'INSERT INTO "LITERAL.DOT"."TARGET" ("ID", "NOTE""LABEL") VALUES (?, ?)';

const expectedBindings = {
  1: { type: "FIXED", value: ["9007199254740993", null] },
  2: { type: "TEXT", value: ["private-bind", "second"] },
};

test("uses one column-array binding POST on a pinned Effect connector transaction", async () => {
  const paths: string[] = [];
  const statements: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === "/session/v1/login-request") {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ data: { token: "physical" }, success: true })
        );
      }

      assert.equal(request.headers.authorization, 'Snowflake Token="physical"');

      if (url.pathname === "/session") {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ success: true })
        );
      }

      assert.equal(url.pathname, "/queries/v1/query-request");
      assert.ok(
        "body" in request.body && request.body.body instanceof Uint8Array
      );

      const { bindings, parameters, sequenceId, sqlText } = JSON.parse(
        new TextDecoder().decode(request.body.body)
      );

      const isInsert = sqlText === insertSql;
      statements.push(sqlText);
      assert.equal(sequenceId, statements.length);
      assert.deepEqual(bindings, isInsert ? expectedBindings : undefined);
      assert.equal(parameters.MULTI_STATEMENT_COUNT, 1);
      assert.equal(parameters.QUERY_TAG, isInsert ? "array-write" : undefined);
      assert.match(url.searchParams.get("requestId") ?? "", /^[0-9a-f-]{36}$/u);

      return HttpClientResponse.fromWeb(
        request,
        Response.json({
          data: {
            queryId: "query",
            queryResultFormat: "json",
            rowset: isInsert ? [["2"]] : [],
            rowtype: isInsert
              ? [{ name: "COUNT", scale: 0, type: "fixed" }]
              : [],
            statementTypeId: isInsert ? 12_544 : 20_480,
          },
          success: true,
        })
      );
    })
  );

  const rows = await Effect.runPromise(
    withTransaction(
      insertRows(input, { bindingMode: "array" }).pipe(
        Effect.provideService(CurrentQueryTag, "array-write")
      )
    ).pipe(
      Effect.provide(pooledLayer(config, { maxConnections: 1 })),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );

  assert.deepEqual(rows, [{ count: 2n }]);
  assert.deepEqual(statements, ["BEGIN TRANSACTION", insertSql, "COMMIT"]);
  assert.equal(
    paths.filter((entry) => entry === "/queries/v1/query-request").length,
    3
  );
});

test("a rejected array insert sends no second POST or scalar fallback", async () => {
  const paths: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      paths.push(url.pathname);

      if (url.pathname === "/session/v1/login-request") {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({
            data: { masterToken: "master", token: "physical" },
            success: true,
          })
        );
      }

      if (url.pathname === "/session") {
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ success: true })
        );
      }

      assert.equal(url.pathname, "/queries/v1/query-request");
      assert.ok(
        "body" in request.body && request.body.body instanceof Uint8Array
      );

      const { bindings, sqlText } = JSON.parse(
        new TextDecoder().decode(request.body.body)
      );

      assert.equal(sqlText, insertSql);
      assert.deepEqual(bindings, expectedBindings);

      return HttpClientResponse.fromWeb(
        request,
        Response.json({
          code: "123456",
          data: { queryId: "failed-insert", sqlState: "22000" },
          message: "server echoed private-bind",
          success: false,
        })
      );
    })
  );

  const failure = await Effect.runPromise(
    insertRows(input, { bindingMode: "array" }).pipe(
      Effect.provide(layerWithHttpClient(config)),
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.flip
    )
  );

  assert.equal(failure.kind, "statement");
  assert.equal(failure.queryId, "failed-insert");
  assert.equal(failure.sqlState, "22000");
  assert.doesNotMatch(JSON.stringify(failure), /private-bind/u);
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});

test("rejects an invalid mode before a lazy pool login and array mode on a legacy provider", async () => {
  const invalidOptions = JSON.parse('{"bindingMode":"private-invalid"}');
  const http = HttpClient.make(() => Effect.die("unexpected network request"));

  const invalid = await Effect.runPromise(
    Effect.gen(function* validateDirectPool() {
      const pool = yield* ConnectorSession;
      assert.ok(pool.insertRows);

      return yield* Effect.flip(pool.insertRows(input, invalidOptions));
    }).pipe(
      Effect.provide(pooledLayer(config)),
      Effect.provideService(HttpClient.HttpClient, http)
    )
  );

  assert.equal(invalid.kind, "configuration");
  assert.equal(invalid.operation, "bind");
  assert.doesNotMatch(JSON.stringify(invalid), /private-invalid/u);

  const legacy = ConnectorSession.of({
    execute: () => Effect.die("unexpected execute"),
    query: () => Effect.die("unexpected scalar fallback"),
    queryValues: () => Effect.die("unexpected queryValues"),
    stream: () => Stream.empty,
    streamArrowBatches: () => Stream.empty,
    streamValues: () => Stream.empty,
  });

  const unsupported = await Effect.runPromise(
    insertRows(input, { bindingMode: "array" }).pipe(
      Effect.provideService(ConnectorSession, legacy),
      Effect.flip
    )
  );

  assert.ok(unsupported instanceof SessionError);
  assert.equal(unsupported.kind, "unsupported");
  assert.equal(unsupported.operation, "bind");
});
