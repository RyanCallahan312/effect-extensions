import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import type { Schema } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";

import { make, SessionError } from "../src/session.ts";

const options = {
  account: "fixture",
  token: Redacted.make("private-login-token"),
  username: "fixture",
};

const counter = (name: string) => ({
  name,
  precision: 38,
  scale: 0,
  type: "fixed",
});

const inserted = counter("number of rows inserted");
const updated = counter("number of rows updated");
const multiJoined = counter("number of multi-joined rows updated");
const exact = 9_007_199_254_740_993n;
const queryId = "fixture-statement";
const sqlPath = "/queries/v1/query-request";
const loginPath = "/session/v1/login-request";
const logoutPath = "/session";

const mockSession = (
  result: Schema.Json,
  status = 200,
  requests: string[] = []
) =>
  HttpClient.make((request, url) => {
    requests.push(url.pathname);

    if (url.pathname === loginPath) {
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          Response.json({
            data: { token: "private-session-token" },
            success: true,
          })
        )
      );
    }

    if (url.pathname === logoutPath) {
      return Effect.succeed(
        HttpClientResponse.fromWeb(request, Response.json({ success: true }))
      );
    }

    assert.equal(url.pathname, sqlPath);

    return Effect.succeed(
      HttpClientResponse.fromWeb(request, Response.json(result, { status }))
    );
  });

test("projects JSON DML through indexed batches, named and positional reads, and row streams", async () => {
  const http = mockSession({
    data: {
      queryId,
      queryResultFormat: "json",
      rowset: [[String(exact), "2", "1"]],
      rowtype: [inserted, updated, multiJoined],
      statementTypeId: 13_312,
      // Connector totals may count affected rows, not output rows.
      total: 100,
    },
    success: true,
  });

  await Effect.runPromise(
    Effect.gen(function* executeDml() {
      const session = yield* make(options);

      const result = yield* session.execute(
        "merge into target using source on true when matched then update set id = ?"
      );

      assert.equal(result.format, "json");
      assert.equal(result.queryId, queryId);
      assert.equal(result.statementTypeId, 13_312);
      assert.equal(result.numRows, 1);
      assert.equal(result.rowsAffected, exact + 2n);
      assert.deepEqual(result.columns, [inserted, updated, multiJoined]);
      assert.equal(result.batches[0]?.get(0, 0), exact);
      assert.deepEqual(yield* session.query("update target set id = 1"), [
        {
          "number of multi-joined rows updated": 1n,
          "number of rows inserted": exact,
          "number of rows updated": 2n,
        },
      ]);
      assert.deepEqual(yield* session.queryValues("update target set id = 1"), [
        [exact, 2n, 1n],
      ]);
      assert.deepEqual(
        yield* Stream.runCollect(
          session.streamValues("update target set id = 1")
        ),
        [[exact, 2n, 1n]]
      );

      const rejected = yield* Effect.flip(
        Stream.runCollect(
          session.streamArrowBatches("update target set id = 1")
        )
      );

      assert.equal(rejected.kind, "unsupported");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );
});

test("prefers populated JSON over an empty inferred Arrow payload", async () => {
  const http = mockSession({
    data: {
      queryId,
      rowset: [["5"]],
      rowsetBase64: "",
      rowtype: [inserted],
      statementTypeId: 12_544,
      total: 5,
    },
    success: true,
  });

  const result = await Effect.runPromise(
    Effect.gen(function* inferJson() {
      const session = yield* make(options);

      return yield* session.execute("insert into target select * from source");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(result.format, "json");
  assert.equal(result.rowsAffected, 5n);
});

for (const [label, extra] of Object.entries({
  "an explicit Arrow response containing JSON rows": {
    queryResultFormat: "arrow",
    rowsetBase64: "",
    total: 0,
  },
  "an inconsistent total for an unknown statement": {
    statementTypeId: 42,
    total: 4,
  },
  "an unclassified inconsistent total": { total: 4 },
  "contradictory populated Arrow and JSON rows": {
    rowsetBase64: "AQI=",
    total: 1,
  },
})) {
  test(`rejects ${label}`, async () => {
    const http = mockSession({
      data: { queryId, rowset: [["1"]], rowtype: [inserted], ...extra },
      success: true,
    });

    const error = await Effect.runPromise(
      Effect.gen(function* rejectAmbiguousResult() {
        const session = yield* make(options);

        return yield* Effect.flip(session.execute("SELECT 1"));
      }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
    );

    assert.equal(error.kind, "protocol");
    assert.equal(error.queryId, queryId);
  });
}

test("accepts legacy untagged JSON status and does not infer DML from SQL or labels", async () => {
  const http = mockSession({
    data: {
      queryId,
      rowset: [["1"]],
      rowtype: [inserted],
      statementTypeId: 4096,
      total: 1,
    },
    success: true,
  });

  const result = await Effect.runPromise(
    Effect.gen(function* executeStatement() {
      const session = yield* make(options);

      return yield* session.execute("insert into whatever values (1)");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(result.format, "json");
  assert.equal(result.batches[0]?.get(0, 0), 1n);
  assert.equal(result.rowsAffected, undefined);
});

const encoded = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
).toString("base64");

test("accepts Arrow result envelopes for DDL and transaction control", async () => {
  await Effect.runPromise(
    Effect.forEach(
      [24_576, 20_480],
      (statementTypeId) =>
        Effect.gen(function* statusResult() {
          const session = yield* make(options);
          const result = yield* session.execute("commit");
          assert.equal(result.format, "arrow");
          assert.equal(result.statementTypeId, statementTypeId);
          assert.equal(result.rowsAffected, undefined);
          assert.equal(result.numRows, 1);
          assert.equal(result.batches[0]?.get(0, 0), exact);
        }).pipe(
          Effect.scoped,
          Effect.provideService(
            HttpClient.HttpClient,
            mockSession({
              data: {
                queryId,
                queryResultFormat: "arrow",
                rowsetBase64: encoded,
                rowtype: [
                  { name: "ID", precision: 38, scale: 0, type: "fixed" },
                  { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
                  { name: "B", type: "boolean" },
                  { name: "OCTETS", type: "binary" },
                  { name: "TXT", type: "text" },
                ],
                statementTypeId,
                total: 1,
              },
              success: true,
            })
          )
        ),
      { discard: true }
    )
  );
});

test("accepts a successful transaction command without a rowset", async () => {
  const http = mockSession({
    data: { queryId, statementTypeId: 20_480 },
    success: true,
  });

  const result = await Effect.runPromise(
    Effect.gen(function* executeBoundary() {
      const session = yield* make(options);

      return yield* session.execute("rollback");
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(result.queryId, queryId);
  assert.equal(result.statementTypeId, 20_480);
  assert.equal(result.format, "json");
  assert.deepEqual(result.batches, []);
  assert.equal(result.numRows, 0);
  assert.equal(result.rowsAffected, undefined);
});

test("does not replay or report success for an ambiguous write failure", async () => {
  const paths: string[] = [];
  const http = mockSession({ message: "private write failure" }, 500, paths);

  const result = await Effect.runPromise(
    Effect.gen(function* failedWrite() {
      const session = yield* make(options);

      const failure = yield* Effect.flip(
        session.execute("insert into target values (?)", ["private value"])
      );

      const closed = yield* Effect.flip(session.execute("select 1"));
      assert.match(closed.message, /closed/u);

      return failure;
    }).pipe(Effect.scoped, Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.ok(result instanceof SessionError);
  assert.equal(result.status, 500);
  assert.doesNotMatch(JSON.stringify(result), /private/u);
  assert.deepEqual(paths, [loginPath, sqlPath, logoutPath]);
});
