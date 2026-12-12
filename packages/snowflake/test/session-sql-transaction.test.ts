import assert from "node:assert/strict";
import { test } from "node:test";

import { Deferred, Effect, Fiber, Layer, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import { layerWithHttpClient } from "../src/session-sql.ts";
import { ConnectorSession, withTransaction } from "../src/session.ts";

test(
  "a transaction keeps one session across SQL, raw reads and reservation and releases it before afterCommit",
  { timeout: 5000 },
  async () => {
    const queries: string[] = [];
    let logins = 0;
    let logouts = 0;

    const mock: typeof fetch = async (input, init) => {
      const url = new URL(String(input));

      if (url.pathname === "/session/v1/login-request") {
        logins += 1;

        return Response.json({
          data: { token: "same-session" },
          success: true,
        });
      }

      const auth = new Headers(init?.headers).get("authorization");
      assert.equal(auth, 'Snowflake Token="same-session"');

      if (url.pathname === "/session") {
        logouts += 1;

        return Response.json({ success: true });
      }

      assert.equal(url.pathname, "/queries/v1/query-request");
      const { sqlText } = await new Request(url, init).json();
      queries.push(sqlText);

      return Response.json({
        data: {
          queryId: `q-${queries.length}`,
          queryResultFormat: "json",
          rowset: [["1"]],
          rowtype: [{ name: "N", scale: 0, type: "fixed" }],
          total: 1,
        },
        success: true,
      });
    };

    const layer = layerWithHttpClient({
      account: "test",
      token: Redacted.make("test-token"),
      username: "test",
    }).pipe(
      Layer.provide(
        FetchHttpClient.layer.pipe(
          Layer.provide(Layer.succeed(FetchHttpClient.Fetch, mock))
        )
      )
    );

    await Effect.runPromise(
      Effect.gen(function* verifySessionOwnership() {
        const sql = yield* SqlClient;
        const raw = yield* ConnectorSession;
        const entered = yield* Deferred.make<boolean>();
        const resume = yield* Deferred.make<boolean>();

        const tx = yield* Effect.forkChild(
          sql.withTransaction(
            Effect.gen(function* tx() {
              assert.deepEqual(yield* sql`first`, [{ N: 1n }]);
              assert.deepEqual(yield* raw.queryValues("raw-inside"), [[1n]]);
              const reserved = yield* Effect.scoped(sql.reserve);
              yield* reserved.executeValues("reserved-inside", []);

              const nested = yield* Effect.flip(
                sql.withTransaction(Effect.die("nested body ran"))
              );

              assert.equal(nested.reason.operation, "transaction");
              yield* sql.afterCommit(
                raw.query("after-commit").pipe(Effect.asVoid, Effect.orDie)
              );
              yield* Deferred.succeed(entered, true);
              yield* Deferred.await(resume);

              return yield* Effect.context<never>();
            })
          )
        );

        yield* Deferred.await(entered);

        const outsider = yield* Effect.forkChild(raw.query("outside"), {
          startImmediately: true,
        });

        assert.equal(queries.includes("outside"), false);
        yield* Deferred.succeed(resume, true);
        const oldContext = yield* Fiber.join(tx);
        yield* Fiber.join(outsider);

        const stale = yield* raw
          .query("stale")
          .pipe(Effect.provideContext(oldContext), Effect.flip);

        assert.ok(stale.message);

        const reserved = yield* Effect.scoped(sql.reserve);

        const expired = yield* Effect.flip(
          reserved.executeValues("expired", [])
        );

        assert.ok(expired.reason.message);

        const rolledBack = yield* Effect.flip(
          withTransaction(
            Effect.gen(function* rolledBack() {
              yield* raw.query("raw-transaction");

              return yield* Effect.fail("undo");
            })
          )
        );

        assert.equal(rolledBack, "undo");

        // The SQL wrapper owns afterCommit even when the body also uses
        // the lower-level connector. A failed body discards its callbacks.
        const failed = yield* Effect.flip(
          sql.withTransaction(
            Effect.gen(function* mixedTransaction() {
              yield* raw.query("mixed-transaction");
              yield* sql.afterCommit(
                raw.query("unexpected").pipe(Effect.asVoid, Effect.orDie)
              );

              return yield* Effect.fail("undo-mixed");
            })
          )
        );

        assert.equal(failed, "undo-mixed");
      }).pipe(Effect.provide(layer))
    );

    assert.deepEqual(queries.slice(0, 5), [
      "BEGIN TRANSACTION",
      "first",
      "raw-inside",
      "reserved-inside",
      "COMMIT",
    ]);
    assert.deepEqual(queries.slice(5, 7).toSorted(), [
      "after-commit",
      "outside",
    ]);
    assert.deepEqual(queries.slice(7), [
      "BEGIN TRANSACTION",
      "raw-transaction",
      "ROLLBACK",
      "BEGIN TRANSACTION",
      "mixed-transaction",
      "ROLLBACK",
    ]);
    assert.equal(logins, 1);
    assert.equal(logouts, 1);
  }
);
