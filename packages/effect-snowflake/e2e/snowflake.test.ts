import assert from "node:assert/strict";
import { describe } from "node:test";

import { Effect, Exit, Layer, Scope } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

import {
  arrowExample,
  queryExample,
  streamExample,
  transactionExample,
} from "../examples/scenarios.ts";
import { liveLayer, liveTest } from "./live.ts";

// Each case builds its own client (and pool) from the environment, exactly as
// the runnable examples do.
const layer = liveLayer();

describe("live: runnable examples", { concurrency: false }, () => {
  liveTest("binds a precision-sensitive int64, text, boolean, and null", () =>
    Effect.gen(function* checkQueryExample() {
      assert.deepEqual(yield* queryExample().pipe(Effect.provide(layer)), {
        enabled: true,
        id: "9007199254740993",
        label: "hello ? -- Snowflake",
        optional: null,
      });
    })
  );

  liveTest(
    "drains a row stream and reuses the pool after early termination",
    () =>
      Effect.gen(function* checkStreamExample() {
        assert.deepEqual(yield* streamExample().pipe(Effect.provide(layer)), {
          firstRows: 10,
          status: "ok",
          totalRows: 1000,
        });
      })
  );

  liveTest(
    "commits a multi-row insert, fails a nested transaction, rolls back another, and drops its table",
    () =>
      Effect.gen(function* checkTransactionExample() {
        assert.deepEqual(
          yield* transactionExample().pipe(Effect.provide(layer)),
          {
            ids: [{ id: "1" }, { id: "2" }],
            nested: "transaction.nested",
          }
        );
      })
  );

  liveTest(
    "binds Arrow parameters and retains schema for an empty Arrow result",
    () =>
      Effect.gen(function* checkArrowExample() {
        assert.deepEqual(yield* arrowExample().pipe(Effect.provide(layer)), {
          emptyColumns: ["id"],
          emptyRows: 0,
          id: "9007199254740993",
        });
      })
  );

  liveTest("rejects a retained client after the owning scope closes", () =>
    Effect.gen(function* retainClient() {
      const scope = yield* Scope.fork(yield* Scope.Scope);
      const context = yield* Layer.buildWithScope(layer, scope);
      const sql = yield* Effect.provide(SqlClient.SqlClient, context);
      yield* Scope.close(scope, Exit.void);

      const error = yield* Effect.flip(sql`select 1`);
      assert.equal(error.reason.operation, "closed");
    })
  );
});
