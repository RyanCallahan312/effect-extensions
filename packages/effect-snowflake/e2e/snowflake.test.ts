import assert from "node:assert/strict";
import { describe } from "node:test";

import type { SnowflakeClient } from "@rc312/effect-snowflake";
import { Effect, Exit, Layer, Scope } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

import { live as liveLayer } from "../examples/run.ts";
import {
  arrowExample,
  queryExample,
  streamExample,
  transactionExample,
} from "../examples/scenarios.ts";
import { liveTest } from "./live.ts";

// Each case builds its own client (and pool) from the environment, exactly as
// the runnable examples do.
const live = <A, E>(
  program: Effect.Effect<
    A,
    E,
    SqlClient.SqlClient | SnowflakeClient.SnowflakeClient
  >
) => Effect.runPromise(program.pipe(Effect.provide(liveLayer)));

describe("live: runnable examples", { concurrency: false }, () => {
  liveTest(
    "binds a precision-sensitive int64, text, boolean, and null",
    async () => {
      assert.deepEqual(await live(queryExample()), {
        enabled: true,
        id: "9007199254740993",
        label: "hello ? -- Snowflake",
        optional: null,
      });
    }
  );

  liveTest(
    "drains a row stream and reuses the pool after early termination",
    async () => {
      assert.deepEqual(await live(streamExample()), {
        firstRows: 10,
        status: "ok",
        totalRows: 1000,
      });
    }
  );

  liveTest(
    "commits a multi-row insert, fails a nested transaction, rolls back another, and drops its table",
    async () => {
      assert.deepEqual(await live(transactionExample()), {
        ids: [{ id: "1" }, { id: "2" }],
        nested: "transaction.nested",
      });
    }
  );

  liveTest(
    "binds Arrow parameters and retains schema for an empty Arrow result",
    async () => {
      assert.deepEqual(await live(arrowExample()), {
        emptyColumns: ["id"],
        emptyRows: 0,
        id: "9007199254740993",
      });
    }
  );

  liveTest(
    "rejects a retained client after the owning scope closes",
    async () => {
      const error = await Effect.runPromise(
        Effect.gen(function* retainClient() {
          const scope = yield* Scope.make();
          const context = yield* Layer.buildWithScope(liveLayer, scope);
          const sql = yield* Effect.provide(SqlClient.SqlClient, context);
          yield* Scope.close(scope, Exit.void);

          return yield* Effect.flip(sql`select 1`);
        })
      );

      assert.equal(error.reason.operation, "closed");
    }
  );
});
