import assert from "node:assert/strict";
import { describe, it } from "node:test";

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

// Each case builds its own client (and pool) from the environment.
const live = <A, E>(
  program: Effect.Effect<
    A,
    E,
    SqlClient.SqlClient | SnowflakeClient.SnowflakeClient
  >
) => Effect.runPromise(program.pipe(Effect.provide(liveLayer)));

// Opt in at the test-process boundary. Ordinary unit tests never contact Snowflake.
describe(
  "Snowflake ADBC live examples",
  { concurrency: false, skip: process.env.SNOWFLAKE_E2E !== "1" },
  () => {
    it(
      "binds a precision-sensitive int64, text, boolean, and null",
      { timeout: 120_000 },
      async () => {
        assert.deepEqual(await live(queryExample()), {
          enabled: true,
          id: "9007199254740993",
          label: "hello ? -- Snowflake",
          optional: null,
        });
      }
    );

    it(
      "drains a row stream and reuses the pool after early termination",
      { timeout: 120_000 },
      async () => {
        assert.deepEqual(await live(streamExample()), {
          firstRows: 10,
          status: "ok",
          totalRows: 1000,
        });
      }
    );

    it(
      "commits a multi-row insert, fails a nested transaction, rolls back another, and drops its table",
      { timeout: 120_000 },
      async () => {
        assert.deepEqual(await live(transactionExample()), {
          ids: [{ id: "1" }, { id: "2" }],
          nested: "transaction.nested",
        });
      }
    );

    it(
      "binds Arrow parameters and retains schema for an empty Arrow result",
      { timeout: 120_000 },
      async () => {
        assert.deepEqual(await live(arrowExample()), {
          emptyColumns: ["id"],
          emptyRows: 0,
          id: "9007199254740993",
        });
      }
    );

    it(
      "rejects a retained client after the owning scope closes",
      { timeout: 120_000 },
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
  }
);
