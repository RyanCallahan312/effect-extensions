import assert from "node:assert/strict";
import type { TestContext } from "node:test";

import { SnowflakeError } from "@rc312/effect-snowflake";
import { Effect } from "effect";
import { isSqlError } from "effect/sql/SqlError";

import { withSql } from "./live.ts";

/** One bound value read back through `select ?::<cast> as "V"`. */
export const roundTrip = <A>(value: A, cast: string) =>
  withSql((sql) =>
    sql<{
      readonly V: unknown;
    }>`select ${value}::${sql.literal(cast)} as "V"`.pipe(
      Effect.map(([row]) => {
        assert.ok(row !== undefined && "V" in row, "expected a row with V");

        return row.V;
      })
    )
  );

/** Older drivers return ADBC NotImplemented for Date and binary binds. */
export const newerDriver = <A, E, R>(
  context: Pick<TestContext, "skip">,
  run: Effect.Effect<A, E, R>
) =>
  run.pipe(
    Effect.catchIf(
      (error) =>
        isSqlError(error) &&
        error.reason.cause instanceof SnowflakeError &&
        error.reason.cause.code === "NotImplemented",
      () =>
        Effect.sync(() =>
          context.skip("the loaded Snowflake ADBC driver predates go/v1.11.0")
        )
    )
  );
