import type { RecordBatch, Table } from "apache-arrow";
import { Effect, Option, Stream } from "effect";
import type { Scope } from "effect";
import type * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import type { ArrowClient } from "../snowflake-arrow.ts";
import { internalsOf } from "./pooled-connection.ts";
import type { PooledConnection } from "./pooled-connection.ts";

/**
 * Arrow operations on the active `withTransaction` connection of this client,
 * or otherwise on a fresh lease from the pool (the same lookup `SqlClient.make`
 * uses for statements).
 */
export const make = (
  acquire: Effect.Effect<PooledConnection, SqlError, Scope.Scope>,
  transactionService: SqlClient.SqlClient["transactionService"],
  spanAttributes: readonly (readonly [string, unknown])[]
): ArrowClient => {
  const connection = Effect.flatMap(
    Effect.serviceOption(transactionService),
    Option.match({
      onNone: () => acquire,
      onSome: ([current]) => internalsOf(current),
    })
  );

  const attributes = Object.fromEntries(spanAttributes);

  return {
    execute: (sql: string, parameters?: Table) =>
      connection.pipe(
        Effect.flatMap((pooled) => pooled.arrow.execute(sql, parameters)),
        Effect.scoped,
        Effect.withSpan("SnowflakeArrow.execute", {
          attributes,
          kind: "client",
        })
      ),
    query: (sql: string, parameters?: Table) =>
      connection.pipe(
        Effect.flatMap((pooled) => pooled.arrow.query(sql, parameters)),
        Effect.scoped,
        Effect.withSpan("SnowflakeArrow.query", { attributes, kind: "client" })
      ),
    stream: (
      sql: string,
      parameters?: Table
    ): Stream.Stream<RecordBatch, SqlError> =>
      connection.pipe(
        Effect.map((pooled) => pooled.arrow.stream(sql, parameters)),
        Stream.unwrap,
        Stream.withSpan("SnowflakeArrow.stream", {
          attributes,
          kind: "client",
        })
      ),
  };
};
