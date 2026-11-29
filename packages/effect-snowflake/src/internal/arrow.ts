import type { RecordBatch, Table } from "apache-arrow";
import { Clock, Effect, References, Stream, Tracer } from "effect";
import type { Fiber, Scope } from "effect";
import type { Connection } from "effect/sql/SqlConnection";
import type { SqlError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";

import type { ArrowClient } from "../snowflake-arrow.ts";
import { arrowOf } from "./pooled-connection.ts";
import type { ArrowOperations } from "./pooled-connection.ts";

// The attribute names `Statement` sets on statement spans (private upstream).
const ATTR_DB_QUERY_TEXT = "db.query.text";
const ATTR_SQL_METHOD = "effect.sql.method";
const ATTR_CONNECTION_WAIT = "db.client.connection.wait_time_ms";

/** Arrow calls as `effect.sql.method`, named after their `ArrowClient` member. */
type ArrowMethod = "arrow.execute" | "arrow.query" | "arrow.stream";

// `Statement.SpanPropagationEnabled`, as `Statement` reads it.
const propagates = (fiber: Fiber.Fiber<unknown, unknown>) =>
  fiber.cache.tracerEnabled && fiber.getRef(Statement.SpanPropagationEnabled);

const recordConnectionWait = (span: Tracer.Span) =>
  Clock.currentTimeNanos.pipe(
    Effect.map((now) =>
      span.attribute(
        ATTR_CONNECTION_WAIT,
        Number(now - span.status.startTime) / 1e6
      )
    )
  );

/**
 * Arrow operations on the active `withTransaction` connection of this client,
 * or otherwise on a fresh lease from the pool (the same lookup `SqlClient.make`
 * uses for statements).
 *
 * Spans follow `Statement`'s: named by `Statement.SpanNameGenerator`, kind
 * `client`, the client's span attributes, `effect.sql.method` and the SQL text as
 * `db.query.text`. The parameter table (bind values) is never recorded.
 * `Statement.SpanPropagationEnabled` parents the native work under the span
 * and records the connection wait, as for statements.
 */
export const make = (
  acquire: Effect.Effect<Connection, SqlError, Scope.Scope>,
  spanAttributes: readonly (readonly [string, unknown])[]
): ArrowClient => {
  const operations = acquire.pipe(Effect.flatMap(arrowOf));

  // The connection for one call, with `Statement`'s span setup applied to
  // `span`. `propagate` means the caller provides `span` as the parent.
  const traced = (
    span: Tracer.Span,
    fiber: Fiber.Fiber<unknown, unknown>,
    method: ArrowMethod,
    sql: string
  ) => {
    for (const [key, value] of spanAttributes) {
      span.attribute(key, value);
    }

    span.attribute(ATTR_SQL_METHOD, method);
    span.attribute(ATTR_DB_QUERY_TEXT, sql);

    const propagate = propagates(fiber);

    return {
      operations:
        propagate && fiber.getRef(References.TracerTimingEnabled)
          ? Effect.tap(operations, () => recordConnectionWait(span))
          : operations,
      propagate,
    };
  };

  const run = <A>(
    method: ArrowMethod,
    sql: string,
    use: (arrow: ArrowOperations) => Effect.Effect<A, SqlError>
  ) =>
    Effect.withFiber((fiber) =>
      Effect.useSpan(
        fiber.getRef(Statement.SpanNameGenerator)(spanAttributes),
        { kind: "client" },
        (span) => {
          const call = traced(span, fiber, method, sql);

          const execute = call.operations.pipe(
            Effect.flatMap(use),
            Effect.scoped
          );

          return call.propagate
            ? Effect.provideService(execute, Tracer.ParentSpan, span)
            : execute;
        }
      )
    );

  return {
    execute: (sql: string, parameters?: Table) =>
      run("arrow.execute", sql, (arrow) => arrow.execute(sql, parameters)),
    query: (sql: string, parameters?: Table) =>
      run("arrow.query", sql, (arrow) => arrow.query(sql, parameters)),
    // As `Statement.stream`: the span lives in the stream's scope and ends
    // with the stream.
    stream: (
      sql: string,
      parameters?: Table
    ): Stream.Stream<RecordBatch, SqlError> =>
      Stream.unwrap(
        Effect.withFiber((fiber) =>
          Effect.makeSpanScoped(
            fiber.getRef(Statement.SpanNameGenerator)(spanAttributes),
            { kind: "client" }
          ).pipe(
            Effect.map((span) => {
              const call = traced(span, fiber, "arrow.stream", sql);

              const batches = Stream.unwrap(
                call.operations.pipe(
                  Effect.map((arrow) => arrow.stream(sql, parameters))
                )
              );

              return call.propagate
                ? Stream.provideService(batches, Tracer.ParentSpan, span)
                : batches;
            })
          )
        )
      ),
  };
};
