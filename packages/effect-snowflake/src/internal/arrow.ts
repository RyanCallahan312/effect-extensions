import type { RecordBatch, Table } from "apache-arrow";
import { Clock, Effect, Option, References, Stream, Tracer } from "effect";
import type { Fiber, Scope } from "effect";
import type * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";

import type { ArrowClient } from "../snowflake-arrow.ts";
import { internalsOf } from "./pooled-connection.ts";
import type { PooledConnection } from "./pooled-connection.ts";

// The attribute names `Statement` sets on statement spans (private upstream).
const ATTR_DB_QUERY_TEXT = "db.query.text";
const ATTR_SQL_METHOD = "effect.sql.method";
const ATTR_CONNECTION_WAIT = "db.client.connection.wait_time_ms";

/** Arrow calls as `effect.sql.method`, named after their `ArrowClient` member. */
type ArrowMethod = "arrow.execute" | "arrow.query" | "arrow.stream";

// `Statement.SpanPropagationEnabled`, as `Statement` reads it.
const propagates = (fiber: Fiber.Fiber<unknown, unknown>) =>
  fiber.cache.tracerEnabled && fiber.getRef(Statement.SpanPropagationEnabled);

// Upstream's connection-wait measurement: from the span's start to the
// connection hand-off, only when spans are timed.
const waitClock = (fiber: Fiber.Fiber<unknown, unknown>) =>
  fiber.getRef(References.TracerTimingEnabled)
    ? fiber.getRef(Clock.Clock)
    : undefined;

const recordConnectionWait = (span: Tracer.Span, clock: Clock.Clock) =>
  span.attribute(
    ATTR_CONNECTION_WAIT,
    Number(clock.currentTimeNanosUnsafe() - span.status.startTime) / 1e6
  );

/**
 * Arrow operations on the active `withTransaction` connection of this client,
 * or otherwise on a fresh lease from the pool (the same lookup `SqlClient.make`
 * uses for statements).
 *
 * Spans follow `Statement`'s: named by `Statement.spanName`, kind `client`,
 * the client's span attributes, `effect.sql.method` and the SQL text as
 * `db.query.text`. The parameter table (bind values) is never recorded.
 * `Statement.SpanPropagationEnabled` parents the native work under the span
 * and records the connection wait, as for statements.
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

  const spanName = Statement.spanName(spanAttributes);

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
    const clock = propagate ? waitClock(fiber) : undefined;

    return {
      connection:
        clock === undefined
          ? connection
          : connection.pipe(
              Effect.map((pooled) => {
                recordConnectionWait(span, clock);

                return pooled;
              })
            ),
      propagate,
    };
  };

  const run = <A>(
    method: ArrowMethod,
    sql: string,
    use: (pooled: PooledConnection) => Effect.Effect<A, SqlError>
  ) =>
    Effect.useSpan(spanName, { kind: "client" }, (span) =>
      Effect.withFiber((fiber) => {
        const call = traced(span, fiber, method, sql);

        const execute = call.connection.pipe(
          Effect.flatMap(use),
          Effect.scoped
        );

        return call.propagate
          ? Effect.provideService(execute, Tracer.ParentSpan, span)
          : execute;
      })
    );

  return {
    execute: (sql: string, parameters?: Table) =>
      run("arrow.execute", sql, (pooled) =>
        pooled.arrow.execute(sql, parameters)
      ),
    query: (sql: string, parameters?: Table) =>
      run("arrow.query", sql, (pooled) => pooled.arrow.query(sql, parameters)),
    // As `Statement.stream`: the span lives in the stream's scope and ends
    // with the stream.
    stream: (
      sql: string,
      parameters?: Table
    ): Stream.Stream<RecordBatch, SqlError> =>
      Stream.unwrap(
        Effect.makeSpanScoped(spanName, { kind: "client" }).pipe(
          Effect.flatMap((span) =>
            Effect.withFiber((fiber) => {
              const call = traced(span, fiber, "arrow.stream", sql);

              const batches = call.connection.pipe(
                Effect.map((pooled) => pooled.arrow.stream(sql, parameters))
              );

              return call.propagate
                ? Effect.succeed(
                    Stream.provideService(
                      Stream.unwrap(batches),
                      Tracer.ParentSpan,
                      span
                    )
                  )
                : batches;
            })
          )
        )
      ),
  };
};
