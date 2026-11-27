import assert from "node:assert/strict";
import { after, describe } from "node:test";

import { Duration, Effect, Exit, Fiber, Layer, Scope, Stream } from "effect";
import * as SqlClient from "effect/sql/SqlClient";
import { StatementTimeoutError, UnknownError } from "effect/sql/SqlError";

import {
  causeOf,
  currentSession,
  currentTransaction,
  idsOf,
  liveLayer,
  liveRuntime,
  liveTest,
  queryHistory,
  uniqueName,
  withTable,
  withSql,
} from "./live.ts";

// Long enough for a cancel from a fresh control session (it logs in on first
// use), short enough to tell a landed cancel from a 60-second statement.
const cancelTimeout = "15 seconds";
const cancelBoundMs = 15_000;

// One connection, so reuse (or replacement) shows in CURRENT_SESSION().
const runtime = liveRuntime({ cancelTimeout, maxConnections: 1 });

// A second client: its own sessions, for cancelling the first one by hand.
const other = liveRuntime({ maxConnections: 1 });

after(() => Promise.all([runtime.dispose(), other.dispose()]));

const millis = (duration: Duration.Duration) => Duration.toMillis(duration);

/** Fork `statement`, let it reach the warehouse, then interrupt it. */
const interruptAfterStart = <A, E, R>(statement: Effect.Effect<A, E, R>) =>
  Effect.gen(function* interrupt() {
    const fiber = yield* Effect.forkChild(statement);
    yield* Effect.sleep("3 seconds");
    const [elapsed] = yield* Effect.timed(Fiber.interrupt(fiber));

    return millis(elapsed);
  });

describe("live: streams", { concurrency: false }, () => {
  liveTest("drains a row stream and reuses its connection", async () => {
    const result = await runtime.runPromise(
      withSql((sql) =>
        Effect.gen(function* drain() {
          const before = yield* currentSession;

          const rows = yield* Stream.runCount(
            sql`select seq8() as "N" from table(generator(rowcount => 10000))`
              .stream
          );

          return { after: yield* currentSession, before, rows };
        })
      )
    );

    assert.equal(result.rows, 10_000);
    assert.equal(result.after, result.before);
  });

  liveTest(
    "revalidates and reuses a connection after an abandoned stream",
    async () => {
      const result = await runtime.runPromise(
        withSql((sql) =>
          Effect.gen(function* abandon() {
            const before = yield* currentSession;

            const taken = yield* Stream.runCount(
              sql`select seq8() as "N" from table(generator(rowcount => 100000))`.stream.pipe(
                Stream.take(5)
              )
            );

            return {
              after: yield* currentSession,
              before,
              idle: yield* currentTransaction,
              taken,
            };
          })
        )
      );

      assert.equal(result.taken, 5);
      assert.equal(result.idle, null);
      assert.equal(result.after, result.before);
    }
  );

  liveTest(
    "fails fast with connection.busy when a transaction statement runs while its stream is open",
    async () => {
      const error = await runtime.runPromise(
        withSql((sql) =>
          sql`select seq8() as "N" from table(generator(rowcount => 10))`.stream.pipe(
            Stream.runForEach(() => sql`select 1`),
            sql.withTransaction,
            Effect.flip
          )
        )
      );

      assert.ok(error.reason instanceof UnknownError);
      assert.equal(error.reason.operation, "connection.busy");
    }
  );
});

describe("live: cancellation and shutdown", { concurrency: false }, () => {
  liveTest(
    "interrupting SYSTEM$WAIT cancels it server-side, returns within cancelTimeout, and reuses the connection",
    async (context) => {
      const marker = uniqueName("CANCEL");

      const result = await runtime.runPromise(
        withSql((sql) =>
          Effect.gen(function* cancelWait() {
            const before = yield* currentSession;

            const elapsed = yield* interruptAfterStart(
              sql.unsafe(`select system$wait(60) as ${marker}`)
            );

            return {
              after: yield* currentSession,
              before,
              elapsed,
              history: yield* queryHistory(String(before), marker),
            };
          })
        )
      );

      context.diagnostic(`interrupt returned after ${result.elapsed} ms`);
      assert.ok(result.elapsed < cancelBoundMs, "interrupt was bounded");
      // Settled in time → quarantined, revalidated and reused (not retired).
      assert.equal(result.after, result.before);
      context.diagnostic(
        `server status ${result.history?.EXECUTION_STATUS}, error ${result.history?.ERROR_CODE}`
      );
      assert.match(String(result.history?.ERROR_CODE), /^0*604$/u);
    }
  );

  liveTest(
    "interrupting a warehouse generator query cancels it and reuses the connection",
    async (context) => {
      const result = await runtime.runPromise(
        withSql((sql) =>
          Effect.gen(function* cancelGenerator() {
            const before = yield* currentSession;

            const elapsed = yield* interruptAfterStart(
              sql`select count(*) as "C" from table(generator(timelimit => 60))`
            );

            return { after: yield* currentSession, before, elapsed };
          })
        )
      );

      context.diagnostic(`interrupt returned after ${result.elapsed} ms`);
      assert.ok(result.elapsed < cancelBoundMs, "interrupt was bounded");
      assert.equal(result.after, result.before);
    }
  );

  liveTest(
    "a statement cancelled by SYSTEM$CANCEL_ALL_QUERIES fails with StatementTimeoutError, 57014 / 604",
    async () => {
      const error = await runtime.runPromise(
        withSql((sql) =>
          Effect.gen(function* cancelledByHand() {
            const session = String(yield* currentSession);
            assert.match(session, /^[0-9]+$/u);

            const fiber = yield* Effect.forkChild(
              Effect.flip(sql`select system$wait(60) as "W"`)
            );

            yield* Effect.sleep("3 seconds");
            // Not an interruption: someone else's cancel, seen by the caller.
            yield* Effect.promise(() =>
              other.runPromise(
                withSql(
                  (control) =>
                    control`select system$cancel_all_queries(${control.literal(session)}) as "R"`
                )
              )
            );

            return yield* Fiber.join(fiber);
          })
        )
      );

      assert.ok(error.reason instanceof StatementTimeoutError);
      assert.equal(error.isRetryable, true);
      assert.equal(causeOf(error).sqlState, "57014");
      assert.equal(causeOf(error).vendorCode, 604);
    }
  );

  liveTest(
    "interrupting withTransaction during a statement rolls back and reuses the connection",
    async (context) => {
      const result = await runtime.runPromise(
        withTable("ID number(38, 0)", (table) =>
          withSql((sql) =>
            Effect.gen(function* cancelTransaction() {
              const before = yield* currentSession;

              const elapsed = yield* interruptAfterStart(
                sql`insert into ${sql(table)} ${sql.insert({ ID: 1 })}`.pipe(
                  Effect.andThen(sql`select system$wait(60) as "W"`),
                  sql.withTransaction
                )
              );

              return {
                after: yield* currentSession,
                before,
                elapsed,
                idle: yield* currentTransaction,
                ids: yield* idsOf(table),
              };
            })
          )
        )
      );

      context.diagnostic(`interrupt returned after ${result.elapsed} ms`);
      assert.ok(result.elapsed < cancelBoundMs, "interrupt was bounded");
      assert.deepEqual(result.ids, []);
      assert.equal(result.idle, null);
      assert.equal(result.after, result.before);
    }
  );

  liveTest(
    "closing the client with a statement in flight is bounded and cancels it",
    async (context) => {
      const marker = uniqueName("SHUTDOWN");

      const result = await Effect.runPromise(
        Effect.gen(function* shutdown() {
          const scope = yield* Scope.make();

          const services = yield* Layer.buildWithScope(
            liveLayer({ cancelTimeout: "5 seconds", maxConnections: 1 }),
            scope
          );

          const sql = yield* Effect.provide(SqlClient.SqlClient, services);
          const session = yield* Effect.provide(currentSession, services);

          const fiber = yield* Effect.forkChild(
            Effect.flip(sql.unsafe(`select system$wait(60) as ${marker}`))
          );

          yield* Effect.sleep("3 seconds");
          const [elapsed] = yield* Effect.timed(Scope.close(scope, Exit.void));

          return {
            elapsed: millis(elapsed),
            error: yield* Fiber.join(fiber),
            session: String(session),
          };
        })
      );

      context.diagnostic(`client scope closed after ${result.elapsed} ms`);
      // About 2 × cancelTimeout plus native closes.
      assert.ok(result.elapsed < 30_000, "shutdown was bounded");
      assert.equal(result.error.reason.operation, "closed");

      const history = await other.runPromise(
        queryHistory(result.session, marker)
      );

      context.diagnostic(
        `server status ${history?.EXECUTION_STATUS}, error ${history?.ERROR_CODE}`
      );
      assert.match(String(history?.ERROR_CODE), /^0*604$/u);
    }
  );
});
