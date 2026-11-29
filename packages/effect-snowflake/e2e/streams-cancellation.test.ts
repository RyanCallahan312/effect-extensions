import assert from "node:assert/strict";
import { describe } from "node:test";
import type { TestContext } from "node:test";

import { Duration, Effect, Exit, Fiber, Layer, Scope, Stream } from "effect";
import * as SqlClient from "effect/sql/SqlClient";
import { StatementTimeoutError, UnknownError } from "effect/sql/SqlError";

import {
  causeOf,
  currentSession,
  currentTransaction,
  idsOf,
  liveClient,
  liveLayer,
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
const db = liveClient({ cancelTimeout, maxConnections: 1 });

// A second client: its own session, to observe or cancel the first client's work.
const other = liveClient({ maxConnections: 1 });

const millis = (duration: Duration.Duration) => Duration.toMillis(duration);

const running = (session: string | undefined, marker: string) =>
  other(queryHistory(String(session), marker, "running"));

const assertCancelled = (
  context: TestContext,
  session: string | undefined,
  marker: string
) =>
  other(queryHistory(String(session), marker, "terminal")).pipe(
    Effect.tap((history) =>
      Effect.sync(() => {
        context.diagnostic(
          `server status ${history.EXECUTION_STATUS}, error ${history.ERROR_CODE}`
        );
        assert.match(history.ERROR_CODE ?? "", /^0*604$/u);
      })
    )
  );

/** Interrupt only once the observer sees the specific statement running. */
const interruptAfterStart = <A, E, R>(
  statement: Effect.Effect<A, E, R>,
  session: string | undefined,
  marker: string
) =>
  Effect.gen(function* interrupt() {
    const fiber = yield* Effect.forkChild(statement);
    yield* running(session, marker);
    const [elapsed] = yield* Effect.timed(Fiber.interrupt(fiber));

    return millis(elapsed);
  });

describe("live: streams", { concurrency: false }, () => {
  liveTest("drains a row stream and reuses its connection", () =>
    Effect.gen(function* testDrain() {
      const result = yield* db(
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
    })
  );

  liveTest(
    "revalidates and reuses a connection after an abandoned stream",
    () =>
      Effect.gen(function* testAbandon() {
        const result = yield* db(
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
      })
  );

  liveTest(
    "fails fast with connection.busy when a transaction statement runs while its stream is open",
    () =>
      Effect.gen(function* testBusy() {
        const error = yield* db(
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
      })
  );
});

describe("live: cancellation and shutdown", { concurrency: false }, () => {
  liveTest(
    "interrupting SYSTEM$WAIT cancels it server-side, returns within cancelTimeout, and reuses the connection",
    (context) =>
      Effect.gen(function* testCancelWait() {
        const marker = yield* uniqueName("CANCEL");

        const result = yield* db(
          withSql((sql) =>
            Effect.gen(function* cancelWait() {
              const before = yield* currentSession;

              const elapsed = yield* interruptAfterStart(
                sql.unsafe(`select system$wait(60) as ${marker}`),
                before,
                marker
              );

              return {
                after: yield* currentSession,
                before,
                elapsed,
              };
            })
          )
        );

        context.diagnostic(`interrupt returned after ${result.elapsed} ms`);
        assert.ok(result.elapsed < cancelBoundMs, "interrupt was bounded");
        // Settled in time → quarantined, revalidated and reused (not retired).
        assert.equal(result.after, result.before);
        yield* assertCancelled(context, result.before, marker);
      })
  );

  liveTest(
    "interrupting a warehouse generator query cancels it and reuses the connection",
    (context) =>
      Effect.gen(function* testCancelGenerator() {
        const marker = yield* uniqueName("GENERATOR");

        const result = yield* db(
          withSql((sql) =>
            Effect.gen(function* cancelGenerator() {
              const before = yield* currentSession;

              const elapsed = yield* interruptAfterStart(
                sql`select count(*) as ${sql(marker)} from table(generator(timelimit => 60))`,
                before,
                marker
              );

              return { after: yield* currentSession, before, elapsed };
            })
          )
        );

        context.diagnostic(`interrupt returned after ${result.elapsed} ms`);
        assert.ok(result.elapsed < cancelBoundMs, "interrupt was bounded");
        assert.equal(result.after, result.before);
        yield* assertCancelled(context, result.before, marker);
      })
  );

  liveTest(
    "a statement cancelled by SYSTEM$CANCEL_ALL_QUERIES fails with StatementTimeoutError, 57014 / 604",
    (context) =>
      Effect.gen(function* testCancelledByHand() {
        const marker = yield* uniqueName("CANCEL_BY_HAND");

        const { error, targetSession } = yield* db(
          withSql((sql) =>
            Effect.gen(function* cancelledByHand() {
              const session = String(yield* currentSession);
              assert.match(session, /^[0-9]+$/u);

              const fiber = yield* Effect.forkChild(
                Effect.flip(sql`select system$wait(60) as ${sql(marker)}`)
              );

              yield* running(session, marker);
              // Not an interruption: someone else's cancel, seen by the caller.
              yield* other(
                withSql(
                  (control) =>
                    control`select system$cancel_all_queries(${control.literal(session)}) as "R"`
                )
              );

              return {
                error: yield* Fiber.join(fiber),
                targetSession: session,
              };
            })
          )
        );

        assert.ok(error.reason instanceof StatementTimeoutError);
        assert.equal(error.isRetryable, true);
        assert.equal(causeOf(error).sqlState, "57014");
        assert.equal(causeOf(error).vendorCode, 604);
        yield* assertCancelled(context, targetSession, marker);
      })
  );

  liveTest(
    "interrupting withTransaction during a statement rolls back and reuses the connection",
    (context) =>
      Effect.gen(function* testCancelTransaction() {
        const marker = yield* uniqueName("TRANSACTION");

        const result = yield* db(
          withTable("ID number(38, 0)", (table) =>
            withSql((sql) =>
              Effect.gen(function* cancelTransaction() {
                const before = yield* currentSession;

                const elapsed = yield* interruptAfterStart(
                  sql`insert into ${sql(table)} ${sql.insert({ ID: 1 })}`.pipe(
                    Effect.andThen(
                      sql`select system$wait(60) as ${sql(marker)}`
                    ),
                    sql.withTransaction
                  ),
                  before,
                  marker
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
        yield* assertCancelled(context, result.before, marker);
      })
  );

  liveTest(
    "closing the client with a statement in flight is bounded and cancels it",
    (context) =>
      Effect.gen(function* shutdown() {
        const marker = yield* uniqueName("SHUTDOWN");
        // The test scope also closes the client if interrupted before shutdown.
        const scope = yield* Scope.fork(yield* Scope.Scope);

        const services = yield* Layer.buildWithScope(
          liveLayer({ cancelTimeout: "5 seconds", maxConnections: 1 }),
          scope
        );

        const sql = yield* Effect.provide(SqlClient.SqlClient, services);
        const session = yield* Effect.provide(currentSession, services);

        const fiber = yield* Effect.forkChild(
          Effect.flip(sql.unsafe(`select system$wait(60) as ${marker}`))
        );

        yield* running(session, marker);
        const [elapsed] = yield* Effect.timed(Scope.close(scope, Exit.void));
        const error = yield* Fiber.join(fiber);

        context.diagnostic(`client scope closed after ${millis(elapsed)} ms`);
        // About 2 × cancelTimeout plus native closes.
        assert.ok(millis(elapsed) < 30_000, "shutdown was bounded");
        assert.equal(error.reason.operation, "closed");

        yield* assertCancelled(context, session, marker);
      })
  );
});
