import { it } from "@effect/vitest";
import {
  Cause,
  Data,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Schema,
  Scope,
  Stream,
} from "effect";
import { constVoid } from "effect/Function";
import * as Reactivity from "effect/reactivity/Reactivity";
import { MixedScheduler, Scheduler } from "effect/Scheduler";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError, UnknownError } from "effect/sql/SqlError";
import { assert, describe, expect } from "vitest";

import { internalsOf } from "../src/internal/pooled-connection.ts";
import type { PooledConnection } from "../src/internal/pooled-connection.ts";
import { SnowflakeOperation } from "../src/operations.ts";
import * as SnowflakeClient from "../src/snowflake-client.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  batches,
  expectSanitized,
  fakeDriver,
  noTransform,
  options,
  until,
} from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

const withClient = <A, E>(
  fake: Fake,
  use: (sql: SnowflakeClient.SnowflakeClient) => Effect.Effect<A, E>,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.scoped(
    SnowflakeClient.make({ ...options, ...config }).pipe(Effect.flatMap(use))
  ).pipe(Effect.provide(Layer.merge(fake.layer, Reactivity.layer)));

class BodyFailure extends Data.TaggedError("BodyFailure") {}

// The transaction-relevant native events of connection 1, in order.
const transactionEvents = (fake: Fake) =>
  fake.events.filter((event) =>
    /^1:(?:autocommit:|commit$|rollback$)/u.test(event)
  );

describe("SnowflakeClient.withTransaction", () => {
  it.effect("commits through ADBC and restores autocommit before reuse", () =>
    Effect.gen(function* commits() {
      const fake = fakeDriver();

      const result = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* commitThenReuse() {
            const rows = yield* sql.withTransaction(
              sql`INSERT INTO t VALUES (1)`
            );

            expect(fake.connections[0]?.autoCommit).toBe(true);
            yield* sql`SELECT 1`;

            return rows;
          }),
        { maxConnections: 1 }
      );

      expect(result).toEqual([{ n: 1 }]);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:commit",
        "1:autocommit:true",
      ]);
      expect(fake.connections[0]?.sql).not.toContain("BEGIN");
      expect(fake.connections[0]?.sql).not.toContain("COMMIT");
    })
  );

  it.effect("rolls back a failed body and keeps the connection", () =>
    Effect.gen(function* rollsBack() {
      const fake = fakeDriver();

      const error = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* failThenReuse() {
            const failure = yield* sql`INSERT INTO t VALUES (1)`.pipe(
              Effect.andThen(Effect.fail(new BodyFailure())),
              sql.withTransaction,
              Effect.flip
            );

            yield* sql`SELECT 1`;

            return failure;
          }),
        { maxConnections: 1 }
      );

      expect(error).toBeInstanceOf(BodyFailure);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:rollback",
        "1:autocommit:true",
      ]);
      expect(fake.connections).toHaveLength(1);
    })
  );

  it.effect("ignores a provided BeginTransaction statement", () =>
    Effect.gen(function* ignoresBegin() {
      const fake = fakeDriver();

      yield* withClient(fake, (sql) =>
        sql
          .withTransaction(sql`SELECT 1`)
          .pipe(
            Effect.provideService(SqlClient.BeginTransaction, "BEGIN ISOLATION")
          )
      );

      expect(fake.connections[0]?.sql).toEqual([
        "SELECT CURRENT_SESSION()",
        "SELECT 1",
      ]);
    })
  );

  it.effect("fails a nested transaction without running it", () =>
    Effect.gen(function* nested() {
      const fake = fakeDriver();
      let ran = false;

      const error = yield* withClient(fake, (sql) =>
        Effect.sync(() => {
          ran = true;
        }).pipe(sql.withTransaction, sql.withTransaction, Effect.flip)
      );

      expect(ran).toBe(false);
      expect(error.reason).toBeInstanceOf(UnknownError);
      expect(error.reason.operation).toBe(SnowflakeOperation.TransactionNested);
      expect(error.reason.isRetryable).toBe(false);
      expectSanitized(error);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:rollback",
        "1:autocommit:true",
      ]);
    })
  );

  it.effect(
    "lets the outer transaction commit when the nested error is caught",
    () =>
      Effect.gen(function* nestedCaught() {
        const fake = fakeDriver();

        yield* withClient(fake, (sql) =>
          Effect.gen(function* outer() {
            yield* sql`INSERT INTO t VALUES (1)`;
            yield* sql`INSERT INTO t VALUES (2)`.pipe(
              sql.withTransaction,
              Effect.catch(() => Effect.void)
            );
            yield* sql`INSERT INTO t VALUES (3)`;
          }).pipe(sql.withTransaction)
        );

        expect(transactionEvents(fake)).toEqual([
          "1:autocommit:false",
          "1:commit",
          "1:autocommit:true",
        ]);
        expect(fake.connections[0]?.sql).toEqual([
          "SELECT CURRENT_SESSION()",
          "INSERT INTO t VALUES (1)",
          "INSERT INTO t VALUES (3)",
        ]);
      })
  );

  it.effect("refuses work from a fiber that outlives its transaction", () =>
    Effect.gen(function* escaped() {
      const fake = fakeDriver();
      const go = yield* Deferred.make<boolean>();

      const error = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* escapeThenRun() {
            const fiber = yield* sql.withTransaction(
              Effect.forkDetach(
                Effect.andThen(Deferred.await(go), sql`SELECT escaped`)
              )
            );

            yield* Deferred.succeed(go, true);

            return yield* Effect.flip(Fiber.join(fiber));
          }),
        { maxConnections: 1 }
      );

      // Newer Effect versions can reject before the statement reaches the lease.
      expect([
        SnowflakeOperation.Closed,
        "SqlClient: the transaction has already ended",
      ]).toContain(error.reason.operation ?? error.message);
      expect(fake.connections[0]?.sql).not.toContain("SELECT escaped");
    })
  );

  it.effect.each(["executeUpdate", "executeQuery"])(
    "refuses a prepared write when its transaction ends before %s",
    (method) =>
      Effect.gen(function* endedBeforeDispatch() {
        const fake = fakeDriver();
        const owner = yield* Effect.scope;
        const paused = yield* Deferred.make<true>();
        const holding = yield* Deferred.make<PooledConnection>();
        let held = false;
        const automatic = new MixedScheduler();

        const scheduler = new MixedScheduler("async", (task) =>
          held ? constVoid : automatic.setImmediate(task)
        );

        let writer: Fiber.Fiber<unknown, unknown> | undefined;
        let step = 0;
        let pauseAt = 0;
        scheduler.shouldYield = (fiber) => {
          if (fiber !== writer || fake.events.at(-1) !== "1:sql") {
            return false;
          }

          step += 1;
          held =
            step === pauseAt &&
            Deferred.doneUnsafe(paused, Effect.succeed(true));

          return held;
        };

        yield* withClient(fake, (sql) =>
          Effect.gen(function* checkDispatch() {
            const write = (text: string) =>
              (method === "executeUpdate"
                ? Effect.asVoid(sql.arrow.execute(text))
                : Effect.asVoid(sql.unsafe(text))
              ).pipe(
                Effect.provideService(Scheduler, scheduler),
                Effect.forkIn(owner)
              );

            const transaction = yield* Effect.forkChild(
              sql.withTransaction(
                Effect.gen(function* launchWriter() {
                  const current = yield* Effect.serviceOption(
                    sql.transactionService
                  );

                  assert(Option.isSome(current));
                  const pooled = yield* internalsOf(current.value[0]);
                  const control = yield* write("INSERT control");
                  writer = control;
                  yield* Fiber.join(control);
                  expect(fake.connections[0]?.sql).toContain("INSERT control");
                  expect(step).toBeGreaterThan(0);
                  // Hold the last schedulable step between setSqlQuery and native execution.
                  pauseAt = step;
                  step = 0;
                  const pending = yield* write("INSERT escaped");
                  writer = pending;
                  yield* Deferred.await(paused);
                  yield* Deferred.succeed(holding, pooled);

                  return pending;
                })
              )
            );

            const pooled = yield* Deferred.await(holding);
            const atPause = fake.events.at(-1);
            const beforeResume = fake.events.length;
            // Only this prepared statement and COMMIT use the permit.
            yield* until(() => pooled.permitUsers === 2).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  held = false;
                  writer?.currentDispatcher.flush();
                })
              )
            );

            const escaped = yield* Fiber.join(transaction);
            expect(atPause).toBe("1:sql");
            expect(fake.events.slice(beforeResume)).toEqual([
              "1:statement.close",
              "1:commit",
              "1:autocommit:true",
            ]);
            expect(fake.connections[0]?.sql).not.toContain("INSERT escaped");
            const failure = yield* Effect.flip(Fiber.join(escaped));
            expect(failure.message).toBe(
              "SqlClient: the transaction has already ended"
            );
          })
        );
      })
  );

  it.effect("rejects escaped Arrow and untransformed work during COMMIT", () =>
    Effect.gen(function* escapedDuringCommit() {
      const fake = fakeDriver();
      const commit = fake.hold("commit");

      yield* withClient(fake, (sql) =>
        Effect.gen(function* checkEscapedWork() {
          const escaped =
            yield* Deferred.make<Fiber.Fiber<readonly SqlError[], void>>();

          const transaction = yield* Effect.forkChild(
            sql.withTransaction(
              Effect.gen(function* detachOperations() {
                const plain = sql.withoutTransforms();

                const operations = [
                  Effect.flip(sql.arrow.execute("INSERT arrow_escaped")),
                  Effect.flip(plain`INSERT plain_escaped`),
                  Effect.flip(
                    Stream.runDrain(sql.arrow.stream("SELECT arrow_escaped"))
                  ),
                ];

                const fiber = yield* Effect.forkDetach(
                  Effect.andThen(commit.entered, Effect.all(operations))
                );

                yield* Deferred.succeed(escaped, fiber);
              })
            )
          );

          const fiber = yield* Deferred.await(escaped);
          yield* until(() => fiber.pollUnsafe() !== undefined).pipe(
            Effect.ensuring(commit.release)
          );
          const errors = yield* Fiber.join(fiber);
          yield* Fiber.join(transaction);

          expect(errors.map((error) => error.message)).toEqual(
            Array.from(
              { length: 3 },
              () => "SqlClient: the transaction has already ended"
            )
          );
          expect(fake.connections[0]?.sql).toEqual([
            "SELECT CURRENT_SESSION()",
          ]);
        })
      );
    })
  );

  it.effect(
    "rechecks an Arrow write and stream queued before the transaction ended",
    () =>
      Effect.gen(function* queuedInsideTransaction() {
        const fake = fakeDriver();
        const firstQuery = fake.hold("query:SELECT first");
        const connection = yield* Deferred.make<PooledConnection>();

        yield* withClient(fake, (sql) =>
          Effect.gen(function* checkQueuedWork() {
            const transaction = yield* Effect.forkChild(
              sql
                .withTransaction(
                  Effect.gen(function* queueOperations() {
                    const current = yield* Effect.serviceOption(
                      sql.transactionService
                    );

                    assert(Option.isSome(current));
                    const [face] = current.value;
                    const pooled = yield* internalsOf(face);

                    const first = yield* Effect.forkDetach(
                      Effect.exit(sql`SELECT first`)
                    );

                    yield* firstQuery.entered;

                    const write = yield* Effect.forkDetach(
                      Effect.flip(sql.arrow.execute("INSERT queued"))
                    );

                    const stream = yield* Effect.forkDetach(
                      Effect.flip(
                        Stream.runDrain(sql.arrow.stream("SELECT queued"))
                      )
                    );

                    // The first query, Arrow write, and Arrow stream are all waiting.
                    yield* until(() => pooled.permitUsers === 3).pipe(
                      Effect.onError(() => firstQuery.release)
                    );
                    yield* Deferred.succeed(connection, pooled);

                    return { first, stream, write };
                  })
                )
                .pipe(Effect.ensuring(firstQuery.release))
            );

            // COMMIT joins the permit queue only after Effect closes the body.
            // The blocked native query is released separately so both Arrow calls
            // must reach a permit while their transaction is already ended.
            const pooled = yield* Effect.raceFirst(
              Deferred.await(connection),
              Fiber.join(transaction).pipe(
                Effect.andThen(
                  Effect.die("Transaction finished without queueing work")
                )
              )
            );

            yield* until(() => pooled.permitUsers === 4).pipe(
              Effect.ensuring(firstQuery.release)
            );
            const { first, stream, write } = yield* Fiber.join(transaction);
            yield* Fiber.join(first);

            for (const error of [
              yield* Fiber.join(write),
              yield* Fiber.join(stream),
            ]) {
              expect(error.message).toBe(
                "SqlClient: the transaction has already ended"
              );
            }

            expect(fake.connections[0]?.sql).toEqual([
              "SELECT CURRENT_SESSION()",
              "SELECT first",
            ]);
          })
        );
      })
  );
});

const dies = (cause: Cause.Cause<unknown>) =>
  cause.reasons.filter(Cause.isDieReason).map((reason) => reason.defect);

const fails = (cause: Cause.Cause<unknown>) =>
  cause.reasons.filter(Cause.isFailReason).map((reason) => reason.error);

const isSqlError = Schema.is(SqlError);

// Run `body` in a transaction on a one-connection pool, then one more
// statement: it shows whether the connection was reused or replaced.
const transactThenReuse = <A, E>(
  fake: Fake,
  body: (sql: SnowflakeClient.SnowflakeClient) => Effect.Effect<A, E>
) =>
  withClient(
    fake,
    (sql) =>
      Effect.gen(function* transactThenNext() {
        const exit = yield* Effect.exit(sql.withTransaction(body(sql)));

        yield* sql`SELECT after`;

        return exit;
      }),
    { maxConnections: 1 }
  );

const connectionRanAfter = (fake: Fake) =>
  fake.connections.find((connection) => connection.sql.includes("SELECT after"))
    ?.id;

describe("SnowflakeClient.withTransaction failure handling", () => {
  it.effect(
    "retires the connection after a failed COMMIT even when rollback succeeds",
    () =>
      Effect.gen(function* commitFails() {
        const fake = fakeDriver();
        fake.fail("commit", adbcError({ code: "IO" }));

        const exit = yield* transactThenReuse(fake, (sql) => sql`INSERT 1`);

        assert(Exit.isFailure(exit));
        const [error] = fails(exit.cause);
        assert(isSqlError(error));
        // An IO failure is a ConnectionError elsewhere; a COMMIT's outcome is
        // unknown, so it must not invite a retry.
        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.isRetryable).toBe(false);
        expect(error.reason.operation).toBe(
          SnowflakeOperation.TransactionCommit
        );
        expect(error.reason.cause).toMatchObject({ code: "IO" });
        expect(dies(exit.cause)).toEqual([]);
        expectSanitized(error);

        // Rolled back on the same connection, never restored or reused.
        expect(transactionEvents(fake)).toEqual([
          "1:autocommit:false",
          "1:commit",
          "1:rollback",
        ]);
        expect(connectionRanAfter(fake)).toBe(2);
        expect(fake.connections[0]?.closes).toBe(1);
        expect(fake.maxOpen).toBe(1);
      })
  );

  it.effect(
    "reports a COMMIT cancelled server-side as UnknownError, not a retryable timeout",
    () =>
      Effect.gen(function* commitCancelled() {
        const fake = fakeDriver();
        fake.fail("commit", adbcError({ sqlState: "57014", vendorCode: 604 }));

        const exit = yield* transactThenReuse(fake, (sql) => sql`INSERT 1`);

        assert(Exit.isFailure(exit));
        const [error] = fails(exit.cause);
        assert(isSqlError(error));
        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.isRetryable).toBe(false);
        expect(error.reason.cause).toMatchObject({
          operation: SnowflakeOperation.TransactionCommit,
          sqlState: "57014",
          vendorCode: 604,
        });
        expectSanitized(error);
      })
  );

  it.effect(
    "reports a COMMIT ended by client shutdown as UnknownError for transaction.commit",
    () =>
      Effect.gen(function* commitShutdown() {
        const fake = fakeDriver();
        const gate = fake.hold("commit");
        const scope = yield* Scope.make();

        const sql = yield* SnowflakeClient.make(options).pipe(
          Scope.provide(scope),
          Effect.provide(Layer.merge(fake.layer, Reactivity.layer))
        );

        const fiber = yield* Effect.forkChild(
          Effect.exit(sql.withTransaction(sql`INSERT 1`))
        );

        yield* gate.entered;
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        const exit = yield* Fiber.join(fiber);
        yield* gate.release;
        yield* Fiber.join(closing);

        assert(Exit.isFailure(exit));
        const [error] = fails(exit.cause);
        assert(isSqlError(error));
        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.isRetryable).toBe(false);
        expect(error.reason.operation).toBe(
          SnowflakeOperation.TransactionCommit
        );
        // The cause says why: the connection closed under the COMMIT.
        expect(error.reason.cause).toMatchObject({
          operation: SnowflakeOperation.Closed,
        });
        expectSanitized(error);
      })
  );

  it.effect(
    "closes a connection retired by a failed COMMIT and rollback when its lease ends, without another lease",
    () =>
      Effect.gen(function* closedOnRelease() {
        const fake = fakeDriver();
        fake.fail("commit", adbcError({ code: "IO" }));
        fake.fail("rollback", adbcError({ code: "IO" }));

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* transactOnly() {
              yield* Effect.exit(sql.withTransaction(sql`INSERT 1`));

              // The session may still hold the transaction and its locks:
              // closed (logged out) now, not when a later lease draws it.
              expect(fake.connections[0]?.closes).toBe(1);
              expect(fake.open).toBe(0);
            }),
          { maxConnections: 1 }
        );
      })
  );

  it.effect(
    "closes a connection whose autocommit could not be restored when its lease ends",
    () =>
      Effect.gen(function* autocommitStuck() {
        const fake = fakeDriver();
        // The first autocommit call (begin) passes; the restore fails.
        fake.fail("autocommit", adbcError({ code: "IO" }), 1);

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* transactOnly() {
              yield* sql.withTransaction(sql`INSERT 1`);

              expect(fake.connections[0]?.closes).toBe(1);
            }),
          { maxConnections: 1 }
        );
      })
  );

  it.effect(
    "turns a failed COMMIT and a failed rollback into defects and retires",
    () =>
      Effect.gen(function* commitAndRollbackFail() {
        const fake = fakeDriver();
        fake.fail("commit", adbcError({ sqlState: "08006" }));
        fake.fail("rollback", adbcError({ code: "IO" }));

        const exit = yield* transactThenReuse(fake, (sql) => sql`INSERT 1`);

        assert(Exit.isFailure(exit));
        expect(fails(exit.cause)).toEqual([]);
        const defects = dies(exit.cause).filter(isSqlError);
        expect(defects.map((defect) => defect.reason.operation)).toEqual([
          SnowflakeOperation.TransactionCommit,
          SnowflakeOperation.TransactionRollback,
        ]);

        for (const defect of defects) {
          expectSanitized(defect);
        }

        expect(connectionRanAfter(fake)).toBe(2);
        expect(fake.connections[0]?.closes).toBe(1);
      })
  );

  it.effect("retires the connection when rollback fails, as a defect", () =>
    Effect.gen(function* rollbackFails() {
      const fake = fakeDriver();
      fake.fail("rollback", adbcError({ code: "IO" }));

      const exit = yield* transactThenReuse(fake, (sql) =>
        sql`INSERT 1`.pipe(Effect.andThen(Effect.fail(new BodyFailure())))
      );

      assert(Exit.isFailure(exit));
      // makeWithTransaction demotes the body's typed failure to a defect too,
      // next to the rollback failure: nothing can recover it as a typed error.
      expect(fails(exit.cause)).toEqual([]);
      const [original, defect] = dies(exit.cause);
      expect(original).toBeInstanceOf(BodyFailure);
      assert(isSqlError(defect));
      expect(defect.reason.operation).toBe(
        SnowflakeOperation.TransactionRollback
      );
      expectSanitized(defect);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:rollback",
      ]);
      expect(connectionRanAfter(fake)).toBe(2);
    })
  );

  it.effect(
    "revalidates and reuses the connection after a failed statement is rolled back",
    () =>
      Effect.gen(function* statementFails() {
        const fake = fakeDriver();
        // Skip the handshake's session query; fail the statement in the body.
        fake.fail(
          "query",
          adbcError({ sqlState: "42000", vendorCode: 1003 }),
          1
        );

        const exit = yield* transactThenReuse(fake, (sql) => sql`INSERT bad`);

        assert(Exit.isFailure(exit));
        const [error] = fails(exit.cause);
        assert(isSqlError(error));
        expect(error.reason.operation).toBe(SnowflakeOperation.Query);
        expectSanitized(error);
        expect(transactionEvents(fake)).toEqual([
          "1:autocommit:false",
          "1:rollback",
          "1:autocommit:true",
        ]);
        // Quarantined by the failed call, validated, then lent again.
        expect(fake.connections[0]?.sql.slice(-2)).toEqual([
          "SELECT CURRENT_TRANSACTION()",
          "SELECT after",
        ]);
        expect(fake.connections).toHaveLength(1);
      })
  );

  it.effect(
    "retires the connection when begin fails, without running the body",
    () =>
      Effect.gen(function* beginFails() {
        const fake = fakeDriver();
        fake.fail("autocommit", adbcError({ code: "InvalidState" }));
        let ran = false;

        const exit = yield* transactThenReuse(fake, () =>
          Effect.sync(() => {
            ran = true;
          })
        );

        assert(Exit.isFailure(exit));
        const [error] = fails(exit.cause);
        assert(isSqlError(error));
        expect(error.reason.operation).toBe(
          SnowflakeOperation.TransactionAutoCommit
        );
        expectSanitized(error);
        expect(ran).toBe(false);
        expect(connectionRanAfter(fake)).toBe(2);
      })
  );

  it.effect(
    "keeps a committed result but retires when autocommit cannot be restored",
    () =>
      Effect.gen(function* restoreFails() {
        const fake = fakeDriver();
        // The first setAutoCommit (begin) passes, the restore fails.
        fake.fail("autocommit", adbcError({ code: "IO" }), 1);

        const exit = yield* transactThenReuse(fake, (sql) => sql`INSERT 1`);

        expect(exit).toEqual(Exit.succeed([{ n: 1 }]));
        expect(fake.events).toContain("1:commit");
        expect(connectionRanAfter(fake)).toBe(2);
      })
  );

  it.effect("reuses the connection after an interrupted transaction", () =>
    Effect.gen(function* interruptedThenReuse() {
      const fake = fakeDriver();

      yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* interruptThenNext() {
            const started = yield* Deferred.make<boolean>();

            const fiber = yield* sql`INSERT 1`.pipe(
              Effect.andThen(Deferred.succeed(started, true)),
              Effect.andThen(Effect.never),
              sql.withTransaction,
              Effect.forkChild
            );

            yield* Deferred.await(started);
            yield* Fiber.interrupt(fiber);
            yield* sql`SELECT after`;
          }),
        { maxConnections: 1 }
      );

      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:rollback",
        "1:autocommit:true",
      ]);
      expect(connectionRanAfter(fake)).toBe(1);
      expect(fake.connections).toHaveLength(1);
    })
  );

  it.effect(
    "finishes COMMIT and restores autocommit before reporting a mid-commit interruption",
    () =>
      Effect.gen(function* interruptedCommit() {
        const fake = fakeDriver();
        const gate = fake.hold("commit");

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* interruptDuringCommit() {
              const fiber = yield* sql`INSERT 1`.pipe(
                sql.withTransaction,
                Effect.forkChild
              );

              yield* gate.entered;

              const interruption = yield* Effect.forkChild(
                Fiber.interrupt(fiber),
                { startImmediately: true }
              );

              const whileHeld = interruption.pollUnsafe();
              yield* gate.release;

              const exit = yield* Fiber.await(fiber);
              yield* Fiber.join(interruption);

              expect(whileHeld).toBeUndefined();
              assert(Exit.isFailure(exit));
              expect(Cause.hasInterruptsOnly(exit.cause)).toBe(true);
              expect(fake.connections[0]?.autoCommit).toBe(true);
              yield* sql`SELECT after`;
            }),
          { maxConnections: 1 }
        );

        expect(transactionEvents(fake)).toEqual([
          "1:autocommit:false",
          "1:commit",
          "1:autocommit:true",
        ]);
        expect(connectionRanAfter(fake)).toBe(1);
      })
  );
});

describe("SnowflakeClient.withTransaction connection use", () => {
  it.effect(
    "runs concurrent statements on the transaction connection, one at a time",
    () =>
      Effect.gen(function* concurrentInside() {
        const fake = fakeDriver();

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* insideAndOutside() {
              const outside = yield* Effect.forkChild(
                Effect.all([sql`SELECT outside_1`, sql`SELECT outside_2`])
              );

              yield* Effect.all(
                Array.from(
                  { length: 6 },
                  (_, index) => sql`SELECT inside_${sql.literal(String(index))}`
                ),
                { concurrency: "unbounded" }
              ).pipe(sql.withTransaction);

              yield* Fiber.join(outside);
            }),
          { maxConnections: 2 }
        );

        const owner = fake.connections.find((connection) =>
          connection.sql.includes("SELECT inside_0")
        );

        expect(
          owner?.sql.filter((text) => text.startsWith("SELECT inside_"))
        ).toHaveLength(6);
        expect(owner?.maxActive).toBe(1);
        // Work outside the transaction fiber never joins it.
        expect(owner?.sql).not.toContain("SELECT outside_1");
        expect(owner?.sql).not.toContain("SELECT outside_2");
      })
  );

  it.effect(
    "never lends a connection with an open transaction to another lease",
    () =>
      Effect.gen(function* exclusiveLease() {
        const fake = fakeDriver();
        const gate = fake.hold("query:SELECT inside");

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* contend() {
              const transaction = yield* Effect.forkChild(
                sql.withTransaction(sql`SELECT inside`)
              );

              yield* gate.entered;

              const outside = yield* Effect.forkChild(sql`SELECT outside`);

              yield* Effect.yieldNow;
              yield* gate.release;
              yield* Fiber.join(transaction);
              yield* Fiber.join(outside);
            }),
          { maxConnections: 1 }
        );

        // The outside statement waited for the lease: it ran after COMMIT and
        // the autocommit restore, on the same (only) connection.
        expect(fake.connections[0]?.sql).toEqual([
          "SELECT CURRENT_SESSION()",
          "SELECT inside",
          "SELECT outside",
        ]);
        expect(fake.events.indexOf("1:autocommit:true")).toBeLessThan(
          fake.events.lastIndexOf("1:query")
        );
      })
  );

  it.effect("lets a forked statement in flight finish before COMMIT", () =>
    Effect.gen(function* forkedWork() {
      const fake = fakeDriver();
      const gate = fake.hold("query:SELECT forked");

      yield* withClient(fake, (sql) =>
        Effect.gen(function* forkThenCommit() {
          yield* Effect.forkChild(sql`SELECT forked`);
          yield* gate.entered;
          yield* gate.release;
        }).pipe(sql.withTransaction)
      );

      const events = fake.events.filter((event) => event.startsWith("1:"));
      expect(events.indexOf("1:commit")).toBeGreaterThan(
        events.lastIndexOf("1:next")
      );
    })
  );

  it.effect("runs afterCommit callbacks only after a successful COMMIT", () =>
    Effect.gen(function* afterCommit() {
      const fake = fakeDriver();
      const ran: string[] = [];

      yield* withClient(fake, (sql) =>
        Effect.gen(function* callbacks() {
          const record = (label: string) =>
            sql.afterCommit(
              Effect.sync(() => {
                ran.push(label);
                fake.events.push(`afterCommit:${label}`);
              })
            );

          yield* Effect.andThen(record("committed"), sql`INSERT 1`).pipe(
            sql.withTransaction
          );
          yield* Effect.andThen(
            record("rolled back"),
            Effect.fail(new BodyFailure())
          ).pipe(sql.withTransaction, Effect.ignore);

          fake.fail("commit");
          yield* Effect.andThen(record("commit failed"), sql`INSERT 2`).pipe(
            sql.withTransaction,
            Effect.ignore
          );
          // Outside a transaction it runs at once.
          yield* record("immediate");
        })
      );

      expect(ran).toEqual(["committed", "immediate"]);
      // After the connection was released (autocommit restored first).
      const callback = fake.events.indexOf("afterCommit:committed");
      expect(fake.events.indexOf("1:autocommit:true")).toBeLessThan(callback);
      expect(fake.events.indexOf("1:commit")).toBeLessThan(callback);
    })
  );
});

const scopedClient = (
  fake: Fake,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.gen(function* makeScopedClient() {
    const scope = yield* Scope.make();

    const sql = yield* SnowflakeClient.make({ ...options, ...config }).pipe(
      Scope.provide(scope),
      Effect.provide(Layer.merge(fake.layer, Reactivity.layer))
    );

    return { scope, sql };
  });

describe("waiting for a connection that is busy or closing", () => {
  it.effect(
    "never runs a statement queued on a reservation after the reservation ended",
    () =>
      Effect.gen(function* queuedPastLease() {
        const fake = fakeDriver();
        const gate = fake.hold("query:SELECT first");

        const queued = yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* reserveThenLeave() {
              const scope = yield* Scope.make();
              const face = yield* Scope.provide(sql.reserve, scope);
              const pooled = yield* internalsOf(face);

              const first = yield* Effect.forkChild(
                Effect.exit(face.execute("SELECT first", [], noTransform))
              );

              yield* gate.entered;

              const second = yield* Effect.forkChild(
                face.execute("SELECT second", [], noTransform)
              );

              const error = yield* Effect.gen(function* closeWhileWaiting() {
                yield* until(() => pooled.permitUsers === 2);

                const closing = yield* Effect.forkChild(
                  Scope.close(scope, Exit.void)
                );

                yield* until(() => second.pollUnsafe() !== undefined).pipe(
                  Effect.ensuring(gate.release)
                );
                yield* Fiber.join(closing);

                return yield* Effect.flip(Fiber.join(second));
              }).pipe(
                Effect.ensuring(gate.release),
                Effect.ensuring(Scope.close(scope, Exit.void))
              );

              yield* Fiber.join(first);

              return error;
            }),
          { maxConnections: 1 }
        );

        expect(queued.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(fake.connections[0]?.sql).not.toContain("SELECT second");
      })
  );

  it.effect(
    "releases a reservation while its stream consumer stays paused",
    () =>
      Effect.gen(function* pausedReservation() {
        const fake = fakeDriver();
        fake.results.set("SELECT reserved_stream", batches(3));
        const pulled = yield* Deferred.make<boolean>();
        const proceed = yield* Deferred.make<boolean>();

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* closeReservation() {
              const scope = yield* Scope.make("parallel");
              const face = yield* Scope.provide(sql.reserve, scope);

              const consumer = yield* face
                .executeStream("SELECT reserved_stream", [], noTransform)
                .pipe(
                  Stream.tap(() =>
                    Effect.andThen(
                      Deferred.succeed(pulled, true),
                      Deferred.await(proceed)
                    )
                  ),
                  Stream.runDrain,
                  Effect.flip,
                  Effect.forkChild
                );

              yield* Deferred.await(pulled);

              const pulls = fake.events.filter(
                (event) => event === "1:next"
              ).length;

              yield* Scope.close(scope, Exit.void);

              expect(consumer.pollUnsafe()).toBeUndefined();
              expect(fake.connections[0]?.closes).toBe(1);
              expect(yield* sql`SELECT next_borrower`).toEqual([{ n: 1 }]);
              expect(fake.connections[1]?.sql).toContain(
                "SELECT next_borrower"
              );
              expect(fake.maxOpen).toBe(1);

              yield* Deferred.succeed(proceed, true);
              expect((yield* Fiber.join(consumer)).reason.operation).toBe(
                SnowflakeOperation.Closed
              );
              expect(
                fake.events.filter((event) => event === "1:next")
              ).toHaveLength(pulls);
            }),
          { maxConnections: 1 }
        );
      })
  );

  it.effect(
    "ends a COMMIT queued behind a paused stream when the client closes",
    () =>
      Effect.gen(function* commitBehindStream() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(3));
        const { scope, sql } = yield* scopedClient(fake, { maxConnections: 1 });
        const pulled = yield* Deferred.make<boolean>();
        const proceed = yield* Deferred.make<boolean>();

        const transaction = yield* Effect.forkChild(
          Effect.exit(
            sql.withTransaction(
              Effect.gen(function* forkStream() {
                // Outlives the body: COMMIT waits for its connection.
                yield* Effect.forkDetach(
                  sql`SELECT n`.stream.pipe(
                    Stream.tap(() =>
                      Effect.andThen(
                        Deferred.succeed(pulled, true),
                        Deferred.await(proceed)
                      )
                    ),
                    Stream.runDrain,
                    Effect.ignore
                  )
                );
                yield* Deferred.await(pulled);
              })
            )
          )
        );

        yield* Deferred.await(pulled);
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        // Ends while the stream's consumer is still paused.
        yield* until(() => transaction.pollUnsafe() !== undefined).pipe(
          Effect.onError(() => Deferred.succeed(proceed, true))
        );
        const exit = yield* Fiber.join(transaction);

        assert(Exit.isFailure(exit));
        const [error] = fails(exit.cause);
        assert(isSqlError(error));
        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.reason.operation).toBe(
          SnowflakeOperation.TransactionCommit
        );
        expect(dies(exit.cause)).toEqual([]);
        expect(fake.events).not.toContain("1:commit");

        yield* Deferred.succeed(proceed, true);
        yield* Fiber.join(closing);
      })
  );

  it.effect(
    "lets a stream opener queued behind a paused stream be interrupted",
    () =>
      Effect.gen(function* queuedStreams() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(3));
        const gate = fake.hold("query:SELECT first");
        const pulled = yield* Deferred.make<boolean>();
        const proceed = yield* Deferred.make<boolean>();

        yield* withClient(
          fake,
          (sql) =>
            Effect.scoped(
              Effect.gen(function* threeFibers() {
                const connection = yield* sql.reserve;

                const statement = yield* Effect.forkChild(
                  connection.execute("SELECT first", [], noTransform)
                );

                yield* gate.entered;

                // Both pass the idle check while the statement runs.
                const consumer = yield* Effect.forkChild(
                  connection.executeStream("SELECT n", [], noTransform).pipe(
                    Stream.tap(() =>
                      Effect.andThen(
                        Deferred.succeed(pulled, true),
                        Deferred.await(proceed)
                      )
                    ),
                    Stream.runDrain
                  )
                );

                const opener = yield* Effect.forkChild(
                  Stream.runDrain(
                    connection.executeStream("SELECT n", [], noTransform)
                  )
                );

                yield* Effect.yieldNow;

                yield* gate.release;
                yield* Fiber.join(statement);
                yield* Deferred.await(pulled);

                // A third opener fails at once.
                const third = yield* Effect.flip(
                  Stream.runDrain(
                    connection.executeStream("SELECT n", [], noTransform)
                  )
                );

                expect(third.reason.operation).toBe(
                  SnowflakeOperation.ConnectionBusy
                );

                // The queued opener can be interrupted while the consumer
                // stays paused.
                const interruption = yield* Effect.forkChild(
                  Fiber.interrupt(opener)
                );

                yield* until(
                  () => interruption.pollUnsafe() !== undefined
                ).pipe(Effect.onError(() => Deferred.succeed(proceed, true)));
                expect(Exit.hasInterrupts(yield* Fiber.await(opener))).toBe(
                  true
                );
                expect(consumer.pollUnsafe()).toBeUndefined();

                yield* Deferred.succeed(proceed, true);
                yield* Fiber.join(consumer);

                // The connection is free again: nothing leaked the permit.
                expect(
                  yield* connection.execute("SELECT last", [], noTransform)
                ).toEqual([{ n: 1 }]);
              })
            ),
          { maxConnections: 1 }
        );

        // One stream ran; the interrupted opener never reached the driver.
        expect(
          fake.connections[0]?.sql.filter((text) => text === "SELECT n")
        ).toHaveLength(1);
      })
  );
});
