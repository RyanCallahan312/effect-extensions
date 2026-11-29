import { it } from "@effect/vitest";
import {
  Cause,
  ConfigProvider,
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  Latch,
  Layer,
  Scope,
  Stream,
} from "effect";
import { constVoid } from "effect/Function";
import * as Reactivity from "effect/reactivity/Reactivity";
import { MaxOpsBeforeYield, MixedScheduler, Scheduler } from "effect/Scheduler";
import { SqlError, StatementTimeoutError } from "effect/sql/SqlError";
import { TestClock } from "effect/testing";
import { assert, describe, expect } from "vitest";

import { SnowflakeClient, SnowflakeOperation } from "../src/index.ts";
import * as Canceller from "../src/internal/cancellation.ts";
import * as PooledConnection from "../src/internal/pooled-connection.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  batches,
  cancelsOf,
  captureLogs,
  eventLoopTurn,
  expectSanitized,
  fakeDriver,
  noTransform,
  options,
  secret,
  secretBind,
  secretSql,
  until,
} from "./pool-fixture.ts";
import type { CapturedLog, FakeDriverOptions } from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

const cancelOf = (sessionId: number) =>
  `SELECT SYSTEM$CANCEL_ALL_QUERIES(${sessionId})`;

/** A cancelled statement as Snowflake is expected to fail it (unverified live). */
const cancelled = () => adbcError({ sqlState: "57014", vendorCode: 604 });

// No warning from the threadpool check unless a test asks for one.
const roomyThreadpool = ConfigProvider.layer(
  ConfigProvider.fromUnknown({ UV_THREADPOOL_SIZE: "64" })
);

const run = <A, E>(
  fake: Fake,
  logs: ReturnType<typeof captureLogs>,
  effect: Effect.Effect<A, E, Scope.Scope | SnowflakeClient.SnowflakeClient>,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.scoped(
    SnowflakeClient.make({ ...options, maxConnections: 1, ...config }).pipe(
      Effect.flatMap((client) =>
        Effect.provideService(effect, SnowflakeClient.SnowflakeClient, client)
      )
    )
  ).pipe(
    Effect.provide(
      Layer.mergeAll(fake.layer, Reactivity.layer, logs.layer, roomyThreadpool)
    )
  );

const warnings = (logs: ReturnType<typeof captureLogs>) =>
  logs.lines.filter((line) => line.level === "Warn");

const expectQuiet = (lines: readonly CapturedLog[]) => {
  for (const line of lines) {
    expect(line.text).not.toContain(secret);
    expect(line.text).not.toContain(secretSql);
    expect(line.text).not.toContain(secretBind);
    expect(line.text).not.toContain("SYSTEM$CANCEL_ALL_QUERIES");
  }
};

const sqlError = (line: CapturedLog) =>
  line.message.find((part) => part instanceof SqlError);

/** Fork `SELECT slow`, wait until its held call is in flight, and fork its interruption. */
const interruptSlow = (
  sql: SnowflakeClient.SnowflakeClient,
  gate: { readonly entered: Effect.Effect<void> }
) =>
  Effect.gen(function* interruptSlowStatement() {
    const fiber = yield* Effect.forkChild(sql`SELECT slow`);
    yield* gate.entered;
    const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));

    return { fiber, interruption };
  });

const client = Effect.service(SnowflakeClient.SnowflakeClient);

// The cancel request has its own `cancelTimeout` bound, so let it finish
// (the control connection's statement is closed) before advancing the clock.
const cancelDone = (fake: Fake) =>
  until(() => (fake.connections[1]?.statementCloses ?? 0) >= 1);

describe("cancellation on interruption", () => {
  it.effect(
    "cancels on the control connection, then revalidates and reuses the connection",
    () =>
      Effect.gen(function* settles() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");
        fake.fail("query:SELECT slow", cancelled());

        const reused = yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { fiber, interruption } = yield* interruptSlow(sql, gate);

            yield* fake.reached(`query:${cancelOf(1001)}`);
            // Still waiting for the native call to settle.
            expect(interruption.pollUnsafe()).toBeUndefined();

            yield* gate.release;
            // No clock advance: the caller returns as soon as the call settles.
            yield* Fiber.join(interruption);

            const exit = yield* Fiber.await(fiber);
            expect(Exit.hasInterrupts(exit)).toBe(true);

            return yield* sql`SELECT 1`;
          })
        );

        expect(reused).toEqual([{ n: 1 }]);
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 2, sql: cancelOf(1001) },
        ]);
        // (A failed fake call records no SQL, hence no "SELECT slow".)
        expect(fake.connections[0]?.sql).toEqual([
          "SELECT CURRENT_SESSION()",
          "SELECT CURRENT_TRANSACTION()",
          "SELECT 1",
        ]);
        // The control connection is not a pooled one and closes with the client.
        expect(fake.connections[1]?.sql).toEqual([cancelOf(1001)]);
        expect(fake.connections[1]?.closes).toBe(1);
        // Our own cancel's 000604 reaches nobody and is not logged.
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect("cancels an interrupted executeUpdate the same way", () =>
    Effect.gen(function* update() {
      const fake = fakeDriver();
      const logs = captureLogs();
      const gate = fake.hold("execute:UPDATE slow");
      fake.fail("execute:UPDATE slow", cancelled());

      yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;

          const fiber = yield* Effect.forkChild(
            sql.arrow.execute("UPDATE slow")
          );

          yield* gate.entered;
          const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));
          yield* fake.reached(`query:${cancelOf(1001)}`);
          yield* gate.release;
          yield* Fiber.join(interruption);
          yield* sql`SELECT 1`;
        })
      );

      expect(cancelsOf(fake.connections)).toEqual([
        { connection: 2, sql: cancelOf(1001) },
      ]);
    })
  );

  it.effect(
    "returns after exactly cancelTimeout when the call never settles, then closes it once it does",
    () =>
      Effect.gen(function* neverSettles() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");
        const abandoned = () => fake.connections[0];

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { interruption } = yield* interruptSlow(sql, gate);
            yield* cancelDone(fake);

            yield* TestClock.adjust("4999 millis");
            expect(interruption.pollUnsafe()).toBeUndefined();
            yield* TestClock.adjust("1 millis");
            yield* Fiber.join(interruption);

            const touched = fake.events.filter((event) =>
              event.startsWith("1:")
            ).length;

            // Retired and replaced: the next statement runs on a new connection.
            expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
            expect(fake.connections[2]?.sql).toEqual([
              "SELECT CURRENT_SESSION()",
              "SELECT 1",
            ]);
            // No native call on the abandoned connection meanwhile.
            expect(
              fake.events.filter((event) => event.startsWith("1:"))
            ).toHaveLength(touched);
            expect(abandoned()?.closes).toBe(0);
          }),
          { cancelTimeout: "5 seconds" }
        );

        // Shutdown did not wait for it either.
        expect(abandoned()?.closes).toBe(0);
        expect(fake.databaseCloses).toBe(0);

        yield* gate.release;
        yield* until(() => fake.databaseCloses === 1);

        // The late reader, then its statement, then the connection; once each.
        expect(
          fake.events
            .filter(
              (event) =>
                event === "1:reader.close" ||
                event === "1:statement.close" ||
                event === "1:connection.close"
            )
            .slice(-3)
        ).toEqual([
          "1:reader.close",
          "1:statement.close",
          "1:connection.close",
        ]);
        expect(abandoned()?.closes).toBe(1);
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect("stays bounded when the control connection cannot be opened", () =>
    Effect.gen(function* controlFails() {
      const fake = fakeDriver();
      const logs = captureLogs();
      const gate = fake.hold("query:SELECT slow");
      // The first connect is the pooled connection; the second, the control.
      fake.fail("connect", adbcError({ code: "IO" }), 1);

      const result = yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;
          const { fiber, interruption } = yield* interruptSlow(sql, gate);
          yield* until(() => warnings(logs).length === 1);
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);

          expect(Exit.hasInterrupts(yield* Fiber.await(fiber))).toBe(true);
          yield* gate.release;

          return yield* sql`SELECT 1`;
        })
      );

      expect(result).toEqual([{ n: 1 }]);
      const [warning] = warnings(logs);
      const error = warning === undefined ? undefined : sqlError(warning);

      expect(error).toBeInstanceOf(SqlError);
      expect(error?.reason.operation).toBe(SnowflakeOperation.StatementCancel);
      expectQuiet(logs.lines);
    })
  );

  it.effect(
    "logs a failed cancel statement, drops the control connection, and reopens it",
    () =>
      Effect.gen(function* cancelFails() {
        const fake = fakeDriver();
        const logs = captureLogs();
        fake.fail(`query:${cancelOf(1001)}`, adbcError({ sqlState: "42501" }));

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;

            // Round 1: the cancel fails and is logged.
            const first = fake.hold("query:SELECT slow");
            const one = yield* interruptSlow(sql, first);
            yield* until(() => warnings(logs).length === 1);
            yield* first.release;
            yield* Fiber.join(one.interruption);

            // Round 2: a new control connection sends it.
            const second = fake.hold("query:SELECT slow");
            const two = yield* interruptSlow(sql, second);
            yield* until(() => cancelsOf(fake.connections).length === 1);
            yield* second.release;
            yield* Fiber.join(two.interruption);
          })
        );

        // Two control connections: the failed one was closed and replaced.
        const controls = fake.connections.filter(
          (connection) => !connection.sql.includes("SELECT CURRENT_SESSION()")
        );

        expect(controls.map((connection) => connection.closes)).toEqual([1, 1]);
        expect(warnings(logs)).toHaveLength(1);
        expect(
          sqlError(warnings(logs)[0] ?? { level: "", message: [], text: "" })
            ?.reason.operation
        ).toBe(SnowflakeOperation.StatementCancel);
        expectQuiet(logs.lines);
      })
  );

  it.effect("bounds a cancel that hangs on the control connection", () =>
    Effect.gen(function* cancelHangs() {
      const fake = fakeDriver();
      const logs = captureLogs();
      const slow = fake.hold("query:SELECT slow");
      const stuck = fake.hold(`query:${cancelOf(1001)}`);

      yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;
          const { interruption } = yield* interruptSlow(sql, slow);
          yield* stuck.entered;
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);
          yield* until(() => warnings(logs).length === 1);
        })
      );

      // The control connection's own call was abandoned, never touched again,
      // and is closed once it settles.
      expect(fake.connections[1]?.closes).toBe(0);
      yield* stuck.release;
      yield* slow.release;
      yield* until(() => fake.connections.every((each) => each.closes === 1));
      expectQuiet(logs.lines);
    })
  );

  for (const seam of ["statement", "connection"] as const) {
    it.effect(`prefers the driver seam's ${seam} cancel`, () =>
      Effect.gen(function* seamCancel() {
        const driverOptions: FakeDriverOptions = { seamCancel: seam };
        const fake = fakeDriver(driverOptions);
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { interruption } = yield* interruptSlow(sql, gate);
            yield* fake.reached("cancel");
            yield* gate.release;
            yield* Fiber.join(interruption);
            yield* sql`SELECT 1`;
          })
        );

        expect(
          fake.events.filter((event) => event.endsWith(":cancel"))
        ).toEqual(["1:cancel"]);
        // No control connection was opened.
        expect(fake.connections).toHaveLength(1);
        expect(cancelsOf(fake.connections)).toEqual([]);
      })
    );
  }

  it.effect("logs a rejected seam cancel and stays bounded", () =>
    Effect.gen(function* seamRejects() {
      const fake = fakeDriver({ seamCancel: "statement" });
      const logs = captureLogs();
      const gate = fake.hold("query:SELECT slow");
      fake.fail("cancel", adbcError({ code: "IO" }));

      yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;
          const { interruption } = yield* interruptSlow(sql, gate);

          yield* until(() => warnings(logs).length === 1);
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);
          yield* gate.release;
        })
      );

      const [warning] = warnings(logs);

      expect(
        warning === undefined ? undefined : sqlError(warning)?.reason.operation
      ).toBe(SnowflakeOperation.StatementCancel);
      expectQuiet(logs.lines);
    })
  );

  it.effect(
    "refuses further native calls on a reserved connection whose call was abandoned",
    () =>
      Effect.gen(function* reservedAbandoned() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const connection = yield* sql.reserve;

            const fiber = yield* Effect.forkChild(
              connection.execute("SELECT slow", [], noTransform)
            );

            yield* gate.entered;

            const interruption = yield* Effect.forkChild(
              Fiber.interrupt(fiber)
            );

            yield* cancelDone(fake);
            yield* TestClock.adjust("5 seconds");
            yield* Fiber.join(interruption);

            const touched = fake.events.length;

            const failed = yield* Effect.flip(
              connection.execute("SELECT 1", [], noTransform)
            );

            expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
            expect(fake.events).toHaveLength(touched);
            yield* gate.release;
          })
        );

        yield* until(() => fake.connections[0]?.closes === 1);
      })
  );

  it.effect("rolls back an interrupted transaction whose call settled", () =>
    Effect.gen(function* transactionSettles() {
      const fake = fakeDriver();
      const logs = captureLogs();
      const gate = fake.hold("query:SELECT slow");
      fake.fail("query:SELECT slow", cancelled());

      yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;

          const fiber = yield* Effect.forkChild(
            sql.withTransaction(sql`SELECT slow`)
          );

          yield* gate.entered;
          const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));
          yield* fake.reached(`query:${cancelOf(1001)}`);
          yield* gate.release;
          yield* Fiber.join(interruption);

          const exit = yield* Fiber.await(fiber);

          expect(
            Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
          ).toBe(true);
          yield* sql`SELECT 1`;
        })
      );

      const events = fake.events.filter((event) => event.startsWith("1:"));
      const rollback = events.indexOf("1:rollback");

      expect(rollback).toBeGreaterThan(-1);
      expect(events[rollback + 1]).toBe("1:autocommit:true");
      // Revalidated, then reused.
      expect(fake.connections[0]?.sql.slice(-2)).toEqual([
        "SELECT CURRENT_TRANSACTION()",
        "SELECT 1",
      ]);
    })
  );

  it.effect(
    "abandons an interrupted transaction whose call never settled, without a defect",
    () =>
      Effect.gen(function* transactionAbandoned() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;

            const fiber = yield* Effect.forkChild(
              sql.withTransaction(sql`SELECT slow`)
            );

            yield* gate.entered;

            const interruption = yield* Effect.forkChild(
              Fiber.interrupt(fiber)
            );

            yield* cancelDone(fake);
            yield* TestClock.adjust("5 seconds");
            yield* Fiber.join(interruption);

            const exit = yield* Fiber.await(fiber);

            expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(
              false
            );
            expect(Exit.hasInterrupts(exit)).toBe(true);
            // The replacement serves the next statement.
            expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
          })
        );

        expect(fake.events).not.toContain("1:rollback");
        expect(fake.events).not.toContain("1:autocommit:true");
        expect(fake.connections[2]?.sql.at(-1)).toBe("SELECT 1");

        yield* gate.release;
        yield* until(() => fake.connections[0]?.closes === 1);
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect("cancels a stream interrupted while a read is in flight", () =>
    Effect.gen(function* streamInterrupted() {
      const fake = fakeDriver();
      const logs = captureLogs();
      fake.results.set("SELECT n", batches(3));
      const gate = fake.hold("next:SELECT n");

      yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;

          const fiber = yield* Effect.forkChild(
            Stream.runDrain(sql`SELECT n`.stream)
          );

          yield* gate.entered;
          const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));
          yield* cancelDone(fake);
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);

          expect(fake.connections[0]?.closes).toBe(0);
          expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
        })
      );

      yield* gate.release;
      yield* until(() => fake.connections[0]?.closes === 1);

      // The reader and statement wait for the read, then the connection closes.
      const releases = fake.events.filter(
        (event) =>
          event === "1:reader.close" ||
          event === "1:statement.close" ||
          event === "1:connection.close"
      );

      expect(releases.slice(-3)).toEqual([
        "1:reader.close",
        "1:statement.close",
        "1:connection.close",
      ]);
    })
  );

  it.effect(
    "still classifies a server-side 000604 as StatementTimeoutError",
    () =>
      Effect.gen(function* serverTimeout() {
        const fake = fakeDriver();
        const logs = captureLogs();
        fake.fail("query:SELECT slow", cancelled());

        const failed = yield* run(
          fake,
          logs,
          client.pipe(Effect.flatMap((sql) => Effect.flip(sql`SELECT slow`)))
        );

        expect(failed.reason).toBeInstanceOf(StatementTimeoutError);
        expect(failed.isRetryable).toBe(true);
        expectSanitized(failed);
        // Not interrupted: no cancel was sent.
        expect(cancelsOf(fake.connections)).toEqual([]);
      })
  );
});

/** Lets the event loop turn a few times, so anything runnable has run. */
const settle = Effect.repeat(eventLoopTurn, { times: 49 });

const yieldWhen = (paused: Scheduler["shouldYield"]) =>
  new (class extends MixedScheduler {
    override shouldYield(fiber: Fiber.Fiber<unknown, unknown>) {
      return paused(fiber) || super.shouldYield(fiber);
    }
  })();

// Stop once at an observable checkout step, leaving other fibers free to run.
const pauseCheckout = (when: () => boolean) => {
  const paused = Latch.makeUnsafe();
  let parked: Fiber.Fiber<unknown, unknown> | undefined;
  const automatic = new MixedScheduler();

  const scheduler = new MixedScheduler("async", (task) =>
    parked === undefined ? automatic.setImmediate(task) : constVoid
  );

  scheduler.shouldYield = (fiber) => {
    if (paused.isOpen() || !when()) {
      return false;
    }

    parked = fiber;
    paused.openUnsafe();

    return true;
  };

  return {
    entered: paused.await,
    resume() {
      paused.openUnsafe();
      const suspended = parked;
      parked = undefined;
      suspended?.currentDispatcher.flush();
    },
    scheduler,
  };
};

describe("cancel requests and connection reuse", () => {
  it.effect(
    "closing a reservation before validation dispatch starts no validation query",
    () => {
      const fake = fakeDriver();

      return run(
        fake,
        captureLogs(),
        Effect.gen(function* stopBeforeValidation() {
          const sql = yield* client;

          const pooled = yield* Effect.scoped(
            sql.reserve.pipe(Effect.flatMap(PooledConnection.internalsOf))
          );

          yield* pooled.quarantine;
          const owner = yield* Scope.make();
          const validating = pauseCheckout(() => pooled.permitUsers > 0);

          const first = yield* Scope.provide(sql.reserve, owner).pipe(
            Effect.provideService(Scheduler, validating.scheduler),
            Effect.forkChild
          );

          yield* validating.entered;

          const closing = yield* Effect.forkChild(
            Scope.close(owner, Exit.void)
          );

          yield* settle;
          validating.resume();
          yield* Fiber.join(closing);
          expect((yield* Effect.flip(Fiber.join(first))).reason.operation).toBe(
            SnowflakeOperation.Closed
          );
          expect(fake.started("query:SELECT CURRENT_TRANSACTION()")).toBe(
            false
          );
          expect(fake.started("cancel")).toBe(false);
          expect(
            (yield* sql.reserve.pipe(
              Effect.flatMap(PooledConnection.internalsOf)
            )).sessionId
          ).toBe("1001");
        })
      );
    }
  );

  it.effect.each(["acknowledged", "rejected"])(
    "keeps an unfinished checkout's cancel ahead of the next reservation (%s)",
    (outcome) =>
      Effect.gen(function* checkoutHandoff() {
        const fake = fakeDriver({ seamCancel: "statement" });
        yield* run(
          fake,
          captureLogs(),
          Effect.gen(function* body() {
            const sql = yield* client;

            const pooled = yield* Effect.scoped(
              sql.reserve.pipe(Effect.flatMap(PooledConnection.internalsOf))
            );

            yield* pooled.quarantine;
            const owner = yield* Scope.make();
            const oldQuery = fake.hold("query:SELECT CURRENT_TRANSACTION()");
            const cancel = fake.hold("cancel");

            const first = yield* Effect.forkChild(
              Scope.provide(sql.reserve, owner)
            );

            yield* oldQuery.entered;

            const closing = yield* Effect.forkChild(
              Scope.close(owner, Exit.void)
            );

            yield* cancel.entered;

            const next = yield* sql.reserve.pipe(
              Effect.flatMap(PooledConnection.internalsOf),
              Effect.tap((c) =>
                Effect.sync(() => fake.events.push(`borrow:${c.sessionId}`))
              ),
              Effect.scoped,
              Effect.forkChild
            );

            yield* oldQuery.release;
            yield* Fiber.join(closing);
            const failure = yield* Effect.flip(Fiber.join(first));
            yield* settle;

            const beforeAck = fake.events.filter((event) =>
              event.startsWith("borrow:")
            );

            if (outcome === "rejected") {
              fake.fail("cancel", adbcError());
            }

            yield* cancel.release;
            yield* Fiber.join(next);
            expect(failure.reason.operation).toBe(SnowflakeOperation.Closed);
            expect(beforeAck).toEqual([]);

            const trace = fake.events.filter(
              (event) =>
                event.startsWith("borrow:") ||
                ["cancel", "1:cancel", "1:connection.close"].includes(event)
            );

            expect(trace).toEqual(
              outcome === "acknowledged"
                ? ["cancel", "1:cancel", "borrow:1001"]
                : ["cancel", "1:connection.close", "borrow:1002"]
            );
          })
        );
      })
  );

  it.effect(
    "sends no cancel once the call settled, even when the control login completes later",
    () =>
      Effect.gen(function* lateCancel() {
        const fake = fakeDriver();
        const logs = captureLogs();

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            // Pool connection 1 (session 1001) is open before the login hold.
            yield* sql`SELECT warm`;

            const login = fake.hold("connect");
            yield* Effect.addFinalizer(() => login.release);
            const slow = fake.hold("query:SELECT slow");
            const { interruption } = yield* interruptSlow(sql, slow);

            // The cancel request is logging in to the control connection.
            yield* fake.reached("connect");
            // The interrupted statement returns on its own, in time.
            yield* slow.release;
            yield* Fiber.join(interruption);

            // The request stopped waiting for the login when the call
            // settled: the next statement may run on session 1001 at once.
            const victimGate = fake.hold("query:SELECT victim");
            yield* Effect.addFinalizer(() => victimGate.release);
            const victim = yield* Effect.forkChild(sql`SELECT victim`);
            yield* victimGate.entered;

            // The login completes while that statement runs: still no cancel.
            yield* login.release;
            yield* until(() => fake.connections.length === 2);
            yield* settle;
            expect(cancelsOf(fake.connections)).toEqual([]);

            yield* victimGate.release;
            expect(yield* Fiber.join(victim)).toEqual([{ n: 1 }]);
          }).pipe(Effect.scoped)
        );

        // The call had settled, so the request sent nothing.
        expect(cancelsOf(fake.connections)).toEqual([]);
        expect(fake.connections[0]?.sql.slice(-2)).toEqual([
          "SELECT CURRENT_TRANSACTION()",
          "SELECT victim",
        ]);
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect(
    "lends the connection only after a cancel already sent has completed",
    () =>
      Effect.gen(function* cancelInFlight() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const cancelGate = fake.hold(`query:${cancelOf(1001)}`);
        const slow = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { interruption } = yield* interruptSlow(sql, slow);

            // The cancel statement is running on the server.
            yield* cancelGate.entered;
            yield* slow.release;
            yield* Fiber.join(interruption);

            const victim = yield* Effect.forkChild(sql`SELECT victim`);
            yield* settle;
            expect(fake.started("query:SELECT victim")).toBe(false);

            yield* cancelGate.release;
            expect(yield* Fiber.join(victim)).toEqual([{ n: 1 }]);
          }).pipe(Effect.ensuring(cancelGate.release))
        );

        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 2, sql: cancelOf(1001) },
        ]);
        // Same session, after the cancel completed.
        expect(fake.connections[0]?.sql.at(-1)).toBe("SELECT victim");
        expect(fake.connections).toHaveLength(2);
      })
  );

  it.effect(
    "retires the connection when a cancel already sent does not complete within cancelTimeout",
    () =>
      Effect.gen(function* cancelUncertain() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const cancelGate = fake.hold(`query:${cancelOf(1001)}`);
        const slow = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { interruption } = yield* interruptSlow(sql, slow);

            yield* cancelGate.entered;
            yield* slow.release;
            yield* Fiber.join(interruption);

            const victim = yield* Effect.forkChild(sql`SELECT victim`);
            yield* settle;
            yield* TestClock.adjust("5 seconds");

            expect(yield* Fiber.join(victim)).toEqual([{ n: 1 }]);
          })
        );

        // The cancel may still land on session 1001, so it was never reused.
        expect(fake.connections[0]?.sql).not.toContain("SELECT victim");
        expect(fake.connections[2]?.sql.at(-1)).toBe("SELECT victim");
        yield* cancelGate.release;
        yield* until(() => fake.connections.every((each) => each.closes === 1));
      })
  );

  it.effect(
    "keeps a control connection whose login outlasts cancelTimeout, and cancels with it next time",
    () =>
      Effect.gen(function* slowLogin() {
        const fake = fakeDriver();
        const logs = captureLogs();

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            yield* sql`SELECT warm`;

            // Round 1: the statement returns in time, but the control
            // connection's login outlasts cancelTimeout.
            const login = fake.hold("connect");
            const first = fake.hold("query:SELECT slow");
            const one = yield* interruptSlow(sql, first);
            yield* fake.reached("connect");
            yield* first.release;
            yield* Fiber.join(one.interruption);
            yield* settle;
            yield* TestClock.adjust("5 seconds");
            yield* settle;
            yield* login.release;
            yield* until(() => fake.connections.length === 2);
            yield* settle;

            // Round 2: the control connection from round 1 sends the cancel.
            fake.fail("query:SELECT slow", cancelled());
            const gate = fake.hold("query:SELECT slow");
            const two = yield* interruptSlow(sql, gate);
            yield* until(() => cancelsOf(fake.connections).length === 1);
            yield* gate.release;
            yield* Fiber.join(two.interruption);
          })
        );

        // One pooled connection and one control connection, never discarded.
        expect(fake.connections).toHaveLength(2);
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 2, sql: cancelOf(1001) },
        ]);
        expect(fake.connections[1]?.closes).toBe(1);
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect(
    "skips a cancel whose call settled while the cancel statement was being prepared",
    () =>
      Effect.gen(function* settledBeforeSend() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const slow = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            yield* sql`SELECT warm`;

            const fiber = yield* Effect.forkChild(sql`SELECT slow`);
            yield* slow.entered;

            // The next `setSqlQuery` is the control connection's.
            const prepare = fake.hold("sql");

            const interruption = yield* Effect.forkChild(
              Fiber.interrupt(fiber)
            );

            yield* prepare.entered;

            yield* slow.release;
            yield* Fiber.join(interruption);
            yield* prepare.release;
            yield* until(
              () => (fake.connections[1]?.statementCloses ?? 0) === 1
            );
            yield* sql`SELECT next`;
          })
        );

        // Checked when it would be sent: nothing reached the server.
        expect(cancelsOf(fake.connections)).toEqual([]);
        expect(fake.events).not.toContain("2:query");
        expect(fake.connections[0]?.sql.at(-1)).toBe("SELECT next");
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect(
    "keeps the shared control login when its first waiter is interrupted",
    () =>
      Effect.gen(function* interruptLoginWaiter() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const login = fake.hold("connect");

        yield* Effect.scoped(
          Effect.gen(function* useControl() {
            const canceller = yield* Canceller.make(
              fake.database,
              Duration.seconds(5),
              {}
            );

            const first = yield* Effect.forkChild(canceller.warmUp);
            yield* login.entered;

            const survivor = yield* Effect.forkChild(canceller.warmUp, {
              startImmediately: true,
            });

            yield* Fiber.interrupt(first);
            const interrupted = yield* Fiber.await(first);
            const whileHeld = survivor.pollUnsafe();
            yield* login.release;
            yield* Fiber.join(survivor);

            expect(
              Exit.isFailure(interrupted) &&
                Cause.hasInterruptsOnly(interrupted.cause)
            ).toBe(true);
            expect(whileHeld).toBeUndefined();

            const done = yield* canceller.request({
              cancel: undefined,
              sessionId: "1001",
              settled: yield* Deferred.make<undefined>(),
            });

            assert(done !== undefined);
            expect(yield* done).toBe(true);
            expect(cancelsOf(fake.connections)).toEqual([
              { connection: 1, sql: cancelOf(1001) },
            ]);
            expect(fake.connections[0]?.closes).toBe(0);
          })
        ).pipe(Effect.provide(logs.layer));

        expect(warnings(logs)).toEqual([]);
        expect(fake.events.filter((event) => event === "connect")).toHaveLength(
          1
        );
        expect(fake.connections.map(({ closes }) => closes)).toEqual([1]);
      })
  );

  it.effect("admits concurrent cold warm-ups to a single control login", () =>
    Effect.gen(function* concurrentWarmUps() {
      const fake = fakeDriver();
      const logs = captureLogs();

      yield* Effect.scoped(
        Effect.gen(function* warmTogether() {
          const canceller = yield* Canceller.make(
            fake.database,
            Duration.seconds(5),
            {}
          );

          yield* Effect.all([canceller.warmUp, canceller.warmUp], {
            concurrency: 2,
          });
        })
      ).pipe(
        Effect.provideService(MaxOpsBeforeYield, 3),
        Effect.provide(logs.layer)
      );

      expect(warnings(logs)).toEqual([]);
      expect(fake.events).toEqual(["connect", "1:connection.close"]);
    })
  );

  it.effect("shares one slow control login between concurrent cancels", () =>
    Effect.gen(function* sharedLogin() {
      const fake = fakeDriver();
      const logs = captureLogs();
      fake.fail("query:SELECT slow", cancelled());
      fake.fail("query:SELECT slow", cancelled());

      yield* run(
        fake,
        logs,
        Effect.gen(function* body() {
          const sql = yield* client;
          // Two pooled connections (sessions 1001 and 1002), both idle.
          yield* until(() => fake.connections.length === 2);
          yield* settle;

          const login = fake.hold("connect");
          const slow = fake.hold("query:SELECT slow");
          const first = yield* Effect.forkChild(sql`SELECT slow`);
          const second = yield* Effect.forkChild(sql`SELECT slow`);

          // Both in `executeQuery` (each connection's second query).
          const querying = (id: number) =>
            fake.events.filter((event) => event === `${id}:query`).length === 2;

          yield* until(() => querying(1) && querying(2));

          const interruptions = yield* Effect.forkChild(
            Effect.all([Fiber.interrupt(first), Fiber.interrupt(second)], {
              concurrency: "unbounded",
            })
          );

          yield* fake.reached("connect");
          yield* settle;
          yield* login.release;
          yield* until(() => cancelsOf(fake.connections).length === 2);
          yield* slow.release;
          yield* Fiber.join(interruptions);
        }),
        { maxConnections: 2, minConnections: 2 }
      );

      // One login served both requests.
      expect(fake.connections).toHaveLength(3);
      expect(
        cancelsOf(fake.connections)
          .map((each) => each.sql)
          .toSorted()
      ).toEqual([cancelOf(1001), cancelOf(1002)]);
      expect(
        new Set(cancelsOf(fake.connections).map((each) => each.connection))
      ).toEqual(new Set([3]));
    })
  );

  it.effect(
    "opens the control connection at start with warmUpControlConnection",
    () =>
      Effect.gen(function* warmControl() {
        const fake = fakeDriver();
        const logs = captureLogs();
        fake.fail("query:SELECT slow", cancelled());
        const gate = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            // Opened in the background, before any statement or cancel.
            yield* until(() => fake.connections.length === 1);
            expect(fake.connections[0]?.sql).toEqual([]);

            const { interruption } = yield* interruptSlow(sql, gate);
            yield* fake.reached(`query:${cancelOf(1002)}`);
            yield* gate.release;
            yield* Fiber.join(interruption);
          }),
          { warmUpControlConnection: true }
        );

        // Control first, then the pooled connection (session 1002).
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 1, sql: cancelOf(1002) },
        ]);
        expect(fake.connections).toHaveLength(2);
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect(
    "logs a failed control connection warm-up and opens it on the next cancel",
    () =>
      Effect.gen(function* warmControlFails() {
        const fake = fakeDriver();
        const logs = captureLogs();
        fake.fail("connect", adbcError({ code: "IO" }));
        fake.fail("query:SELECT slow", cancelled());
        const gate = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            yield* until(() => warnings(logs).length === 1);

            const { interruption } = yield* interruptSlow(sql, gate);
            yield* until(() => cancelsOf(fake.connections).length === 1);
            yield* gate.release;
            yield* Fiber.join(interruption);
          }),
          { warmUpControlConnection: true }
        );

        const [warning] = warnings(logs);

        expect(warning?.message[0]).toBe(
          "Snowflake control connection warm-up failed; opening it on the next cancel"
        );
        expect(
          warning === undefined
            ? undefined
            : sqlError(warning)?.reason.operation
        ).toBe(SnowflakeOperation.StatementCancel);
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 2, sql: cancelOf(1001) },
        ]);
        expectQuiet(logs.lines);
      })
  );

  it.effect(
    "closes a control connection still logging in when the client closes",
    () =>
      Effect.gen(function* closeWhileOpening() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const login = fake.hold("connect");

        yield* run(fake, logs, fake.reached("connect"), {
          warmUpControlConnection: true,
        });

        // Shutdown did not wait for the login; the late connection is closed.
        expect(fake.databaseCloses).toBe(0);
        yield* login.release;
        yield* until(() => fake.databaseCloses === 1);
        expect(fake.events.slice(-2)).toEqual([
          "1:connection.close",
          "database.close",
        ]);
        expect(fake.connections[0]?.closes).toBe(1);
        expect(fake.connections[0]?.sql).toEqual([]);
      })
  );

  it.effect.each(["succeeds", "rejects"])(
    "closes a control login interrupted at native delivery when database close %s",
    (outcome) =>
      Effect.gen(function* closeOnDelivery() {
        const fake = fakeDriver();
        const login = fake.hold("connect");
        const close = fake.hold("database.close");
        const rejection = new Error("database close failed");

        if (outcome === "rejects") {
          fake.fail("database.close", rejection);
        }

        const scope = yield* Scope.make();
        const delivering = yield* Deferred.make<undefined>();
        let opener: Fiber.Fiber<unknown, unknown> | undefined;

        const scheduler = yieldWhen(
          (fiber) =>
            fiber === opener &&
            fake.connections.length === 1 &&
            Deferred.doneUnsafe(delivering, Effect.undefined)
        );

        const database = {
          ...fake.database,
          connect: () => {
            opener = Fiber.getCurrent();

            return fake.database.connect();
          },
        };

        yield* Scope.addFinalizer(
          scope,
          Effect.tryPromise(() => database.close()).pipe(
            Effect.mapError((failure) => failure.cause),
            Effect.orDie
          )
        );

        const canceller = yield* Scope.provide(
          Canceller.make(database, Duration.seconds(5), {}),
          scope
        );

        const warming = yield* canceller.warmUp.pipe(
          Effect.provideService(Scheduler, scheduler),
          Effect.forkChild
        );

        yield* login.entered;

        const closing = yield* Effect.forkChild(
          Effect.andThen(
            Deferred.await(delivering),
            Effect.andThen(
              Fiber.interrupt(warming),
              Scope.close(scope, Exit.void)
            )
          ),
          { startImmediately: true }
        );

        yield* login.release;
        yield* close.entered;
        expect(closing.pollUnsafe()).toBeUndefined();
        expect(fake.events.slice(-2)).toEqual([
          "1:connection.close",
          "database.close",
        ]);
        expect(fake.connections[0]?.closes).toBe(1);

        yield* close.release;
        const exit = yield* Fiber.await(closing);

        if (outcome === "rejects") {
          assert(Exit.isFailure(exit));
          expect(exit.cause.reasons).toHaveLength(1);
          expect(exit.cause.reasons.find(Cause.isDieReason)?.defect).toBe(
            rejection
          );
        } else {
          expect(Exit.isSuccess(exit)).toBe(true);
          expect(fake.databaseCloses).toBe(1);
        }
      })
  );

  it.effect(
    "retries cancellation after interruption during login registration",
    () =>
      Effect.gen(function* interruptedRegistration() {
        const fake = fakeDriver();

        const canceller = yield* Canceller.make(
          fake.database,
          Duration.seconds(5),
          {}
        );

        const target = new Set<number>();

        const scheduler = yieldWhen((fiber) => {
          // At this operation the unmasked opener had published `opening`
          // but had not started the login.
          if (fiber.currentOpCount !== 7 || !target.delete(fiber.id)) {
            return false;
          }

          fiber.interruptUnsafe();

          return true;
        });

        const warming = yield* canceller.warmUp.pipe(
          Effect.provideService(Scheduler, scheduler),
          Effect.forkChild
        );

        target.add(warming.id);
        expect(Exit.hasInterrupts(yield* Fiber.await(warming))).toBe(true);

        // A second caller can still finish opening and issue the cancel.
        yield* Effect.forkChild(canceller.warmUp);
        yield* until(() => fake.started("connect"), 50);

        const done = yield* canceller.request({
          cancel: undefined,
          sessionId: "1001",
          settled: Deferred.makeUnsafe(),
        });

        assert(done !== undefined);
        expect(yield* done).toBe(true);
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 1, sql: cancelOf(1001) },
        ]);
      })
  );

  it.effect(
    "waits for an interrupted statement with an infinite cancelTimeout",
    () =>
      Effect.gen(function* infiniteWait() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { interruption } = yield* interruptSlow(sql, gate);
            yield* fake.reached(`query:${cancelOf(1001)}`);
            // Far past the default 5 seconds, short of connectionTTL.
            yield* TestClock.adjust("30 minutes");
            expect(interruption.pollUnsafe()).toBeUndefined();

            yield* gate.release;
            yield* Fiber.join(interruption);
            // Settled: revalidated and reused, not retired.
            expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
          }),
          { cancelTimeout: "Infinity" }
        );

        expect(fake.connections[0]?.sql.slice(-2)).toEqual([
          "SELECT CURRENT_TRANSACTION()",
          "SELECT 1",
        ]);
      })
  );
});

const openClient = (
  fake: Fake,
  logs: ReturnType<typeof captureLogs>,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.gen(function* openScopedClient() {
    const scope = yield* Scope.make();

    const sql = yield* SnowflakeClient.make({ ...options, ...config }).pipe(
      Scope.provide(scope),
      Effect.provide(
        Layer.mergeAll(
          fake.layer,
          Reactivity.layer,
          logs.layer,
          roomyThreadpool
        )
      )
    );

    return { scope, sql };
  });

describe("bounded shutdown", () => {
  it.effect(
    "drains both admitted cancels and refuses new requests during shutdown",
    () =>
      Effect.gen(function* drainRequests() {
        const fake = fakeDriver({ seamCancel: "statement" });
        const scope = yield* Scope.fork(yield* Effect.scope, "parallel");

        const canceller = yield* Scope.provide(
          Canceller.make(fake.database, Duration.seconds(5), {}),
          scope
        );

        const holdCancel = Effect.fnUntraced(function* holdCancel(sql: string) {
          const connection = yield* PooledConnection.make(
            fake.database,
            {
              exposeRawCause: false,
              statementTimeoutSeconds: undefined,
              typeMapping: undefined,
            },
            canceller
          );

          const slow = fake.hold(`query:${sql}`);
          const cancel = fake.hold("cancel");
          const running = yield* Effect.forkChild(connection.arrow.query(sql));
          yield* slow.entered;
          const interrupt = yield* Effect.forkChild(Fiber.interrupt(running));
          yield* cancel.entered;
          yield* slow.release;
          yield* Fiber.join(interrupt);
          const result = connection.state.cancelPending;
          assert(result !== undefined);

          return { release: cancel.release, result };
        });

        const first = yield* holdCancel("SELECT first");
        const second = yield* holdCancel("SELECT second");

        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void), {
          startImmediately: true,
        });

        const refused = yield* canceller.request({
          cancel: undefined,
          sessionId: "1003",
          settled: yield* Deferred.make<undefined>(),
        });

        const beforeRelease = closing.pollUnsafe();

        yield* first.release;
        const completed = yield* first.result;
        yield* eventLoopTurn;
        const afterFirst = closing.pollUnsafe();
        fake.fail("cancel", adbcError({ code: "IO" }));
        yield* second.release;
        yield* Fiber.join(closing);

        expect(refused).toBeUndefined();
        expect(beforeRelease).toBeUndefined();
        expect(afterFirst).toBeUndefined();
        expect(completed).toBe(true);
        expect(yield* second.result).toBe(false);
        expect(yield* first.result).toBe(true);
        expect(fake.events.filter((event) => event === "cancel")).toHaveLength(
          2
        );
      }).pipe(Effect.provide(captureLogs().layer))
  );

  it.effect(
    "classifies an interrupted or defective cancel by whether it was sent",
    () =>
      Effect.gen(function* abnormalCancel() {
        const canceller = yield* Canceller.make(
          undefined,
          Duration.seconds(5),
          {}
        );

        const settled = yield* Deferred.make<undefined>();

        for (const sent of [false, true]) {
          const result = yield* canceller.request({
            cancel: (onSend) =>
              sent
                ? Effect.andThen(
                    Effect.sync(onSend),
                    Effect.die("cancel defect")
                  )
                : Effect.interrupt,
            sessionId: undefined,
            settled,
          });

          assert(result !== undefined);
          expect(yield* result).toBe(!sent);
        }
      })
  );

  it.effect("a standalone connection scope owns its pending seam cancel", () =>
    Effect.gen(function* standaloneCanceller() {
      const fake = fakeDriver({ seamCancel: "statement" });
      const scope = yield* Scope.make();

      const connection = yield* PooledConnection.make(fake.database, {
        exposeRawCause: false,
        statementTimeoutSeconds: undefined,
        typeMapping: undefined,
      }).pipe(Scope.provide(scope));

      const slow = fake.hold("query:SELECT slow");
      const cancel = fake.hold("cancel");

      const running = yield* Effect.forkChild(
        connection.execute("SELECT slow", [], noTransform)
      );

      yield* slow.entered;

      const interruption = yield* Effect.forkChild(Fiber.interrupt(running));
      yield* cancel.entered;
      yield* slow.release;
      yield* Fiber.join(interruption);

      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
      yield* until(() => connection.state.closed, 50);
      yield* eventLoopTurn;
      const whileCancelling = closing.pollUnsafe();
      yield* cancel.release;
      yield* Fiber.join(closing);

      expect(whileCancelling).toBeUndefined();
      expect(fake.events).toContain("1:cancel");
    })
  );

  it.effect(
    "closes within cancelTimeout with a statement that never settles",
    () =>
      Effect.gen(function* blocked() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");
        const { scope, sql } = yield* openClient(fake, logs);

        const running = yield* Effect.forkChild(sql`SELECT slow`);
        yield* gate.entered;
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        const aborted = yield* Effect.flip(Fiber.join(running));
        expect(aborted.reason.operation).toBe(SnowflakeOperation.Closed);
        expectSanitized(aborted);

        yield* cancelDone(fake);
        yield* TestClock.adjust("4999 millis");
        expect(closing.pollUnsafe()).toBeUndefined();
        yield* TestClock.adjust("1 millis");
        yield* Fiber.join(closing);

        // The control connection closed; the database still owns the busy one.
        expect(fake.connections[1]?.closes).toBe(1);
        expect(fake.databaseCloses).toBe(0);
        expect(fake.connections[0]?.closes).toBe(0);

        const after = yield* Effect.flip(sql`SELECT 1`);
        expect(after.reason.operation).toBe(SnowflakeOperation.Closed);

        yield* gate.release;
        yield* until(() => fake.databaseCloses === 1);
        expect(fake.events.slice(-2)).toEqual([
          "1:connection.close",
          "database.close",
        ]);
        expect(warnings(logs)).toEqual([]);
      })
  );

  it.effect("releases a stream paused in its consumer", () =>
    Effect.gen(function* pausedConsumer() {
      const fake = fakeDriver();
      const logs = captureLogs();
      fake.results.set("SELECT n", batches(3));
      const { scope, sql } = yield* openClient(fake, logs);
      const consuming = yield* Deferred.make<boolean>();

      const pending = yield* sql`SELECT n`.stream.pipe(
        Stream.runForEach(() =>
          Effect.andThen(Deferred.succeed(consuming, true), Effect.never)
        ),
        Effect.forkChild
      );

      yield* Deferred.await(consuming);
      // No clock advance: nothing is in flight, so nothing waits.
      yield* Scope.close(scope, Exit.void);

      expect(fake.events.slice(-4)).toEqual([
        "1:reader.close",
        "1:statement.close",
        "1:connection.close",
        "database.close",
      ]);
      // No cancel was needed, so no control connection was opened.
      expect(fake.connections).toHaveLength(1);
      expect(pending.pollUnsafe()).toBeUndefined();

      yield* Fiber.interrupt(pending);
      // The stream's own releases found nothing left to release.
      expect(fake.connections[0]?.statementCloses).toBe(
        fake.events.filter((event) => event === "1:statement.close").length
      );
      expect(fake.events.at(-1)).toBe("database.close");
    })
  );

  it.effect("closes idle connections without waiting", () =>
    Effect.gen(function* idle() {
      const fake = fakeDriver();
      const logs = captureLogs();

      const { scope, sql } = yield* openClient(fake, logs, {
        maxConnections: 3,
      });

      yield* Effect.all([sql`SELECT 1`, sql`SELECT 2`, sql`SELECT 3`], {
        concurrency: "unbounded",
      });
      yield* Scope.close(scope, Exit.void);

      expect(fake.connections.map((connection) => connection.closes)).toEqual(
        fake.connections.map(() => 1)
      );
      expect(fake.databaseCloses).toBe(1);
      expect(fake.events.at(-1)).toBe("database.close");
    })
  );

  it.effect("fails a reserved connection used after shutdown with closed", () =>
    Effect.gen(function* reserved() {
      const fake = fakeDriver();
      const logs = captureLogs();
      const { scope, sql } = yield* openClient(fake, logs);
      const holder = yield* Scope.make();
      const connection = yield* Scope.provide(sql.reserve, holder);

      yield* Scope.close(scope, Exit.void);

      const failed = yield* Effect.flip(
        connection.execute("SELECT 1", [], noTransform)
      );

      expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
      expect(fake.connections[0]?.closes).toBe(1);
      yield* Scope.close(holder, Exit.void);
    })
  );
});

const makeWith = (
  environment: Record<string, string>,
  config: Partial<SnowflakeClientConfig>
) =>
  Effect.gen(function* makeClient() {
    const fake = fakeDriver();
    const logs = captureLogs();

    yield* Effect.scoped(SnowflakeClient.make({ ...options, ...config })).pipe(
      Effect.provide(
        Layer.mergeAll(
          fake.layer,
          Reactivity.layer,
          logs.layer,
          ConfigProvider.layer(ConfigProvider.fromUnknown(environment))
        )
      )
    );

    return warnings(logs);
  });

describe("libuv threadpool warning", () => {
  it.effect("warns once when maxConnections + 2 exceeds the threadpool", () =>
    Effect.gen(function* warns() {
      const lines = yield* makeWith(
        { UV_THREADPOOL_SIZE: "6" },
        { maxConnections: 5 }
      );

      expect(lines).toHaveLength(1);
      expect(String(lines[0]?.message[0])).toContain("(7)");
      expect(String(lines[0]?.message[0])).toContain("(6)");
    })
  );

  it.effect("assumes libuv's default of 4 when unset or invalid", () =>
    Effect.gen(function* defaults() {
      expect(yield* makeWith({}, { maxConnections: 3 })).toHaveLength(1);
      expect(yield* makeWith({}, { maxConnections: 2 })).toHaveLength(0);
      expect(
        yield* makeWith({ UV_THREADPOOL_SIZE: "lots" }, { maxConnections: 3 })
      ).toHaveLength(1);
    })
  );

  it.effect("does not warn when the threadpool fits", () =>
    Effect.gen(function* fits() {
      expect(
        yield* makeWith({ UV_THREADPOOL_SIZE: "12" }, { maxConnections: 10 })
      ).toHaveLength(0);
    })
  );
});

describe("cancelTimeout config", () => {
  it.effect("accepts an infinite wait", () =>
    Effect.gen(function* infinite() {
      const fake = fakeDriver();
      const logs = captureLogs();

      expect(
        yield* run(
          fake,
          logs,
          client.pipe(Effect.flatMap((sql) => sql`SELECT 1`)),
          { cancelTimeout: "Infinity" }
        )
      ).toEqual([{ n: 1 }]);
    })
  );
});

const dieReasons = (cause: Cause.Cause<unknown>) =>
  cause.reasons.filter(Cause.isDieReason);

/** Native events on connection `id` from index `from` on. */
const eventsOf = (fake: Fake, id: number, from = 0) =>
  fake.events.slice(from).filter((event) => event.startsWith(`${id}:`));

describe("seam cancels, abandoned transactions and shutdown order", () => {
  it.effect(
    "retains abandoned handles until a timed-out connection cancel rejects",
    () =>
      Effect.gen(function* lateSeamRejection() {
        const fake = fakeDriver({ seamCancel: "connection" });
        const scope = yield* Scope.fork(yield* Effect.scope);

        const connection = yield* PooledConnection.make(fake.database, {
          exposeRawCause: false,
          statementTimeoutSeconds: undefined,
          typeMapping: undefined,
        }).pipe(Scope.provide(scope));

        const slow = fake.hold("query:SELECT slow");
        const cancel = fake.hold("cancel");
        fake.fail("cancel", adbcError({ code: "IO" }));

        const query = yield* Effect.forkChild(
          connection.arrow.query("SELECT slow")
        );

        yield* slow.entered;
        const call = connection.state.inFlight;
        assert(call !== undefined);
        const interrupting = yield* Effect.forkChild(Fiber.interrupt(query));
        yield* cancel.entered;
        const mark = fake.events.length;
        yield* TestClock.adjust("5 seconds");
        yield* Fiber.join(interrupting);
        expect(Exit.hasInterrupts(yield* Fiber.await(query))).toBe(true);
        yield* Scope.close(scope, Exit.void);

        yield* slow.release;
        yield* Deferred.await(call.settled);
        yield* eventLoopTurn;
        const beforeRejection = eventsOf(fake, 1, mark);

        const reader = fake.hold("reader.close");
        const statement = fake.hold("statement.close");
        yield* cancel.release;
        yield* Effect.gen(function* orderedCloses() {
          yield* Effect.raceFirst(reader.entered, statement.entered);
          expect(eventsOf(fake, 1, mark)).toEqual(["1:reader.close"]);
          yield* reader.release;
          yield* statement.entered;
          expect(eventsOf(fake, 1, mark)).toEqual([
            "1:reader.close",
            "1:statement.close",
          ]);
        }).pipe(
          Effect.ensuring(Effect.andThen(reader.release, statement.release))
        );
        yield* until(() => fake.connections[0]?.closes === 1);
        expect(fake.connections[0]?.maxActive).toBe(1);
        expect(beforeRejection).toEqual([]);
        expect(eventsOf(fake, 1, mark)).toEqual([
          "1:reader.close",
          "1:statement.close",
          "1:connection.close",
        ]);
      }).pipe(Effect.provide(captureLogs().layer))
  );

  it.effect(
    "closes no statement, reader or connection while a seam cancel still uses them",
    () =>
      Effect.gen(function* seamOwnsHandles() {
        const fake = fakeDriver({ seamCancel: "statement" });
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");
        const cancel = fake.hold("cancel");

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            const { fiber, interruption } = yield* interruptSlow(sql, gate);
            yield* cancel.entered;
            const mark = fake.events.length;

            // The statement settles in time; the caller returns at once.
            yield* gate.release;
            yield* Fiber.join(interruption);
            expect(Exit.hasInterrupts(yield* Fiber.await(fiber))).toBe(true);
            expect(eventsOf(fake, 1, mark)).toEqual([]);

            // The cancel outlives its bound: the session is retired and
            // replaced, but its native close still waits for the cancel.
            yield* TestClock.adjust("5 seconds");
            expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
            expect(fake.connections[1]?.sql).toContain("SELECT 1");
            expect(eventsOf(fake, 1, mark)).toEqual([]);
            expect(fake.connections[0]?.closes).toBe(0);
          }).pipe(
            // Fail fast instead of waiting on the held cancel at shutdown.
            Effect.onError(() => cancel.release)
          )
        );

        // Shutdown did not wait for it either.
        expect(fake.connections[0]?.closes).toBe(0);
        const settledAt = fake.events.length;
        yield* cancel.release;
        yield* until(() => fake.connections[0]?.closes === 1);

        const after = fake.events.slice(settledAt);
        expect(after.indexOf("1:cancel")).toBe(0);
        expect(
          after.filter((event) =>
            /^1:(?:reader|statement|connection)\./u.test(event)
          )
        ).toEqual([
          "1:reader.close",
          "1:statement.close",
          "1:connection.close",
        ]);
      })
  );

  for (const outcome of ["rejects", "outlives cancelTimeout"] as const) {
    it.effect(
      `abandons an interrupted transaction whose statement settled but whose cancel ${outcome}`,
      () =>
        Effect.gen(function* settledCancelFailed() {
          const fake = fakeDriver({ seamCancel: "statement" });
          const logs = captureLogs();
          const gate = fake.hold("query:SELECT slow");

          const cancel =
            outcome === "rejects" ? undefined : fake.hold("cancel");

          if (outcome === "rejects") {
            fake.fail("cancel", adbcError({ code: "IO" }));
          }

          yield* run(
            fake,
            logs,
            Effect.gen(function* body() {
              const sql = yield* client;

              const fiber = yield* Effect.forkChild(
                sql.withTransaction(sql`SELECT slow`)
              );

              yield* gate.entered;

              const interruption = yield* Effect.forkChild(
                Fiber.interrupt(fiber)
              );

              yield* fake.reached("cancel");
              yield* gate.release;

              if (outcome === "rejects") {
                yield* until(() => warnings(logs).length === 1);
              } else {
                yield* until(() => fake.events.includes("1:next"));
                yield* TestClock.adjust("5 seconds");
              }

              yield* Fiber.join(interruption);
              const exit = yield* Fiber.await(fiber);

              assert(Exit.isFailure(exit));
              expect(Exit.hasInterrupts(exit)).toBe(true);
              expect(dieReasons(exit.cause)).toEqual([]);

              // Replaced: the next statement runs on a new session.
              yield* sql`SELECT after`;
            })
          );

          yield* cancel?.release ?? Effect.void;

          expect(fake.events).not.toContain("1:rollback");
          expect(fake.connections[0]?.sql).not.toContain("SELECT after");
          expect(
            fake.connections.find((each) => each.sql.includes("SELECT after"))
              ?.id
          ).toBe(2);
          expectQuiet(logs.lines);
        })
    );
  }

  it.effect(
    "cancels and closes sessions before the database under a parallel caller scope",
    () =>
      Effect.gen(function* parallelScope() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");
        const scope = yield* Scope.make("parallel");

        const sql = yield* SnowflakeClient.make({
          ...options,
          maxConnections: 1,
        }).pipe(
          Scope.provide(scope),
          Effect.provide(
            Layer.mergeAll(
              fake.layer,
              Reactivity.layer,
              logs.layer,
              roomyThreadpool
            )
          )
        );

        const statement = yield* Effect.forkChild(
          Effect.exit(sql`SELECT slow`)
        );

        yield* gate.entered;

        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        // Shutdown cancels the statement before anything else closes.
        yield* until(
          () =>
            cancelsOf(fake.connections).length > 0 || fake.databaseCloses > 0
        );
        yield* gate.release;
        yield* Fiber.join(closing);
        yield* Fiber.join(statement);

        const order = (event: string) => fake.events.indexOf(event);

        expect(fake.databaseCloses).toBe(1);
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 2, sql: cancelOf(1001) },
        ]);
        expect(order("1:connection.close")).toBeGreaterThan(-1);
        expect(order("2:connection.close")).toBeGreaterThan(-1);
        expect(order("1:connection.close")).toBeLessThan(
          order("database.close")
        );
        expect(order("2:connection.close")).toBeLessThan(
          order("database.close")
        );
        expect(order("2:query")).toBeLessThan(order("database.close"));
      })
  );
});
