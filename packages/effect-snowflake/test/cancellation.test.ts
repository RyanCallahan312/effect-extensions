import { it } from "@effect/vitest";
import {
  Cause,
  ConfigProvider,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Scope,
  Stream,
} from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import { SqlError, StatementTimeoutError } from "effect/sql/SqlError";
import { TestClock } from "effect/testing";
import { assert, describe, expect } from "vitest";

import { SnowflakeClient, SnowflakeOperation } from "../src/index.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  batches,
  cancelsOf,
  captureLogs,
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
  gate: { readonly entered: Promise<boolean> }
) =>
  Effect.gen(function* interruptSlowStatement() {
    const fiber = yield* Effect.forkChild(sql`SELECT slow`);
    yield* Effect.promise(() => gate.entered);
    const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));

    return { fiber, interruption };
  });

const client = Effect.service(SnowflakeClient.SnowflakeClient);

// The cancel request has its own `cancelTimeout` bound, so let it finish
// (the control connection's statement is closed) before advancing the clock.
const cancelDone = (fake: Fake) =>
  Effect.promise(() =>
    until(() => (fake.connections[1]?.statementCloses ?? 0) >= 1)
  );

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

            yield* Effect.promise(() =>
              fake.reached(`query:${cancelOf(1001)}`)
            );
            // Still waiting for the native call to settle.
            expect(interruption.pollUnsafe()).toBeUndefined();

            gate.release();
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

          yield* Effect.promise(() => gate.entered);
          const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));
          yield* Effect.promise(() => fake.reached(`query:${cancelOf(1001)}`));
          gate.release();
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
        expect(fake.databaseCloses).toBe(1);

        gate.release();
        yield* Effect.promise(() => until(() => abandoned()?.closes === 1));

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
          yield* Effect.promise(() => until(() => warnings(logs).length === 1));
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);

          expect(Exit.hasInterrupts(yield* Fiber.await(fiber))).toBe(true);
          gate.release();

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
            yield* Effect.promise(() =>
              until(() => warnings(logs).length === 1)
            );
            first.release();
            yield* Fiber.join(one.interruption);

            // Round 2: a new control connection sends it.
            const second = fake.hold("query:SELECT slow");
            const two = yield* interruptSlow(sql, second);
            yield* Effect.promise(() =>
              until(() => cancelsOf(fake.connections).length === 1)
            );
            second.release();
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
          yield* Effect.promise(() => stuck.entered);
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);
          yield* Effect.promise(() => until(() => warnings(logs).length === 1));
        })
      );

      // The control connection's own call was abandoned, never touched again,
      // and is closed once it settles.
      expect(fake.connections[1]?.closes).toBe(0);
      stuck.release();
      slow.release();
      yield* Effect.promise(() =>
        until(() => fake.connections.every((each) => each.closes === 1))
      );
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
            yield* Effect.promise(() => fake.reached("cancel"));
            gate.release();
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

          yield* Effect.promise(() => until(() => warnings(logs).length === 1));
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);
          gate.release();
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

            yield* Effect.promise(() => gate.entered);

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
            gate.release();
          })
        );

        yield* Effect.promise(() =>
          until(() => fake.connections[0]?.closes === 1)
        );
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

          yield* Effect.promise(() => gate.entered);
          const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));
          yield* Effect.promise(() => fake.reached(`query:${cancelOf(1001)}`));
          gate.release();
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

            yield* Effect.promise(() => gate.entered);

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

        gate.release();
        yield* Effect.promise(() =>
          until(() => fake.connections[0]?.closes === 1)
        );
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

          yield* Effect.promise(() => gate.entered);
          const interruption = yield* Effect.forkChild(Fiber.interrupt(fiber));
          yield* cancelDone(fake);
          yield* TestClock.adjust("5 seconds");
          yield* Fiber.join(interruption);

          expect(fake.connections[0]?.closes).toBe(0);
          expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
        })
      );

      gate.release();
      yield* Effect.promise(() =>
        until(() => fake.connections[0]?.closes === 1)
      );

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
const settle = Effect.promise(async () => {
  let turns = 0;

  await until(() => {
    turns += 1;

    return turns > 50;
  });
});

/** `true` once a call with `key` started; checked without waiting. */
const startedFlag = (fake: Fake, key: string) => {
  const flag = { started: false };

  void fake.reached(key).then(() => {
    flag.started = true;
  });

  return flag;
};

describe("cancel requests and connection reuse", () => {
  it.effect(
    "sends no cancel once the call settled, even when the control login completes later",
    () =>
      Effect.gen(function* lateCancel() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const holds: (() => void)[] = [];

        yield* run(
          fake,
          logs,
          Effect.gen(function* body() {
            const sql = yield* client;
            // Pool connection 1 (session 1001) is open before the login hold.
            yield* sql`SELECT warm`;

            const login = fake.hold("connect");
            holds.push(login.release);
            const slow = fake.hold("query:SELECT slow");
            const { interruption } = yield* interruptSlow(sql, slow);

            // The cancel request is logging in to the control connection.
            yield* Effect.promise(() => fake.reached("connect"));
            // The interrupted statement returns on its own, in time.
            slow.release();
            yield* Fiber.join(interruption);

            // The request stopped waiting for the login when the call
            // settled: the next statement may run on session 1001 at once.
            const victimGate = fake.hold("query:SELECT victim");
            holds.push(victimGate.release);
            const victim = yield* Effect.forkChild(sql`SELECT victim`);
            yield* Effect.promise(() => victimGate.entered);

            // The login completes while that statement runs: still no cancel.
            login.release();
            yield* Effect.promise(() =>
              until(() => fake.connections.length === 2)
            );
            yield* settle;
            expect(cancelsOf(fake.connections)).toEqual([]);

            victimGate.release();
            expect(yield* Fiber.join(victim)).toEqual([{ n: 1 }]);
          }).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                for (const releaseHold of holds) {
                  releaseHold();
                }
              })
            )
          )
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
            yield* Effect.promise(() => cancelGate.entered);
            slow.release();
            yield* Fiber.join(interruption);

            const victimStarted = startedFlag(fake, "query:SELECT victim");
            const victim = yield* Effect.forkChild(sql`SELECT victim`);
            yield* settle;
            expect(victimStarted.started).toBe(false);

            cancelGate.release();
            expect(yield* Fiber.join(victim)).toEqual([{ n: 1 }]);
          }).pipe(Effect.ensuring(Effect.sync(cancelGate.release)))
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

            yield* Effect.promise(() => cancelGate.entered);
            slow.release();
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
        cancelGate.release();
        yield* Effect.promise(() =>
          until(() => fake.connections.every((each) => each.closes === 1))
        );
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
            yield* Effect.promise(() => fake.reached("connect"));
            first.release();
            yield* Fiber.join(one.interruption);
            yield* settle;
            yield* TestClock.adjust("5 seconds");
            yield* settle;
            login.release();
            yield* Effect.promise(() =>
              until(() => fake.connections.length === 2)
            );
            yield* settle;

            // Round 2: the control connection from round 1 sends the cancel.
            fake.fail("query:SELECT slow", cancelled());
            const gate = fake.hold("query:SELECT slow");
            const two = yield* interruptSlow(sql, gate);
            yield* Effect.promise(() =>
              until(() => cancelsOf(fake.connections).length === 1)
            );
            gate.release();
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
            yield* Effect.promise(() => slow.entered);

            // The next `setSqlQuery` is the control connection's.
            const prepare = fake.hold("sql");

            const interruption = yield* Effect.forkChild(
              Fiber.interrupt(fiber)
            );

            yield* Effect.promise(() => prepare.entered);

            slow.release();
            yield* Fiber.join(interruption);
            prepare.release();
            yield* Effect.promise(() =>
              until(() => (fake.connections[1]?.statementCloses ?? 0) === 1)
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
          yield* Effect.promise(() =>
            until(() => fake.connections.length === 2)
          );
          yield* settle;

          const login = fake.hold("connect");
          const slow = fake.hold("query:SELECT slow");
          const first = yield* Effect.forkChild(sql`SELECT slow`);
          const second = yield* Effect.forkChild(sql`SELECT slow`);

          // Both in `executeQuery` (each connection's second query).
          const querying = (id: number) =>
            fake.events.filter((event) => event === `${id}:query`).length === 2;

          yield* Effect.promise(() => until(() => querying(1) && querying(2)));

          const interruptions = yield* Effect.forkChild(
            Effect.all([Fiber.interrupt(first), Fiber.interrupt(second)], {
              concurrency: "unbounded",
            })
          );

          yield* Effect.promise(() => fake.reached("connect"));
          yield* settle;
          login.release();
          yield* Effect.promise(() =>
            until(() => cancelsOf(fake.connections).length === 2)
          );
          slow.release();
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
            yield* Effect.promise(() =>
              until(() => fake.connections.length === 1)
            );
            expect(fake.connections[0]?.sql).toEqual([]);

            const { interruption } = yield* interruptSlow(sql, gate);
            yield* Effect.promise(() =>
              fake.reached(`query:${cancelOf(1002)}`)
            );
            gate.release();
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
            yield* Effect.promise(() =>
              until(() => warnings(logs).length === 1)
            );

            const { interruption } = yield* interruptSlow(sql, gate);
            yield* Effect.promise(() =>
              until(() => cancelsOf(fake.connections).length === 1)
            );
            gate.release();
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

        yield* run(
          fake,
          logs,
          Effect.promise(() => fake.reached("connect")),
          { warmUpControlConnection: true }
        );

        // Shutdown did not wait for the login; the late connection is closed.
        expect(fake.databaseCloses).toBe(1);
        login.release();
        yield* Effect.promise(() =>
          until(() => fake.connections[0]?.closes === 1)
        );
        expect(fake.connections[0]?.sql).toEqual([]);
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
            yield* Effect.promise(() =>
              fake.reached(`query:${cancelOf(1001)}`)
            );
            // Far past the default 5 seconds, short of connectionTTL.
            yield* TestClock.adjust("30 minutes");
            expect(interruption.pollUnsafe()).toBeUndefined();

            gate.release();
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
    "closes within cancelTimeout with a statement that never settles",
    () =>
      Effect.gen(function* blocked() {
        const fake = fakeDriver();
        const logs = captureLogs();
        const gate = fake.hold("query:SELECT slow");
        const { scope, sql } = yield* openClient(fake, logs);

        const running = yield* Effect.forkChild(sql`SELECT slow`);
        yield* Effect.promise(() => gate.entered);
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        const aborted = yield* Effect.flip(Fiber.join(running));
        expect(aborted.reason.operation).toBe(SnowflakeOperation.Closed);
        expectSanitized(aborted);

        yield* cancelDone(fake);
        yield* TestClock.adjust("4999 millis");
        expect(closing.pollUnsafe()).toBeUndefined();
        yield* TestClock.adjust("1 millis");
        yield* Fiber.join(closing);

        // Control connection and database closed; the busy connection waits.
        expect(fake.connections[1]?.closes).toBe(1);
        expect(fake.databaseCloses).toBe(1);
        expect(fake.connections[0]?.closes).toBe(0);

        const after = yield* Effect.flip(sql`SELECT 1`);
        expect(after.reason.operation).toBe(SnowflakeOperation.Closed);

        gate.release();
        yield* Effect.promise(() =>
          until(() => fake.connections[0]?.closes === 1)
        );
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
            yield* Effect.promise(() => cancel.entered);
            const mark = fake.events.length;

            // The statement settles in time; the caller returns at once.
            gate.release();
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
            Effect.onError(() => Effect.sync(() => cancel.release()))
          )
        );

        // Shutdown did not wait for it either.
        expect(fake.connections[0]?.closes).toBe(0);
        const settledAt = fake.events.length;
        cancel.release();
        yield* Effect.promise(() =>
          until(() => fake.connections[0]?.closes === 1)
        );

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

              yield* Effect.promise(() => gate.entered);

              const interruption = yield* Effect.forkChild(
                Fiber.interrupt(fiber)
              );

              yield* Effect.promise(() => fake.reached("cancel"));
              gate.release();

              if (outcome === "rejects") {
                yield* Effect.promise(() =>
                  until(() => warnings(logs).length === 1)
                );
              } else {
                yield* Effect.promise(() =>
                  until(() => fake.events.includes("1:next"))
                );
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

          cancel?.release();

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

        yield* Effect.promise(() => gate.entered);

        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        // Shutdown cancels the statement before anything else closes.
        yield* Effect.promise(() =>
          until(
            () =>
              cancelsOf(fake.connections).length > 0 || fake.databaseCloses > 0
          )
        );
        gate.release();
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
