import { it } from "@effect/vitest";
import {
  Field,
  Int64,
  makeData,
  RecordBatch,
  Schema,
  Struct,
  Table,
  tableFromArrays,
  Utf8,
} from "apache-arrow";
import { Cause, Effect, Exit, Fiber, Scope, Stream } from "effect";
import { constVoid } from "effect/Function";
import { MaxOpsBeforeYield, MixedScheduler, Scheduler } from "effect/Scheduler";
import {
  ConnectionError,
  SqlSyntaxError,
  UnknownError,
} from "effect/sql/SqlError";
import { describe, expect } from "vitest";

import type { ConnectionSettings } from "../src/internal/config.ts";
import * as PooledConnection from "../src/internal/pooled-connection.ts";
import { SnowflakeOperation } from "../src/operations.ts";
import {
  adbcError,
  batches,
  expectSanitized,
  fakeDriver,
  noTransform,
  secret,
  secretBind,
  secretSql,
  textTable,
  until,
} from "./pool-fixture.ts";

const settings: ConnectionSettings = {
  exposeRawCause: false,
  statementTimeoutSeconds: undefined,
  typeMapping: undefined,
};

const open = (
  fake: ReturnType<typeof fakeDriver>,
  overrides: Partial<ConnectionSettings> = {}
) => PooledConnection.make(fake.database, { ...settings, ...overrides });

describe("pooled connection", () => {
  it.effect("captures the session id at connect", () =>
    Effect.gen(function* sessionId() {
      const fake = fakeDriver();
      const connection = yield* open(fake, { statementTimeoutSeconds: 60 });

      expect(connection.sessionId).toBe("1001");
      expect(connection.state.status).toBe("healthy");
      expect(fake.connections[0]?.sql).toEqual([
        "ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 60",
        "SELECT CURRENT_SESSION()",
      ]);
    })
  );

  it.effect("rejects a session id that is not digits", () =>
    Effect.gen(function* badSession() {
      const fake = fakeDriver();
      fake.results.set(
        "SELECT CURRENT_SESSION()",
        textTable("CURRENT_SESSION()", ["1; drop"])
      );
      const failed = yield* Effect.flip(Effect.scoped(open(fake)));

      expect(failed.reason).toBeInstanceOf(ConnectionError);
      expect(failed.reason.operation).toBe(
        SnowflakeOperation.ConnectionValidate
      );
      expect(fake.connections[0]?.closes).toBe(1);
    })
  );

  it.effect("fails acquisition when the session query fails", () =>
    Effect.gen(function* sessionQueryFails() {
      const fake = fakeDriver();
      fake.fail("query:SELECT CURRENT_SESSION()", adbcError({ code: "IO" }));
      const failed = yield* Effect.flip(Effect.scoped(open(fake)));

      expect(failed.reason).toBeInstanceOf(ConnectionError);
      // Part of establishing the connection, so labelled `connect`.
      expect(failed.reason.operation).toBe(SnowflakeOperation.Connect);
      expectSanitized(failed);
      expect(fake.connections[0]?.closes).toBe(1);
    })
  );

  it.effect(
    "labels session setup failures connect, with the connection fallback",
    () =>
      Effect.gen(function* sessionSetupFails() {
        const fake = fakeDriver();
        fake.fail("execute", adbcError({ code: "Internal" }));

        const failed = yield* Effect.flip(
          Effect.scoped(open(fake, { statementTimeoutSeconds: 60 }))
        );

        expect(failed.reason).toBeInstanceOf(ConnectionError);
        expect(failed.reason.operation).toBe(SnowflakeOperation.Connect);
        expectSanitized(failed);
      })
  );

  it.effect("keeps statement labels once the connection is open", () =>
    Effect.gen(function* labelsAfterOpen() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      fake.fail("query", adbcError({ code: "Internal" }));

      const failed = yield* Effect.flip(
        connection.execute("SELECT 1", [], noTransform)
      );

      expect(failed.reason).toBeInstanceOf(UnknownError);
      expect(failed.reason.operation).toBe(SnowflakeOperation.Query);
    }).pipe(Effect.scoped)
  );

  it.effect("hands users a lease-scoped face without pool internals", () =>
    Effect.gen(function* hidesInternals() {
      const fake = fakeDriver();
      const pooled = yield* open(fake);
      const scope = yield* Scope.make();

      const face = yield* PooledConnection.lease(pooled).pipe(
        Scope.provide(scope)
      );

      expect(Object.keys(face).toSorted()).toEqual([
        "execute",
        "executeRaw",
        "executeStream",
        "executeUnprepared",
        "executeValues",
        "executeValuesUnprepared",
      ]);
      expect(yield* PooledConnection.internalsOf(face)).toBe(pooled);
      expect(yield* face.execute("SELECT 1", [], noTransform)).toEqual([
        { n: 1 },
      ]);

      // Once the lease ends, the face refuses work instead of running on a
      // connection that may belong to another lease.
      yield* Scope.close(scope, Exit.void);

      const ended = yield* Effect.flip(
        face.execute("SELECT 1", [], noTransform)
      );

      expect(ended.reason.operation).toBe(SnowflakeOperation.Closed);

      const endedStream = yield* Effect.flip(
        Stream.runDrain(face.executeStream("SELECT 1", [], noTransform))
      );

      expect(endedStream.reason.operation).toBe(SnowflakeOperation.Closed);

      const internalsAfter = yield* Effect.flip(
        PooledConnection.internalsOf(face)
      );

      expect(internalsAfter.reason.operation).toBe(SnowflakeOperation.Closed);

      const notAFace = yield* Effect.exit(PooledConnection.internalsOf(pooled));
      expect(Exit.isFailure(notAFace)).toBe(true);
    }).pipe(Effect.scoped)
  );

  it.effect(
    "fails other statements fast while a stream holds the connection",
    () =>
      Effect.gen(function* busyWhileStreaming() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(3));
        const pooled = yield* open(fake);

        const outcome = yield* pooled
          .executeStream("SELECT n", [], noTransform)
          .pipe(
            Stream.mapEffect(() =>
              Effect.flip(pooled.execute("SELECT 1", [], noTransform))
            ),
            Stream.take(1),
            Stream.runCollect
          );

        const [busy] = outcome;
        expect(busy?.reason).toBeInstanceOf(UnknownError);
        expect(busy?.reason.operation).toBe(SnowflakeOperation.ConnectionBusy);
        expect(busy?.reason.isRetryable).toBe(false);

        // The stream ended, so the connection takes statements again.
        expect(pooled.state.streaming).toBe(false);
        const rows = yield* pooled.execute("SELECT 1", [], noTransform);
        expect(rows).toEqual([{ n: 1 }]);
      }).pipe(Effect.scoped)
  );

  it.effect("decodes rows to plain objects with SnowflakeTypes defaults", () =>
    Effect.gen(function* decodeRows() {
      const fake = fakeDriver();
      fake.results.set(
        "rows",
        tableFromArrays({
          id: new BigInt64Array([9_007_199_254_740_993n, 7n]),
          name: ["a", "b"],
        })
      );
      const connection = yield* open(fake);
      const rows = yield* connection.execute("rows", [], noTransform);
      const values = yield* connection.executeValues("rows", []);

      const transformed = yield* connection.executeUnprepared(
        "rows",
        [],
        (input) => input.slice(1)
      );

      expect(rows).toEqual([
        { id: "9007199254740993", name: "a" },
        { id: 7, name: "b" },
      ]);
      expect(Object.getPrototypeOf(rows[0])).toBe(Object.prototype);
      expect(values).toEqual([
        ["9007199254740993", "a"],
        [7, "b"],
      ]);
      expect(transformed).toEqual([{ id: 7, name: "b" }]);
    })
  );

  it.effect(
    "keeps positions when an IPC batch has duplicate column names",
    () =>
      Effect.gen(function* duplicateColumns() {
        const fake = fakeDriver();

        const original = tableFromArrays({
          number: Int32Array.of(1),
          text: ["x"],
        });

        const fields = original.schema.fields.map(
          (field) => new Field("A", field.type, field.nullable, field.metadata)
        );

        const schema = new Schema(fields);

        const batch = new RecordBatch(
          schema,
          makeData({
            children: original.batches.flatMap(({ data }) => data.children),
            length: 1,
            type: new Struct(fields),
          })
        );

        // Give the IPC writer the correct schema; its reader hits Arrow's merge.
        Object.assign(batch, { schema });
        fake.results.set("duplicates", new Table(schema, [batch]));

        const connection = yield* open(fake);

        expect(
          yield* connection.execute("duplicates", [], noTransform)
        ).toEqual([{ A: "x" }]);
        expect(yield* connection.executeValues("duplicates", [])).toEqual([
          [1, "x"],
        ]);
        expect(
          yield* Stream.runCollect(
            connection.executeStream("duplicates", [], noTransform)
          )
        ).toEqual([{ A: "x" }]);
        const raw = yield* connection.arrow.query("duplicates");
        expect(raw.getChildAt(0)?.get(0)).toBe(1);
      })
  );

  it.effect(
    "returns the Arrow table from executeRaw, keeping empty schemas",
    () =>
      Effect.gen(function* raw() {
        const fake = fakeDriver();
        fake.results.set("empty", textTable("name", []));
        const connection = yield* open(fake);
        const table = yield* connection.executeRaw("empty", []);

        expect(table).toBeInstanceOf(Table);
        expect(table instanceof Table ? table.schema.names : []).toEqual([
          "name",
        ]);
        expect(table instanceof Table ? table.numRows : -1).toBe(0);
      })
  );

  it.effect("binds parameters through encodeParameters", () =>
    Effect.gen(function* bind() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      yield* connection.execute("select ?, ?", ["a", 1], noTransform);
      const [table] = fake.bound;

      expect(table?.schema.names).toEqual(["p1", "p2"]);
      expect(table?.schema.fields.map((field) => String(field.type))).toEqual([
        String(new Utf8()),
        String(new Int64()),
      ]);
      expect(table?.toArray().map((row) => row.toJSON())).toEqual([
        { p1: "a", p2: 1n },
      ]);
    })
  );

  it.effect("fails an unsupported bind value before any native call", () =>
    Effect.gen(function* badBind() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      const before = fake.events.length;

      const failed = yield* Effect.flip(
        connection.execute("select ?", [{ secret: secretBind }], noTransform)
      );

      expect(failed.reason).toBeInstanceOf(UnknownError);
      expect(failed.reason.operation).toBe(SnowflakeOperation.StatementBind);
      expect(fake.events.slice(before)).toEqual([]);
      expect(connection.state.status).toBe("healthy");
      expectSanitized(failed);
    })
  );

  it.effect(
    "quarantines after a failed statement and sanitizes the error",
    () =>
      Effect.gen(function* failedStatement() {
        const fake = fakeDriver();
        fake.fail(
          `query:${secretSql}`,
          adbcError({ sqlState: "42000", vendorCode: 1003 })
        );
        const connection = yield* open(fake);

        const failed = yield* Effect.flip(
          connection.execute(secretSql, [secretBind], noTransform)
        );

        expect(failed.reason).toBeInstanceOf(SqlSyntaxError);
        expect(failed.reason.operation).toBe(SnowflakeOperation.Query);
        expect(connection.state.status).toBe("quarantined");
        expectSanitized(failed);
        expect(failed.reason.cause).toMatchObject({
          sqlState: "42000",
          vendorCode: 1003,
        });
        // Statement released even though execution failed.
        expect(fake.events).toContain("1:statement.close");
      })
  );

  it.effect("exposes the raw native error only when asked", () =>
    Effect.gen(function* rawCause() {
      const fake = fakeDriver();
      const native = adbcError({ code: "IO" });
      fake.fail("execute", native);
      const connection = yield* open(fake, { exposeRawCause: true });
      const failed = yield* Effect.flip(connection.arrow.execute(secretSql));

      expect(failed.reason.cause).toBe(native);
      expect(failed.reason).toBeInstanceOf(ConnectionError);
      // The reason message stays generic.
      expect(failed.reason.message).not.toContain(secret);
    })
  );

  it.effect("returns the affected row count from arrow.execute", () =>
    Effect.gen(function* affected() {
      const fake = fakeDriver();
      const connection = yield* open(fake);

      expect(yield* connection.arrow.execute("update t set a = 1")).toBe(3);
    })
  );

  it.effect("keeps a fully drained stream healthy", () =>
    Effect.gen(function* drained() {
      const fake = fakeDriver();
      fake.results.set("many", batches(3));
      const connection = yield* open(fake);
      const before = fake.events.length;

      const collected = yield* Stream.runCollect(
        connection.executeStream("many", [], noTransform)
      );

      expect(collected).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
      expect(connection.state.status).toBe("healthy");
      // Three batches and the end of the stream.
      expect(
        fake.events.slice(before).filter((event) => event === "1:next")
      ).toHaveLength(4);
    })
  );

  it.effect("quarantines a stream abandoned after one batch", () =>
    Effect.gen(function* abandoned() {
      const fake = fakeDriver();
      fake.results.set("many", batches(3));
      const connection = yield* open(fake);

      const first = yield* connection.arrow
        .stream("many")
        .pipe(Stream.take(1), Stream.runCollect);

      expect(first).toHaveLength(1);
      expect(connection.state.status).toBe("quarantined");
      // Reader released before its statement.
      const tail = fake.events.slice(-2);
      expect(tail).toEqual(["1:reader.close", "1:statement.close"]);
    })
  );

  it.effect("quarantines a stream that fails mid-way", () =>
    Effect.gen(function* midway() {
      const fake = fakeDriver();
      fake.results.set("many", batches(3));
      const connection = yield* open(fake);
      fake.fail("next", adbcError({ code: "IO" }), 1);

      const failed = yield* Effect.flip(
        Stream.runCollect(connection.executeStream("many", [], noTransform))
      );

      expect(failed.reason.operation).toBe(SnowflakeOperation.StreamRead);
      expect(connection.state.status).toBe("quarantined");
      expectSanitized(failed);
    })
  );

  it.effect("quarantines a stream whose consumer is interrupted", () =>
    Effect.gen(function* interrupted() {
      const fake = fakeDriver();
      fake.results.set("many", batches(3));
      const connection = yield* open(fake);
      const held = fake.hold("next");

      const fiber = yield* Effect.forkChild(
        Stream.runDrain(connection.arrow.stream("many"))
      );

      yield* held.entered;
      const interrupting = yield* Effect.forkChild(Fiber.interrupt(fiber));
      yield* held.release;
      yield* Fiber.join(interrupting);

      expect(connection.state.status).toBe("quarantined");
    })
  );

  it.effect("retires the connection when statement cleanup fails", () =>
    Effect.gen(function* cleanupFails() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      fake.fail("statement.close", adbcError());
      const rows = yield* connection.execute("select 1", [], noTransform);

      expect(rows).toEqual([{ n: 1 }]);
      expect(connection.state.status).toBe("retired");
    })
  );

  it.effect("serializes concurrent statements on one connection", () =>
    Effect.gen(function* serialized() {
      const fake = fakeDriver();
      fake.results.set("many", batches(2));
      const connection = yield* open(fake);

      yield* Effect.all(
        [
          connection.execute("a", [], noTransform),
          connection.arrow.execute("b"),
          Stream.runDrain(connection.arrow.stream("many")),
          connection.executeValues("c", []),
        ],
        { concurrency: "unbounded" }
      );

      expect(fake.connections[0]?.maxActive).toBe(1);
    })
  );

  it.effect(
    "hands the permit on in FIFO order past an interrupted waiter",
    () =>
      Effect.gen(function* fifoHandoff() {
        const fake = fakeDriver();
        const connection = yield* open(fake);
        const held = fake.hold("query:first");

        const query = (sql: string) =>
          Effect.forkChild(connection.arrow.query(sql));

        const first = yield* query("first");
        yield* held.entered;

        const second = yield* query("second");
        yield* until(() => connection.permitUsers === 2);
        // The pull's caller scope outlives the interrupted waiter.
        const pull = yield* Stream.toPull(connection.arrow.stream("cancelled"));
        const cancelled = yield* Effect.forkChild(pull);
        yield* until(() => connection.permitUsers === 3);
        const fourth = yield* query("fourth");
        yield* until(() => connection.permitUsers === 4);

        yield* Fiber.interrupt(cancelled);
        const exit = yield* Fiber.await(cancelled);
        yield* held.release;
        yield* Fiber.joinAll([first, second, fourth]);
        yield* connection.retireIfBusy;
        expect(connection.state.status).toBe("healthy");
        expect(
          Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
        ).toBe(true);
        expect(fake.connections[0]?.sql).toEqual([
          "SELECT CURRENT_SESSION()",
          "first",
          "second",
          "fourth",
        ]);
        expect(fake.connections[0]?.maxActive).toBe(1);
      })
  );

  it.effect(
    "holds the stream permit through reader cleanup in a parallel scope",
    () =>
      Effect.gen(function* parallelStreamRelease() {
        const fake = fakeDriver();
        const connection = yield* open(fake);
        const scope = yield* Scope.fork(yield* Effect.scope, "parallel");

        const pull = yield* Stream.toPull(connection.arrow.stream("many")).pipe(
          Scope.provide(scope)
        );

        yield* pull;
        const commit = yield* Effect.forkChild(connection.transaction.commit);
        yield* until(() => connection.permitUsers === 2);
        const held = fake.hold("reader.close");
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* held.entered;
        const streamingDuringRelease = connection.state.streaming;
        yield* held.release;
        yield* Fiber.join(closing);
        yield* Fiber.join(commit);

        expect(streamingDuringRelease).toBe(true);
        expect(fake.events.slice(-3)).toEqual([
          "1:reader.close",
          "1:statement.close",
          "1:commit",
        ]);
      })
  );

  it.effect("runs transaction primitives with their operation labels", () =>
    Effect.gen(function* transaction() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      yield* connection.transaction.begin;

      expect(connection.state.autoCommit).toBe(false);
      yield* connection.transaction.commit;
      yield* connection.transaction.rollback;
      yield* connection.transaction.restoreAutoCommit;
      expect(connection.state.autoCommit).toBe(true);
      expect(fake.events.slice(-4)).toEqual([
        "1:autocommit:false",
        "1:commit",
        "1:rollback",
        "1:autocommit:true",
      ]);

      fake.fail("commit", adbcError({ code: "IO" }));
      const commit = yield* Effect.flip(connection.transaction.commit);

      expect(commit.reason.operation).toBe(
        SnowflakeOperation.TransactionCommit
      );
      expect(connection.state.status).toBe("quarantined");

      fake.fail("autocommit", adbcError());
      const autocommit = yield* Effect.flip(connection.transaction.begin);

      expect(autocommit.reason.operation).toBe(
        SnowflakeOperation.TransactionAutoCommit
      );
      expectSanitized(autocommit);
      yield* connection.retire;
      expect(connection.state.status).toBe("retired");
    })
  );

  it.effect("does not change autocommit on a closed native connection", () =>
    Effect.gen(function* closeBeforeAutoCommit() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      const [native] = fake.connections;
      const scheduler = new MixedScheduler("async", () => constVoid);

      const begin = connection.transaction.begin.pipe(
        Effect.provideService(Scheduler, scheduler),
        Effect.forkChild({ startImmediately: true })
      );

      // Locate the last scheduler step before setAutoCommit using one successful begin.
      let steps = 0;
      scheduler.shouldYield = () => {
        if (native?.autoCommit) {
          steps += 1;
        }

        return false;
      };

      yield* Fiber.join(yield* begin);
      expect(native?.autoCommit).toBe(false);
      yield* connection.transaction.restoreAutoCommit;
      const from = fake.events.length;
      scheduler.shouldYield = () => {
        steps -= 1;

        return steps === 0;
      };

      const paused = yield* begin;
      expect(steps).toBe(0);
      expect(native?.autoCommit).toBe(true);
      yield* connection.close;
      expect(native?.closes).toBe(1);
      paused.currentDispatcher.flush();
      const exit = yield* Fiber.await(paused);

      expect(fake.events.slice(from)).toEqual(["1:connection.close"]);
      expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toMatchObject({
        reason: { operation: SnowflakeOperation.Closed },
      });
    })
  );

  it.effect.each(["succeeds", "throws"])(
    "records the outcome when setAutoCommit %s just before interruption",
    (outcome) =>
      Effect.gen(function* interruptAfterAutoCommit() {
        const fake = fakeDriver();
        const connection = yield* open(fake);
        const [native] = fake.connections;
        const scheduler = new MixedScheduler();

        if (outcome === "throws") {
          fake.fail("autocommit", adbcError());
        }

        scheduler.shouldYield = () =>
          fake.events.at(-1) === "1:autocommit:false";

        const begin = yield* connection.transaction.begin.pipe(
          Effect.provideService(Scheduler, scheduler),
          Effect.forkChild({ startImmediately: true })
        );

        expect(fake.events.at(-1)).toBe("1:autocommit:false");
        scheduler.shouldYield = () => false;
        yield* Fiber.interrupt(begin);
        expect(Exit.hasInterrupts(yield* Fiber.await(begin))).toBe(true);
        expect(connection.state.autoCommit).toBe(native?.autoCommit);
        expect(connection.state.autoCommit).toBe(outcome === "throws");
        expect(connection.state.status).toBe(
          outcome === "throws" ? "quarantined" : "healthy"
        );
      })
  );

  it.effect("revalidates a quarantined connection", () =>
    Effect.gen(function* revalidate() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      const [native] = fake.connections;

      // Healthy: no round trip.
      expect(yield* connection.revalidate).toBe(true);
      expect(native?.sql).toEqual(["SELECT CURRENT_SESSION()"]);

      yield* connection.quarantine;
      expect(yield* connection.revalidate).toBe(true);
      expect(connection.state.status).toBe("healthy");
      expect(native?.sql.at(-1)).toBe("SELECT CURRENT_TRANSACTION()");

      // Transaction opened through ADBC (autocommit off): rollback, restore.
      yield* connection.transaction.begin;
      yield* connection.quarantine;
      expect(yield* connection.revalidate).toBe(true);
      expect(connection.state.autoCommit).toBe(true);
      expect(fake.events).toContain("1:rollback");

      // Transaction opened with SQL BEGIN (autocommit on): SQL ROLLBACK.
      yield* connection.arrow.execute("BEGIN");
      yield* connection.quarantine;
      expect(yield* connection.revalidate).toBe(true);
      expect(native?.sql.slice(-3)).toEqual([
        "SELECT CURRENT_TRANSACTION()",
        "ROLLBACK",
        "SELECT CURRENT_TRANSACTION()",
      ]);
    })
  );

  it.effect("retires a connection whose transaction stays open", () =>
    Effect.gen(function* stuck() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      yield* connection.arrow.execute("BEGIN");
      const [native] = fake.connections;

      if (native !== undefined) {
        native.stuck = true;
      }

      yield* connection.quarantine;
      expect(yield* connection.revalidate).toBe(false);
      expect(connection.state.status).toBe("retired");
      // Retired is terminal.
      expect(yield* connection.revalidate).toBe(false);
    })
  );

  it.effect("retires a connection whose validation query fails", () =>
    Effect.gen(function* failedValidation() {
      const fake = fakeDriver();
      const connection = yield* open(fake);
      fake.fail("query:SELECT CURRENT_TRANSACTION()", adbcError());
      yield* connection.quarantine;

      expect(yield* connection.revalidate).toBe(false);
      expect(connection.state.status).toBe("retired");
    })
  );

  it.effect("closes once, after the in-flight call settles", () =>
    Effect.gen(function* closeAfterSettle() {
      const fake = fakeDriver();
      const scope = yield* Scope.make();
      const connection = yield* Scope.provide(open(fake), scope);
      const held = fake.hold("execute");
      const running = yield* Effect.forkChild(connection.arrow.execute("slow"));
      yield* held.entered;

      expect(connection.state.inFlight).toBeDefined();

      const queued = yield* Effect.forEach(["queued A", "queued B"], (sql) =>
        Effect.forkChild(Effect.flip(connection.arrow.query(sql)))
      );

      yield* until(() => connection.permitUsers === 3);
      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

      for (const waiter of queued) {
        expect((yield* Fiber.join(waiter)).reason.operation).toBe(
          SnowflakeOperation.Closed
        );
      }

      expect(fake.connections[0]?.closes).toBe(0);
      // Closing fails the waiting caller at once; the native close waits.
      const aborted = yield* Effect.flip(Fiber.join(running));

      expect(aborted.reason.operation).toBe(SnowflakeOperation.Closed);
      yield* held.release;
      yield* Fiber.join(closing);
      expect(fake.connections[0]?.closes).toBe(1);
      expect(fake.connections[0]?.sql).toEqual([
        "SELECT CURRENT_SESSION()",
        "slow",
      ]);
      expect(connection.state.inFlight).toBeUndefined();

      const closed = yield* Effect.flip(connection.arrow.query("select 1"));

      expect(closed.reason.operation).toBe(SnowflakeOperation.Closed);
    })
  );
});

describe("pooled connection shutdown order", () => {
  for (const leader of ["explicit close", "scope shutdown"] as const) {
    it.effect(
      `both callers wait for one native close when ${leader} starts first`,
      () =>
        Effect.gen(function* concurrentClose() {
          const fake = fakeDriver();
          const scope = yield* Scope.fork(yield* Effect.scope);
          const connection = yield* Scope.provide(open(fake), scope);
          const held = fake.hold("connection.close:1");
          const shutdown = Scope.close(scope, Exit.void);

          const start = (close: Effect.Effect<void>) =>
            close.pipe(
              Effect.map(() => fake.connections[0]?.closes),
              Effect.forkChild({ startImmediately: true })
            );

          const explicitFirst = leader === "explicit close";

          const first = yield* start(
            explicitFirst ? connection.close : shutdown
          );

          yield* held.entered;

          const second = yield* start(
            explicitFirst ? shutdown : connection.close
          );

          const whileHeld = [first.pollUnsafe(), second.pollUnsafe()];

          yield* held.release;
          expect(whileHeld).toEqual([undefined, undefined]);
          expect(yield* Fiber.join(first)).toBe(1);
          expect(yield* Fiber.join(second)).toBe(1);

          yield* connection.close;
          expect(
            fake.events.filter((event) => event === "1:connection.close")
          ).toHaveLength(1);
        })
    );
  }

  // Shutdown fails the waiting caller (whose scope then releases the
  // statement behind the in-flight call) and waits for the call itself; the
  // reader that arrives late must still be released before its statement.
  for (const ops of [undefined, 3, 4, 5, 6, 8, 16, 64] as const) {
    it.effect(
      `releases a late reader before its statement when the call settles during shutdown (MaxOpsBeforeYield ${ops ?? "default"})`,
      () =>
        Effect.gen(function* lateReader() {
          const fake = fakeDriver();
          const scope = yield* Scope.make();
          const connection = yield* Scope.provide(open(fake), scope);
          const held = fake.hold("query:SELECT slow");

          const running = yield* Effect.forkChild(
            Effect.flip(connection.arrow.query("SELECT slow"))
          );

          yield* held.entered;
          const mark = fake.events.length;

          const closing = yield* Effect.forkChild(
            Scope.close(scope, Exit.void)
          );

          yield* Effect.yieldNow;
          yield* held.release;
          yield* Fiber.join(closing);
          const failure = yield* Fiber.join(running);
          yield* until(() => fake.connections[0]?.closes === 1);

          expect(failure.reason.operation).toBe(SnowflakeOperation.Closed);
          expect(
            fake.events
              .slice(mark)
              .filter((event) =>
                /^1:(?:reader|statement|connection)\./u.test(event)
              )
          ).toEqual([
            "1:reader.close",
            "1:statement.close",
            "1:connection.close",
          ]);
        }).pipe(
          ops === undefined
            ? (effect) => effect
            : Effect.provideService(MaxOpsBeforeYield, ops)
        )
    );
  }
});
