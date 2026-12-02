import { it } from "@effect/vitest";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Latch,
  Scope,
  Stream,
} from "effect";
import {
  AuthenticationError,
  ConnectionError,
  SqlError,
} from "effect/sql/SqlError";
import { TestClock } from "effect/testing";
import { describe, expect } from "vitest";

import { AdbcDriver, layerFromModule } from "../src/adbc-driver.ts";
import * as SnowflakePool from "../src/internal/pool.ts";
import { SnowflakeOperation } from "../src/operations.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import { fromNativeFailure } from "../src/snowflake-error.ts";
import {
  adbcError,
  batches,
  captureLogs,
  eventLoopTurn,
  expectSanitized,
  fakeDriver,
  noTransform,
  options,
  secretBind,
  secretSql,
  until,
} from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

const makePool = (fake: Fake, config: Partial<SnowflakeClientConfig> = {}) =>
  SnowflakePool.make({ ...options, ...config }).pipe(
    Effect.provide(fake.layer)
  );

const validations = (fake: Fake) =>
  fake.connections.flatMap((connection) =>
    connection.sql.filter((sql) => sql === "SELECT CURRENT_TRANSACTION()")
  );

describe("pool", () => {
  it.effect("opens nothing until the first lease by default", () =>
    Effect.gen(function* lazy() {
      const fake = fakeDriver();
      const pool = yield* makePool(fake);

      expect(fake.connections).toHaveLength(0);
      const connection = yield* Effect.scoped(pool.acquire);

      expect(connection.sessionId).toBe("1001");
      expect(pool.config).toMatchObject({
        maxConnections: 10,
        minConnections: 0,
        warmUp: false,
      });
    })
  );

  it.effect("tolerates a failed first handshake during warm-up", () =>
    Effect.gen(function* tolerantWarmUp() {
      const fake = fakeDriver();
      fake.fail("connect", adbcError({ code: "IO" }));
      const pool = yield* makePool(fake, { warmUp: true });

      // The warm-up runs in the background; let its handshake fail.
      yield* fake.reached("connect");
      yield* until(
        () => fake.events.filter((event) => event === "connect").length === 1
      );
      yield* Effect.yieldNow;
      expect(fake.connections).toHaveLength(0);

      const connection = yield* Effect.scoped(pool.acquire);

      expect(connection.sessionId).toBe("1001");
      expect(fake.connections).toHaveLength(1);
    })
  );

  it.effect("warm-up opens one connection when the handshake succeeds", () =>
    Effect.gen(function* warmUp() {
      const fake = fakeDriver();
      const pool = yield* makePool(fake, { warmUp: true });

      // In the background: idle once the handshake completed.
      let stats = yield* pool.stats;

      while (stats.idle === 0) {
        yield* eventLoopTurn;
        stats = yield* pool.stats;
      }

      expect(stats).toMatchObject({ idle: 1, used: 0 });
      expect(fake.connections).toHaveLength(1);
    })
  );

  it.effect("does not wait for a hung warm-up handshake", () =>
    Effect.gen(function* hungWarmUp() {
      const fake = fakeDriver();
      const held = fake.hold("connect");
      const scope = yield* Scope.make();

      const making = yield* Effect.forkChild(
        makePool(fake, { warmUp: true }).pipe(Scope.provide(scope))
      );

      yield* held.entered;
      // Made without advancing the clock, the handshake still pending.
      yield* until(() => making.pollUnsafe() !== undefined);
      expect(Exit.isSuccess(yield* Fiber.await(making))).toBe(true);

      yield* held.release;
      yield* Scope.close(scope, Exit.void);
      expect(fake.open).toBe(0);
    })
  );

  it.effect("fails a lease with the classified handshake error", () =>
    Effect.gen(function* allHandshakesFail() {
      const fake = fakeDriver();
      fake.always("connect", adbcError({ code: "IO" }));
      const pool = yield* makePool(fake, { minConnections: 1 });
      const first = yield* Effect.flip(Effect.scoped(pool.acquire));

      expect(first.reason).toBeInstanceOf(ConnectionError);
      expect(first.reason.operation).toBe(SnowflakeOperation.Connect);
      expect(first.isRetryable).toBe(true);
      expectSanitized(first);

      fake.always(
        "connect",
        adbcError({ sqlState: "08004", vendorCode: 390_100 })
      );
      const second = yield* Effect.flip(Effect.scoped(pool.acquire));

      expect(second.reason).toBeInstanceOf(AuthenticationError);

      fake.clear("connect");
      yield* Effect.scoped(pool.acquire);
    })
  );

  it.effect(
    "labels a result that cannot be assembled while connecting as connect",
    () =>
      Effect.gen(function* unreadableSession() {
        const fake = fakeDriver();
        fake.mismatch("SELECT CURRENT_SESSION()");
        const pool = yield* makePool(fake);
        const failed = yield* Effect.flip(Effect.scoped(pool.acquire));

        // Like every other failure while the connection is set up.
        expect(failed.reason.operation).toBe(SnowflakeOperation.Connect);
        expect(failed.reason).toBeInstanceOf(ConnectionError);
        expectSanitized(failed);
      })
  );

  it.effect("times out a lease whose handshake hangs", () =>
    Effect.gen(function* hungHandshake() {
      const fake = fakeDriver();
      const held = fake.hold("connect");
      const pool = yield* makePool(fake);
      const lease = yield* Effect.forkChild(Effect.scoped(pool.acquire));
      yield* held.entered;
      yield* TestClock.adjust("30 seconds");
      const exit = yield* Fiber.await(lease);

      expect(Exit.isFailure(exit)).toBe(true);
      const failed = yield* Effect.flip(Fiber.join(lease));

      expect(failed.reason).toBeInstanceOf(ConnectionError);
      expect(failed.reason.operation).toBe(SnowflakeOperation.PoolAcquire);
      yield* held.release;
    })
  );

  it.effect("reuses a quarantined connection after a clean revalidation", () =>
    Effect.gen(function* reuse() {
      const fake = fakeDriver();
      fake.fail(`query:${secretSql}`, adbcError({ sqlState: "42000" }));
      const pool = yield* makePool(fake, { maxConnections: 1 });

      const failed = yield* Effect.flip(
        Effect.scoped(
          pool.acquire.pipe(
            Effect.flatMap((connection) =>
              connection.execute(secretSql, [secretBind], noTransform)
            )
          )
        )
      );

      expectSanitized(failed);
      expect(validations(fake)).toEqual([]);

      const again = yield* Effect.scoped(pool.acquire);

      expect(again.sessionId).toBe("1001");
      expect(again.state.status).toBe("healthy");
      expect(validations(fake)).toEqual(["SELECT CURRENT_TRANSACTION()"]);
    })
  );

  it.effect("retires and replaces a connection that fails validation", () =>
    Effect.gen(function* replaceInvalid() {
      const fake = fakeDriver();
      const pool = yield* makePool(fake, { maxConnections: 1 });

      const first = yield* Effect.scoped(
        Effect.tap(pool.acquire, (connection) => connection.quarantine)
      );

      fake.fail("query:SELECT CURRENT_TRANSACTION()", adbcError());
      const second = yield* Effect.scoped(pool.acquire);

      expect(first.state.status).toBe("retired");
      expect(second.sessionId).toBe("1002");
      expect(fake.connections[0]?.closes).toBe(1);
      expect(fake.maxOpen).toBe(1);
    })
  );

  it.effect("retires and replaces a connection with a stuck transaction", () =>
    Effect.gen(function* replaceStuck() {
      const fake = fakeDriver();
      const pool = yield* makePool(fake, { maxConnections: 1 });

      yield* Effect.scoped(
        Effect.tap(pool.acquire, (connection) =>
          Effect.andThen(
            connection.arrow.execute("BEGIN"),
            connection.quarantine
          )
        )
      );

      const [native] = fake.connections;

      if (native !== undefined) {
        native.stuck = true;
      }

      const second = yield* Effect.scoped(pool.acquire);

      expect(second.sessionId).toBe("1002");
      expect(native?.sql).toContain("ROLLBACK");
      expect(native?.closes).toBe(1);
    })
  );

  it.effect(
    "revalidates after an abandoned stream, not after a drained one",
    () =>
      Effect.gen(function* abandoned() {
        const fake = fakeDriver();
        fake.results.set("many", batches(3));
        const pool = yield* makePool(fake, { maxConnections: 1 });

        const stream = (take: number) =>
          Stream.unwrap(
            pool.acquire.pipe(
              Effect.map((connection) =>
                connection.executeStream("many", [], noTransform)
              )
            )
          ).pipe(Stream.take(take), Stream.runCollect);

        expect(yield* stream(10)).toHaveLength(3);
        yield* Effect.scoped(pool.acquire);
        expect(validations(fake)).toEqual([]);

        expect(yield* stream(1)).toHaveLength(1);
        const connection = yield* Effect.scoped(pool.acquire);

        expect(validations(fake)).toEqual(["SELECT CURRENT_TRANSACTION()"]);
        expect(connection.state.status).toBe("healthy");
        expect(fake.connections).toHaveLength(1);
      })
  );

  it.effect.each(["timeout", "scope closure"])(
    "removes a queued checkout on %s without a late handoff",
    (stop) =>
      Effect.gen(function* exhausted() {
        const fake = fakeDriver();
        const pool = yield* makePool(fake, { maxConnections: 1 });
        const parent = yield* Effect.scope;
        const holder = yield* Scope.fork(parent);
        const waiting = yield* Scope.fork(parent);
        const first = yield* Scope.provide(pool.acquire, holder);
        const handoffs: string[] = [];

        const borrow = (recipient: string) =>
          pool.acquire.pipe(
            Effect.tap((connection) =>
              Effect.sync(() =>
                handoffs.push(`${recipient}:${connection.sessionId}`)
              )
            )
          );

        const waiter = yield* Effect.forkChild(
          Scope.provide(borrow("waiter"), waiting)
        );

        const queued = yield* Effect.andThen(eventLoopTurn, pool.stats).pipe(
          Effect.repeat({ until: (stats) => stats.pending > 0 })
        );

        expect(queued).toMatchObject({ idle: 0, pending: 1, used: 1 });

        yield* stop === "scope closure"
          ? Scope.close(waiting, Exit.void)
          : TestClock.adjust("30 seconds");

        // Dequeued before joining the waiter or returning the holder's permit.
        expect(yield* pool.stats).toMatchObject({
          idle: 0,
          pending: 0,
          used: 1,
        });
        const failed = yield* Effect.flip(Fiber.join(waiter));

        expect(failed).toBeInstanceOf(SqlError);

        if (stop === "timeout") {
          expect(failed.reason).toBeInstanceOf(ConnectionError);
          expect(failed.reason.operation).toBe(SnowflakeOperation.PoolAcquire);
        } else {
          expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
        }

        yield* Scope.close(holder, Exit.void);
        expect(yield* pool.stats).toMatchObject({
          idle: 1,
          pending: 0,
          used: 0,
        });

        // The single permit is usable again, twice in a row.
        yield* Effect.scoped(borrow("next"));
        yield* Effect.scoped(pool.acquire);
        expect(handoffs).toEqual([`next:${first.sessionId}`]);
        expect(yield* pool.stats).toMatchObject({
          idle: 1,
          pending: 0,
          used: 0,
        });
        expect(fake.connections).toHaveLength(1);
      })
  );

  it.effect("never lends a retired connection and closes it exactly once", () =>
    Effect.gen(function* retired() {
      const fake = fakeDriver();
      const scope = yield* Scope.make();

      const pool = yield* Scope.provide(
        makePool(fake, { maxConnections: 2 }),
        scope
      );

      const first = yield* Effect.scoped(
        Effect.tap(pool.acquire, (connection) => connection.retire)
      );

      const leases = yield* Effect.scoped(
        Effect.all([pool.acquire, pool.acquire, pool.acquire].slice(0, 2))
      );

      expect(leases).not.toContain(first);
      expect(first.state.status).toBe("retired");
      expect(fake.connections[0]?.closes).toBe(1);

      yield* Scope.close(scope, Exit.void);
      expect(fake.connections.map((connection) => connection.closes)).toEqual([
        1, 1, 1,
      ]);
      expect(fake.events.at(-1)).toBe("database.close");
    })
  );

  it.effect("fails leases with operation closed once the pool closes", () =>
    Effect.gen(function* closed() {
      const fake = fakeDriver();
      const scope = yield* Scope.make();
      const pool = yield* Scope.provide(makePool(fake), scope);
      yield* Effect.scoped(pool.acquire);
      yield* Scope.close(scope, Exit.void);
      const failed = yield* Effect.flip(Effect.scoped(pool.acquire));

      expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
      expect(failed.isRetryable).toBe(false);
      expect(fake.open).toBe(0);
    })
  );

  it.effect("does not wait for a lease holder on shutdown", () =>
    Effect.gen(function* shutdown() {
      const fake = fakeDriver();
      const scope = yield* Scope.make();
      const pool = yield* Scope.provide(makePool(fake), scope);
      const release = yield* Deferred.make<boolean>();
      const leased = yield* Deferred.make<boolean>();

      const holder = yield* Effect.forkChild(
        Effect.scoped(
          Effect.andThen(pool.acquire, (connection) =>
            Effect.andThen(
              Deferred.succeed(leased, true),
              Effect.andThen(Deferred.await(release), () =>
                Effect.flip(connection.arrow.query("select 1"))
              )
            )
          )
        )
      );

      yield* Deferred.await(leased);
      yield* Scope.close(scope, Exit.void);

      // The holder still holds its lease; the connection is closed anyway.
      expect(holder.pollUnsafe()).toBeUndefined();
      expect(fake.connections[0]?.closes).toBe(1);
      expect(fake.events.at(-1)).toBe("database.close");

      yield* Deferred.succeed(release, true);
      const failed = yield* Fiber.join(holder);

      expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
      expect(fake.connections[0]?.closes).toBe(1);
    })
  );

  it.effect(
    "starts idle and leased connection closes in parallel before database close",
    () =>
      Effect.gen(function* parallelCloses() {
        const fake = fakeDriver({ requireDrainedDatabase: true });
        const scope = yield* Scope.fork(yield* Effect.scope, "parallel");

        const pool = yield* Scope.provide(
          makePool(fake, { maxConnections: 2 }),
          scope
        );

        yield* pool.acquire;
        yield* Effect.scoped(pool.acquire);
        expect(yield* pool.stats).toMatchObject({ idle: 1, used: 1 });

        const leased = fake.hold("connection.close:1");
        const idle = fake.hold("connection.close:2");
        const shutdown = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        yield* Effect.gen(function* observeCloses() {
          yield* until(
            () =>
              fake.started("connection.close:1") &&
              fake.started("connection.close:2")
          );
          yield* leased.entered;
          yield* idle.entered;
          expect(fake.open).toBe(2);
          const refused = yield* Effect.flip(Effect.scoped(pool.acquire));
          expect(refused.reason.operation).toBe(SnowflakeOperation.Closed);

          yield* idle.release;
          yield* until(() => fake.open === 1);
          expect(shutdown.pollUnsafe()).toBeUndefined();
          expect(fake.events).not.toContain("database.close");
        }).pipe(Effect.ensuring(Effect.andThen(idle.release, leased.release)));

        yield* Fiber.join(shutdown);
        expect(fake.connections.map(({ closes }) => closes)).toEqual([1, 1]);
        expect(fake.databaseCloses).toBe(1);
        expect(fake.events.at(-1)).toBe("database.close");
      })
  );

  it.effect(
    "races lease release with shutdown while another borrower keeps its lease",
    () =>
      Effect.gen(function* releaseDuringShutdown() {
        const fake = fakeDriver({ requireDrainedDatabase: true });
        const parent = yield* Effect.scope;
        const poolScope = yield* Scope.fork(parent, "parallel");
        const firstLease = yield* Scope.fork(parent);
        const secondLease = yield* Scope.fork(parent);

        const pool = yield* Scope.provide(
          makePool(fake, { maxConnections: 2 }),
          poolScope
        );

        const first = yield* Scope.provide(pool.acquire, firstLease);
        const second = yield* Scope.provide(pool.acquire, secondLease);
        yield* first.retire;
        const held = fake.hold("connection.close:1");

        const release = yield* Effect.forkChild(
          Scope.close(firstLease, Exit.void)
        );

        yield* held.entered;

        const shutdown = yield* Effect.forkChild(
          Scope.close(poolScope, Exit.void)
        );

        // Shutdown must close the other connection without waiting for either borrower.
        yield* until(() => fake.connections[1]?.closes === 1).pipe(
          Effect.onError(() => held.release)
        );
        const whileHeld = [release.pollUnsafe(), shutdown.pollUnsafe()];
        const databaseStarted = fake.events.includes("database.close");
        yield* held.release;
        yield* Fiber.join(release);
        yield* until(() => shutdown.pollUnsafe() !== undefined).pipe(
          Effect.onError(() => Scope.close(secondLease, Exit.void))
        );
        yield* Fiber.join(shutdown);

        const failed = yield* Effect.flip(
          second.arrow.query("SELECT after_shutdown")
        );

        expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
        yield* Scope.close(secondLease, Exit.void);
        expect(whileHeld).toEqual([undefined, undefined]);
        expect(databaseStarted).toBe(false);
        expect(fake.connections.map(({ closes }) => closes)).toEqual([1, 1]);
        expect(fake.databaseCloses).toBe(1);
        expect(fake.events.slice(-3)).toEqual([
          "1:connection.close",
          "2:connection.close",
          "database.close",
        ]);
      })
  );

  it.effect(
    "defers database close until abandoned work and native closes finish",
    () =>
      Effect.gen(function* deferredDatabaseClose() {
        const fake = fakeDriver({ requireDrainedDatabase: true });
        const query = fake.hold("query:SELECT slow");

        const cancel = fake.hold(
          "query:SELECT SYSTEM$CANCEL_ALL_QUERIES(1001)"
        );

        const connectionClose = fake.hold("connection.close:1");
        const scope = yield* Scope.make();

        const pool = yield* Scope.provide(
          makePool(fake, { maxConnections: 1 }),
          scope
        );

        const running = yield* pool.acquire.pipe(
          Effect.flatMap((connection) => connection.arrow.query("SELECT slow")),
          Effect.scoped,
          Effect.forkChild
        );

        yield* query.entered;
        const shutdown = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* cancel.entered;
        yield* TestClock.adjust("5 seconds");
        yield* Fiber.join(shutdown);

        const failed = yield* Effect.flip(Fiber.join(running));
        expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(fake.open).toBe(2);
        expect(fake.events).not.toContain("database.close");

        yield* query.release;
        yield* connectionClose.entered;
        yield* cancel.release;
        yield* until(() => fake.connections[1]?.closes === 1);
        expect(fake.events).not.toContain("database.close");

        yield* connectionClose.release;
        yield* until(() => fake.databaseCloses === 1);
        expect(fake.connections.map((connection) => connection.closes)).toEqual(
          [1, 1]
        );
        expect(
          fake.events.filter((event) => event === "database.close")
        ).toEqual(["database.close"]);
        expect(fake.events.at(-1)).toBe("database.close");
      })
  );

  for (const key of ["warmUp", "warmUpControlConnection"] as const) {
    it.effect(`defers database close during a pending ${key} login`, () =>
      Effect.gen(function* pendingLogin() {
        const fake = fakeDriver({ requireDrainedDatabase: true });
        const login = fake.hold("connect");
        const scope = yield* Scope.make();
        yield* Scope.provide(makePool(fake, { [key]: true }), scope);
        yield* login.entered;

        const shutdown = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* TestClock.adjust("5 seconds");
        yield* Fiber.join(shutdown);
        expect(fake.connections).toHaveLength(0);
        expect(fake.events).not.toContain("database.close");

        yield* login.release;
        yield* until(() => fake.databaseCloses === 1);
        expect(fake.connections.map((connection) => connection.closes)).toEqual(
          [1]
        );
        expect(fake.events).toEqual([
          "connect",
          "1:connection.close",
          "database.close",
        ]);
      })
    );
  }

  for (const failure of ["connect", "connection.close"] as const) {
    it.effect(`drains a late ${failure} rejection before database close`, () =>
      Effect.gen(function* rejectedNativeChild() {
        const fake = fakeDriver({
          // A rejected child close leaves it open. Database close is best-effort.
          requireDrainedDatabase: failure === "connect",
        });

        const login = fake.hold("connect");

        const childClose =
          failure === "connection.close"
            ? fake.hold("connection.close")
            : undefined;

        fake.fail(failure);

        const scope = yield* Scope.make();
        yield* Scope.provide(makePool(fake, { warmUp: true }), scope);
        yield* login.entered;

        const shutdown = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* TestClock.adjust("5 seconds");
        yield* Fiber.join(shutdown);
        expect(fake.events).toEqual(["connect"]);

        yield* login.release;

        if (childClose !== undefined) {
          yield* childClose.entered;
          expect(fake.events).not.toContain("database.close");
          yield* childClose.release;
        }

        yield* until(() => fake.databaseCloses === 1);
        expect(fake.events).toEqual(
          failure === "connect"
            ? ["connect", "database.close"]
            : ["connect", "1:connection.close", "database.close"]
        );
        expect(fake.open).toBe(failure === "connect" ? 0 : 1);
      })
    );
  }

  it.effect(
    "logs a sanitized database close rejection and still shuts down",
    () =>
      Effect.gen(function* rejectedDatabaseClose() {
        const fake = fakeDriver();
        const logs = captureLogs();
        fake.fail("database.close");

        yield* Effect.scoped(makePool(fake)).pipe(Effect.provide(logs.layer));

        expect(fake.events).toEqual(["database.close"]);
        expect(logs.lines).toContainEqual(
          expect.objectContaining({
            message: [
              "Snowflake database.close failed",
              expect.objectContaining({
                reason: expect.objectContaining({
                  operation: SnowflakeOperation.DatabaseClose,
                }),
              }),
            ],
          })
        );
        expect(logs.lines.map((line) => line.text).join("\n")).not.toContain(
          "hunter2"
        );
      })
  );

  it.effect("rejects invalid pool options with operation options", () =>
    Effect.gen(function* invalid() {
      const scope = yield* Scope.make();
      const initial = scope.state;

      const configs: Partial<SnowflakeClientConfig>[] = [
        { maxConnections: 0 },
        { maxConnections: 2, minConnections: 3 },
        { minConnections: 1.5 },
        { acquireTimeout: 0 },
        { cancelTimeout: 0 },
        { cancelTimeout: -1 },
        { statementTimeout: "8 days" },
      ];

      for (const config of configs) {
        const failed = yield* Effect.flip(
          Scope.provide(makePool(fakeDriver(), config), scope)
        );

        expect(failed.reason.operation).toBe(SnowflakeOperation.Options);
        expect(scope.state).toEqual(initial);
      }
    })
  );

  it.effect("preserves a loader failure without leaving an owned scope", () =>
    Effect.gen(function* driverLoadFailure() {
      const scope = yield* Scope.make();
      const initial = scope.state;

      const cause = fromNativeFailure(
        adbcError(),
        SnowflakeOperation.DriverLoad
      );

      const failed = yield* SnowflakePool.make(options).pipe(
        Scope.provide(scope),
        Effect.provideService(AdbcDriver, { open: () => Effect.fail(cause) }),
        Effect.flip
      );

      expect(failed.reason.operation).toBe(SnowflakeOperation.DriverLoad);
      expectSanitized(failed);
      expect(scope.state).toEqual(initial);
    })
  );

  it.effect("sanitizes a module export getter that throws during load", () =>
    Effect.gen(function* throwingExport() {
      const driver = layerFromModule(() =>
        Promise.resolve({
          get AdbcDatabase(): never {
            throw adbcError();
          },
        })
      );

      const failure = yield* SnowflakePool.make(options).pipe(
        Effect.provide(driver),
        Effect.flip
      );

      expect(failure).toBeInstanceOf(SqlError);
      expect(failure.reason.operation).toBe(SnowflakeOperation.DriverLoad);
      expect(failure.message).toBe("Snowflake driver.load failed");
      expectSanitized(failure);
    })
  );

  it.effect(
    "classifies missing and non-constructible exports as driver.load",
    () =>
      Effect.gen(function* invalidExports() {
        for (const module of [{}, { AdbcDatabase: () => ({}) }]) {
          // @ts-expect-error -- A JavaScript loader can return a malformed module.
          const driver = layerFromModule(() => module);

          const failure = yield* SnowflakePool.make(options).pipe(
            Effect.provide(driver),
            Effect.flip
          );

          expect(failure.reason.operation).toBe(SnowflakeOperation.DriverLoad);
          expect(failure.message).toBe("Snowflake driver.load failed");
        }
      })
  );

  it.effect("closes the database immediately if make is interrupted", () =>
    Effect.gen(function* interruptedMake() {
      const fake = fakeDriver();
      const scope = yield* Scope.make();
      const initial = scope.state;
      const opened = yield* Latch.make();
      const returnDatabase = yield* Latch.make();

      const making = yield* SnowflakePool.make(options).pipe(
        Scope.provide(scope),
        Effect.provideService(AdbcDriver, {
          open: () =>
            opened.open.pipe(
              Effect.andThen(returnDatabase.await),
              Effect.as(fake.database)
            ),
        }),
        Effect.forkChild
      );

      yield* opened.await;
      yield* Effect.forkChild(Fiber.interrupt(making), {
        startImmediately: true,
      });
      yield* returnDatabase.open;

      expect(Exit.hasInterrupts(yield* Fiber.await(making))).toBe(true);
      expect(fake.databaseCloses).toBe(1);
      expect(scope.state).toEqual(initial);
    })
  );

  it.effect(
    "never exceeds max connections or overlaps calls on one connection",
    () =>
      Effect.gen(function* concurrency() {
        const fake = fakeDriver();
        fake.results.set("many", batches(3));
        const pool = yield* makePool(fake, { maxConnections: 3 });

        const work = (index: number) =>
          Effect.scoped(
            pool.acquire.pipe(
              Effect.flatMap((connection) =>
                Effect.all(
                  [
                    connection.execute(`select ${index}`, [index], noTransform),
                    connection.arrow.execute("update"),
                    index % 3 === 0
                      ? Stream.runDrain(connection.arrow.stream("many"))
                      : connection.executeValues("values", []),
                  ],
                  { concurrency: "unbounded" }
                )
              )
            )
          );

        yield* Effect.forEach(
          Array.from({ length: 24 }, (_, index) => index),
          work,
          { concurrency: "unbounded", discard: true }
        );

        expect(fake.maxOpen).toBeLessThanOrEqual(3);
        expect(fake.connections.length).toBeLessThanOrEqual(3);
        expect(
          fake.connections.map((connection) => connection.maxActive)
        ).toEqual(fake.connections.map(() => 1));
      })
  );
});

// A statement that fails natively quarantines its connection, so the next
// lease revalidates it.
const quarantineFirst = (pool: SnowflakePool.SnowflakePool, fake: Fake) =>
  Effect.gen(function* quarantine() {
    fake.fail(`query:${secretSql}`, adbcError({ sqlState: "42000" }));

    yield* Effect.flip(
      Effect.scoped(
        pool.acquire.pipe(
          Effect.flatMap((connection) =>
            connection.execute(secretSql, [], noTransform)
          )
        )
      )
    );
  });

describe("pool revalidation and retirement", () => {
  it.effect(
    "does not open a connection for an already closed borrower scope",
    () =>
      Effect.gen(function* alreadyClosed() {
        const fake = fakeDriver();
        const pool = yield* makePool(fake);
        const owner = yield* Scope.make();
        yield* Scope.close(owner, Exit.void);
        const failure = yield* Effect.flip(Scope.provide(pool.acquire, owner));
        expect(failure.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(fake.events).toEqual([]);
      })
  );

  it.effect.each(["borrower scope closes", "caller is interrupted"])(
    "cancels held validation and returns its permit when the %s",
    (stop) =>
      Effect.gen(function* closedDuringValidation() {
        const fake = fakeDriver({ seamCancel: "statement" });
        const pool = yield* makePool(fake, { maxConnections: 1 });
        yield* quarantineFirst(pool, fake);
        const validation = fake.hold("query:SELECT CURRENT_TRANSACTION()");
        const owner = yield* Scope.fork(yield* Effect.scope);

        const checkout = yield* pool.acquire.pipe(
          Effect.tap((connection) =>
            Effect.sync(() =>
              fake.events.push(`borrow:${connection.sessionId}`)
            )
          ),
          Scope.provide(owner),
          Effect.forkChild
        );

        yield* validation.entered;
        const start = fake.events.length;

        const stopping = yield* Effect.forkChild(
          stop === "borrower scope closes"
            ? Scope.close(owner, Exit.void)
            : Fiber.interrupt(checkout)
        );

        yield* until(
          () => fake.started("cancel") || stopping.pollUnsafe() !== undefined
        );
        const beforeSettlement = fake.events.slice(start);
        const inUse = yield* pool.stats;
        yield* validation.release;
        yield* Fiber.join(stopping);
        const returned = yield* pool.stats;
        const exit = yield* Fiber.await(checkout);
        expect(beforeSettlement).toContain("cancel");
        expect(
          fake.events.filter((event) => event.startsWith("borrow:"))
        ).toEqual([]);

        if (stop === "borrower scope closes") {
          expect((yield* Effect.flip(exit)).reason.operation).toBe(
            SnowflakeOperation.Closed
          );
        } else {
          expect(
            Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
          ).toBe(true);
        }

        expect(inUse).toMatchObject({ idle: 0, used: 1 });
        expect(returned).toMatchObject({ idle: 1, pending: 0, used: 0 });
        expect((yield* Effect.scoped(pool.acquire)).sessionId).toBe("1001");
      })
  );

  it.effect(
    "closes a session retired while revalidating on acquire timeout, without another lease",
    () =>
      Effect.gen(function* timeoutDuringValidation() {
        const fake = fakeDriver();
        const pool = yield* makePool(fake, { maxConnections: 1 });
        yield* quarantineFirst(pool, fake);
        const validation = fake.hold("query:SELECT CURRENT_TRANSACTION()");

        const lease = yield* Effect.forkChild(Effect.scoped(pool.acquire));
        yield* validation.entered;
        yield* TestClock.adjust("30 seconds");

        // The interrupted validation is cancelled, then abandoned at its bound.
        yield* until(() => (fake.connections[1]?.statementCloses ?? 0) >= 1);
        yield* TestClock.adjust("5 seconds");
        const failed = yield* Effect.flip(Fiber.join(lease));

        expect(failed.reason.operation).toBe(SnowflakeOperation.PoolAcquire);
        expect(fake.connections[0]?.closes).toBe(0);

        // Once the validation returns, the retired session is closed, with
        // no further lease and no TTL.
        yield* validation.release;
        yield* until(() => fake.connections[0]?.closes === 1);
      })
  );

  for (const key of ["statement.close", "reader.close"] as const) {
    it.effect(
      `lends a different session when validation succeeds but its ${key} fails`,
      () =>
        Effect.gen(function* cleanupRetires() {
          const fake = fakeDriver();
          const pool = yield* makePool(fake, { maxConnections: 1 });
          yield* quarantineFirst(pool, fake);
          // The validation statement's cleanup is the next one.
          fake.fail(key, adbcError({ code: "IO" }));

          const borrowed = yield* Effect.scoped(pool.acquire);

          expect(validations(fake)).toEqual(["SELECT CURRENT_TRANSACTION()"]);
          expect(borrowed.sessionId).toBe("1002");
          expect(fake.connections[0]?.closes).toBe(1);
        })
    );
  }
});
