import { setImmediate } from "node:timers/promises";

import { it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber, Scope, Stream } from "effect";
import {
  AuthenticationError,
  ConnectionError,
  SqlError,
} from "effect/sql/SqlError";
import { TestClock } from "effect/testing";
import { describe, expect } from "vitest";

import * as SnowflakePool from "../src/internal/pool.ts";
import { SnowflakeOperation } from "../src/operations.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  batches,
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
      yield* Effect.promise(() => fake.reached("connect"));
      yield* Effect.promise(() =>
        until(
          () => fake.events.filter((event) => event === "connect").length === 1
        )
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
        yield* Effect.promise(() => setImmediate());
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

      yield* Effect.promise(() => held.entered);
      // Made without advancing the clock, the handshake still pending.
      yield* Effect.promise(() =>
        until(() => making.pollUnsafe() !== undefined)
      );
      expect(Exit.isSuccess(yield* Fiber.await(making))).toBe(true);

      held.release();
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
      yield* Effect.promise(() => held.entered);
      yield* TestClock.adjust("30 seconds");
      const exit = yield* Fiber.await(lease);

      expect(Exit.isFailure(exit)).toBe(true);
      const failed = yield* Effect.flip(Fiber.join(lease));

      expect(failed.reason).toBeInstanceOf(ConnectionError);
      expect(failed.reason.operation).toBe(SnowflakeOperation.PoolAcquire);
      held.release();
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

  it.effect("times out when the pool is exhausted and leaks no permit", () =>
    Effect.gen(function* exhausted() {
      const fake = fakeDriver();
      const pool = yield* makePool(fake, { maxConnections: 1 });
      const release = yield* Deferred.make<boolean>();
      const leased = yield* Deferred.make<boolean>();

      const holder = yield* Effect.forkChild(
        Effect.scoped(
          Effect.andThen(pool.acquire, () =>
            Effect.andThen(
              Deferred.succeed(leased, true),
              Deferred.await(release)
            )
          )
        )
      );

      yield* Deferred.await(leased);
      const waiter = yield* Effect.forkChild(Effect.scoped(pool.acquire));
      yield* Effect.yieldNow;
      expect(yield* pool.stats).toMatchObject({ pending: 1, used: 1 });

      yield* TestClock.adjust("30 seconds");
      const failed = yield* Effect.flip(Fiber.join(waiter));

      expect(failed).toBeInstanceOf(SqlError);
      expect(failed.reason).toBeInstanceOf(ConnectionError);
      expect(failed.reason.operation).toBe(SnowflakeOperation.PoolAcquire);
      expect(yield* pool.stats).toMatchObject({ pending: 0, used: 1 });

      yield* Deferred.succeed(release, true);
      yield* Fiber.join(holder);
      expect(yield* pool.stats).toMatchObject({ idle: 1, pending: 0, used: 0 });

      // The single permit is usable again, twice in a row.
      yield* Effect.scoped(pool.acquire);
      yield* Effect.scoped(pool.acquire);
      expect(yield* pool.stats).toMatchObject({ idle: 1, pending: 0, used: 0 });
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
      expect(pool.connections.has(first)).toBe(false);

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

  it.effect("rejects invalid pool options with operation options", () =>
    Effect.gen(function* invalid() {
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
        const failed = yield* Effect.flip(makePool(fakeDriver(), config));

        expect(failed.reason.operation).toBe(SnowflakeOperation.Options);
      }
    })
  );

  it.live(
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
    "closes a session retired while revalidating on acquire timeout, without another lease",
    () =>
      Effect.gen(function* timeoutDuringValidation() {
        const fake = fakeDriver();
        const pool = yield* makePool(fake, { maxConnections: 1 });
        yield* quarantineFirst(pool, fake);
        const validation = fake.hold("query:SELECT CURRENT_TRANSACTION()");

        const lease = yield* Effect.forkChild(Effect.scoped(pool.acquire));
        yield* Effect.promise(() => validation.entered);
        yield* TestClock.adjust("30 seconds");

        // The interrupted validation is cancelled, then abandoned at its bound.
        yield* Effect.promise(() =>
          until(() => (fake.connections[1]?.statementCloses ?? 0) >= 1)
        );
        yield* TestClock.adjust("5 seconds");
        const failed = yield* Effect.flip(Fiber.join(lease));

        expect(failed.reason.operation).toBe(SnowflakeOperation.PoolAcquire);
        expect(fake.connections[0]?.closes).toBe(0);

        // Once the validation returns, the retired session is closed, with
        // no further lease and no TTL.
        validation.release();
        yield* Effect.promise(() =>
          until(() => fake.connections[0]?.closes === 1)
        );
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
