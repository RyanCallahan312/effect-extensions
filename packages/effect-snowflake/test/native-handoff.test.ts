import { it } from "@effect/vitest";
import {
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  Predicate,
  Scope,
} from "effect";
import { MixedScheduler, Scheduler } from "effect/Scheduler";
import { assert, describe, expect } from "vitest";

import * as Canceller from "../src/internal/cancellation.ts";
import * as PooledConnection from "../src/internal/pooled-connection.ts";
import { SnowflakeOperation } from "../src/operations.ts";
import { captureLogs, fakeDriver, until } from "./pool-fixture.ts";

const settings = {
  exposeRawCause: false,
  statementTimeoutSeconds: undefined,
  typeMapping: undefined,
};

// Interrupt the actual native caller after the driver's promise settles.
const interruptDelivery = () => {
  let delivering: Fiber.Fiber<unknown, unknown> | undefined;
  let interrupted = false;
  const scheduler = new MixedScheduler();

  scheduler.shouldYield = (fiber) => {
    if (
      fiber !== delivering ||
      interrupted ||
      // Effect 4.1.7: yield in the masked native handoff, not the earlier
      // race finalizer where interruption would still call the orphan handler.
      fiber.currentOpCount < 11 ||
      !Predicate.hasProperty(fiber, "interruptible") ||
      fiber.interruptible !== false
    ) {
      return false;
    }

    interrupted = true;
    queueMicrotask(() => fiber.interruptUnsafe());

    return true;
  };

  const call = async <A>(run: () => Promise<A>) => {
    const caller = Fiber.getCurrent();
    const value = await run();
    delivering = caller;

    return value;
  };

  return { call, interrupted: () => interrupted, scheduler };
};

describe("native acquisition handoff", () => {
  it.effect("closes a pooled connection interrupted at delivery", () =>
    Effect.gen(function* interruptedLogin() {
      const fake = fakeDriver();
      const handoff = interruptDelivery();

      const database = {
        ...fake.database,
        connect: () => handoff.call(fake.database.connect),
      };

      const fiber = yield* PooledConnection.make(database, settings).pipe(
        Effect.scoped,
        Effect.provideService(Scheduler, handoff.scheduler),
        Effect.forkChild
      );

      expect(Exit.hasInterrupts(yield* Fiber.await(fiber))).toBe(true);
      expect(handoff.interrupted()).toBe(true);
      expect(fake.events).toEqual(["connect", "1:connection.close"]);
    })
  );

  it.effect(
    "does not wait for a late login when closing the pooled scope",
    () =>
      Effect.gen(function* closeBeforeLogin() {
        const fake = fakeDriver();
        const login = fake.hold("connect");
        const owner = yield* Scope.fork(yield* Effect.scope);

        const fiber = yield* PooledConnection.make(fake.database, settings, {
          request: () => Effect.undefined,
          timeout: Duration.zero,
        }).pipe(Scope.provide(owner), Effect.forkChild);

        yield* login.entered;
        yield* Scope.close(owner, Exit.void);

        const failure = yield* Effect.flip(Fiber.join(fiber));
        expect(failure.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(fake.events).toEqual(["connect"]);

        yield* login.release;
        yield* until(() => fake.connections[0]?.closes === 1);
        expect(fake.events).toEqual(["connect", "1:connection.close"]);
      }).pipe(Effect.scoped)
  );

  it.effect.each(["statement", "reader"])(
    "closes a control %s interrupted at delivery before its parent",
    (handle) =>
      Effect.gen(function* interruptedControl() {
        const fake = fakeDriver();
        const handoff = interruptDelivery();

        const database = {
          ...fake.database,
          connect: async () => {
            const connection = await fake.database.connect();

            return {
              ...connection,
              createStatement: () =>
                handle === "statement"
                  ? handoff.call(connection.createStatement)
                  : connection.createStatement().then((statement) => ({
                      ...statement,
                      executeQuery: () => handoff.call(statement.executeQuery),
                    })),
            };
          },
        };

        const canceller = yield* Canceller.make(
          database,
          Duration.seconds(5),
          {}
        );

        const result = yield* canceller
          .request({
            cancel: undefined,
            sessionId: "1001",
            settled: Deferred.makeUnsafe(),
          })
          .pipe(Effect.provideService(Scheduler, handoff.scheduler));

        assert(result !== undefined);
        expect(yield* result).toBe(handle === "statement");
        expect(handoff.interrupted()).toBe(true);
        expect(fake.events).toEqual([
          "connect",
          "1:statement.create",
          ...(handle === "reader"
            ? ["1:sql", "1:query", "1:reader.close"]
            : []),
          "1:statement.close",
          "1:connection.close",
        ]);
      }).pipe(Effect.provide(captureLogs().layer))
  );
});
