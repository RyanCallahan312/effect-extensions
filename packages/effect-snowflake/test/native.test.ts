import { setImmediate } from "node:timers/promises";

import { it } from "@effect/vitest";
import { Deferred, Duration, Effect, Exit, Fiber } from "effect";
import { MaxOpsBeforeYield } from "effect/Scheduler";
import { describe, expect } from "vitest";

import { SnowflakeOperation } from "../src/index.ts";
import {
  callNative,
  initialState,
  release,
  shutdown,
} from "../src/internal/native.ts";
import type { Cancellation, Cleanup } from "../src/internal/native.ts";
import { secret, until } from "./pool-fixture.ts";

const noCancel: Cancellation = {
  request: () => Effect.undefined,
  timeout: Duration.seconds(1),
};

/** Collects unhandled rejections while `effect` runs and a few turns after. */
const unhandledDuring = <A, E>(effect: Effect.Effect<A, E>) =>
  Effect.gen(function* collectUnhandled() {
    const seen: string[] = [];

    // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Node passes whatever was rejected.
    const listener = (reason: unknown) => {
      seen.push(reason instanceof Error ? reason.message : String(reason));
    };

    process.prependListener("unhandledRejection", listener);

    const exit = yield* Effect.exit(effect);

    // Node reports unhandled rejections after the microtask queue drains.
    let turns = 0;

    yield* Effect.promise(() =>
      until(() => {
        turns += 1;

        return turns > 5;
      })
    );

    process.removeListener("unhandledRejection", listener);

    return { exit, seen };
  });

const rejectSoon = async () => {
  await setImmediate();

  throw new Error(secret);
};

describe("native releases", () => {
  // A scheduler yield between "nothing in flight" and starting the release
  // let a second release start on the same connection (budgets 3 to 5 did).
  // Budgets below 3 stall the test runtime itself.
  for (const ops of [3, 4, 5, 6, 8, 16]) {
    it.effect(`runs one release at a time (MaxOpsBeforeYield ${ops})`, () =>
      Effect.gen(function* oneAtATime() {
        const state = initialState(noCancel, {});
        const activity = { active: 0, max: 0, runs: 0 };

        const cleanup = (): Cleanup => ({
          operation: SnowflakeOperation.StatementClose,
          options: {},
          run: async () => {
            activity.active += 1;
            activity.runs += 1;
            activity.max = Math.max(activity.max, activity.active);
            await setImmediate();
            activity.active -= 1;
          },
        });

        yield* Effect.all(
          [release(state, cleanup()), release(state, cleanup())],
          { concurrency: "unbounded", discard: true }
        ).pipe(Effect.provideService(MaxOpsBeforeYield, ops));

        yield* Effect.promise(() =>
          until(() => activity.runs === 2 && activity.active === 0)
        );

        expect(activity.max).toBe(1);
      })
    );
  }
});

describe("native calls", () => {
  it.effect(
    "handles a rejection when the caller is interrupted before it starts waiting",
    () =>
      Effect.gen(function* interruptedBeforeWait() {
        const state = initialState(noCancel, {});

        const { exit, seen } = yield* unhandledDuring(
          callNative(
            state,
            SnowflakeOperation.Query,
            () => {
              // The interrupt lands while the call starts (uninterruptibly), so
              // the fiber is interrupted as soon as it would start waiting.
              Fiber.getCurrent()?.interruptUnsafe();

              return rejectSoon();
            },
            {}
          ).pipe(Effect.forkChild, Effect.flatMap(Fiber.await))
        );

        expect(Exit.isSuccess(exit) && Exit.hasInterrupts(exit.value)).toBe(
          true
        );
        expect(seen).toEqual([]);
      })
  );

  it.effect(
    "handles a rejection when the connection closes before the caller waits",
    () =>
      Effect.gen(function* closedBeforeWait() {
        const state = initialState(noCancel, {});

        const { exit, seen } = yield* unhandledDuring(
          callNative(
            state,
            SnowflakeOperation.Query,
            () => {
              state.closed = true;

              return rejectSoon();
            },
            {}
          )
        );

        expect(Exit.isFailure(exit)).toBe(true);
        expect(seen).toEqual([]);
      })
  );
});

describe("results that arrive for nobody", () => {
  // The window between the native promise settling (in-flight latch cleared)
  // and the value reaching its caller. Only fibers awaiting the latch run in
  // it; this one starts the connection's shutdown there, which fails the
  // caller with `closed` and finds nothing in flight.
  it.effect(
    "releases a result whose caller shutdown detached after it settled",
    () =>
      Effect.gen(function* settledThenDetached() {
        const state = initialState(noCancel, {});
        const released: string[] = [];
        const value = Promise.withResolvers<string>();

        const cleanup = (name: string): Cleanup => ({
          operation: SnowflakeOperation.ReaderClose,
          options: {},
          run: async () => {
            released.push(name);
            await setImmediate();
          },
        });

        const caller = yield* Effect.forkChild(
          Effect.exit(
            callNative(
              state,
              SnowflakeOperation.Query,
              () => value.promise,
              {},
              {
                orphan: {
                  operation: SnowflakeOperation.ReaderClose,
                  run: async () => {
                    released.push("reader");
                    await setImmediate();
                  },
                },
              }
            )
          )
        );

        yield* Effect.promise(() => until(() => state.inFlight !== undefined));
        const { inFlight } = state;

        if (inFlight === undefined) {
          throw new Error("expected a call in flight");
        }

        const closing = yield* Effect.forkChild(
          Effect.andThen(
            Deferred.await(inFlight.settled),
            shutdown(state, cleanup("connection"))
          )
        );

        yield* Effect.yieldNow;

        value.resolve("reader");
        const exit = yield* Fiber.join(caller);
        yield* Fiber.join(closing);
        yield* Effect.promise(() =>
          until(() => released.length === 2, 50)
        ).pipe(Effect.ignore);

        expect(Exit.isFailure(exit)).toBe(true);
        expect(released).toEqual(["reader", "connection"]);
      })
  );
});
