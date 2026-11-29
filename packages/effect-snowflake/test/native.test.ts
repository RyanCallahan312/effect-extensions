import { it } from "@effect/vitest";
import {
  Cause,
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  FiberSet,
  Scope,
} from "effect";
import { constVoid } from "effect/Function";
import { MaxOpsBeforeYield, MixedScheduler, Scheduler } from "effect/Scheduler";
import { assert, describe, expect } from "vitest";

import { SnowflakeOperation } from "../src/index.ts";
import * as Canceller from "../src/internal/cancellation.ts";
import {
  callNative,
  callNativeSync,
  initialState,
  release,
  shutdown,
} from "../src/internal/native.ts";
import type {
  Cancellation,
  CancelTarget,
  Cleanup,
} from "../src/internal/native.ts";
import {
  adbcError,
  eventLoopTurn,
  fakeDriver,
  secret,
} from "./pool-fixture.ts";

const noCancel: Cancellation = {
  request: () => Effect.undefined,
  timeout: Duration.seconds(1),
};

/** Collects unhandled rejections while `effect` runs and a few turns after. */
const unhandledDuring = Effect.fnUntraced(function* collectUnhandled<A, E>(
  effect: Effect.Effect<A, E>
) {
  const seen: string[] = [];

  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Node passes whatever was rejected.
  const listener = (reason: unknown) => {
    seen.push(reason instanceof Error ? reason.message : String(reason));
  };

  const exit = yield* Effect.acquireUseRelease(
    Effect.sync(() => process.prependListener("unhandledRejection", listener)),
    () =>
      Effect.exit(effect).pipe(
        // Node reports unhandled rejections after the microtask queue drains.
        Effect.tap(() => Effect.repeat(eventLoopTurn, { times: 4 }))
      ),
    () =>
      Effect.sync(() => {
        process.removeListener("unhandledRejection", listener);
      })
  );

  return { exit, seen };
});

const rejectSoon = Effect.andThen(eventLoopTurn, Effect.failSync(adbcError));

const cancelFixture = Effect.gen(function* cancelFixture() {
  const fake = fakeDriver({ seamCancel: "connection" });

  const native = yield* Effect.acquireRelease(
    Effect.promise(() => fake.database.connect()),
    (connection) => Effect.promise(() => connection.close())
  );

  const canceller = yield* Canceller.make(undefined, Duration.seconds(5), {});

  return { canceller, fake, native };
});

describe("native releases", () => {
  it.effect("continues native shutdown after a release interrupts it", () =>
    Effect.gen(function* interruptedShutdown() {
      const state = initialState(noCancel, {});
      const released: string[] = [];

      yield* Scope.addFinalizer(
        state.handles,
        release(state, {
          operation: SnowflakeOperation.StatementClose,
          options: {},
          run: () => {
            released.push("statement");
            Fiber.getCurrent()?.interruptUnsafe();

            return Promise.resolve();
          },
        })
      );

      const closing = yield* Effect.forkChild(
        shutdown(state, {
          operation: SnowflakeOperation.ConnectionClose,
          options: {},
          run: () => {
            released.push("connection");

            return Promise.resolve();
          },
        })
      );

      expect(Exit.hasInterrupts(yield* Fiber.await(closing))).toBe(true);
      expect(released).toEqual(["statement", "connection"]);
    })
  );

  // A scheduler yield between "nothing in flight" and starting the release
  // let a second release start on the same connection (budgets 3 to 5 did).
  // Budgets below 3 stall the test runtime itself.
  for (const ops of [3, 4, 5, 6, 8, 16]) {
    it.effect(`runs one release at a time (MaxOpsBeforeYield ${ops})`, () =>
      Effect.gen(function* oneAtATime() {
        const state = initialState(noCancel, {});
        const activity = { active: 0, max: 0, runs: 0 };
        const runDriver = yield* FiberSet.makeRuntimePromise();

        const close = Effect.acquireUseRelease(
          Effect.sync(() => {
            activity.active += 1;
            activity.runs += 1;
            activity.max = Math.max(activity.max, activity.active);
          }),
          () => eventLoopTurn,
          () =>
            Effect.sync(() => {
              activity.active -= 1;
            })
        );

        const cleanup = (): Cleanup => ({
          operation: SnowflakeOperation.StatementClose,
          options: {},
          run: () => runDriver(close),
        });

        yield* Effect.all(
          [release(state, cleanup()), release(state, cleanup())],
          { concurrency: "unbounded", discard: true }
        ).pipe(Effect.provideService(MaxOpsBeforeYield, ops));

        yield* state.releasesIdle.await;

        expect(activity).toEqual({ active: 0, max: 1, runs: 2 });
      })
    );
  }
});

describe("native calls", () => {
  it.effect(
    "restores rejection listeners when interrupted at registration",
    () =>
      Effect.gen(function* interruptRegistration() {
        const original = process.rawListeners("unhandledRejection");
        const scheduler = new MixedScheduler();
        let registering = true;
        scheduler.shouldYield = () =>
          registering &&
          process.listenerCount("unhandledRejection") > original.length;

        const collector = yield* unhandledDuring(Effect.never).pipe(
          Effect.provideService(Scheduler, scheduler),
          Effect.forkChild({ startImmediately: true })
        );

        registering = false;
        expect(process.listenerCount("unhandledRejection")).toBe(
          original.length + 1
        );
        yield* Fiber.interrupt(collector);
        expect(process.rawListeners("unhandledRejection")).toEqual(original);
      })
  );

  it.effect(
    "announces a driver milestone after registration and before settlement",
    () =>
      Effect.gen(function* registeredBeforeMilestone() {
        const fake = fakeDriver();
        const state = initialState(noCancel, {});
        const key = SnowflakeOperation.DatabaseClose;

        const call = yield* Effect.forkChild(
          callNative(state, key, () => fake.database.close(), {}),
          { startImmediately: true }
        );

        expect(fake.events).toEqual([key]);
        expect(fake.started(key)).toBe(false);
        yield* fake.reached(key);
        expect(state.inFlight).toBeDefined();
        yield* Fiber.join(call);
        expect(fake.databaseCloses).toBe(1);
        expect(state.inFlight).toBeUndefined();
      })
  );

  it.effect("does not invoke a seam cancel after the native call settles", () =>
    Effect.gen(function* settledBeforeCancel() {
      const requested = yield* Deferred.make<CancelTarget>();

      const state = initialState(
        {
          ...noCancel,
          request: (target) =>
            Effect.andThen(
              Deferred.succeed(requested, target),
              Effect.undefined
            ),
        },
        {}
      );

      const result = yield* Deferred.make<string>();
      const runDriver = yield* FiberSet.makeRuntimePromise();
      let sent = false;

      const caller = yield* Effect.forkChild(
        callNative(
          state,
          SnowflakeOperation.Query,
          () => runDriver(Deferred.await(result)),
          {},
          {
            cancel: () => {
              sent = true;

              return Promise.resolve();
            },
          }
        ),
        { startImmediately: true }
      );

      const interrupting = yield* Effect.forkChild(Fiber.interrupt(caller));
      const { cancel, settled } = yield* Deferred.await(requested);

      yield* Deferred.succeed(result, "done");
      yield* Deferred.await(settled);
      assert(cancel !== undefined);
      yield* cancel(() => {
        sent = true;
      });
      yield* Fiber.join(interrupting);

      expect(sent).toBe(false);
    })
  );

  it.effect.each(["acknowledged", "rejected"])(
    "blocks connection reuse during registration of a native cancel (%s)",
    (outcome) =>
      Effect.gen(function* reuseDuringRegistration() {
        const { canceller, fake, native } = yield* cancelFixture;

        const publish = yield* Deferred.make<true>();

        const state = initialState(
          {
            ...canceller,
            // The worker is admitted but its completion handle has not returned to requestCancel.
            request: (target) =>
              canceller
                .request(target)
                .pipe(Effect.tap(() => Deferred.await(publish))),
          },
          {}
        );

        state.cancel = native.cancel;
        const original = fake.hold("commit");
        const cancel = fake.hold("cancel");

        const first = yield* Effect.forkChild(
          callNative(
            state,
            SnowflakeOperation.TransactionCommit,
            () => native.commit(),
            {}
          )
        );

        yield* original.entered;
        const { inFlight } = state;
        assert(inFlight !== undefined);
        const interrupt = yield* Effect.forkChild(Fiber.interrupt(first));
        yield* cancel.entered;
        yield* original.release;
        yield* Deferred.await(inFlight.settled);

        const next = yield* Effect.forkChild(
          callNative(
            state,
            SnowflakeOperation.TransactionRollback,
            () => native.rollback(),
            {}
          ),
          { startImmediately: true }
        );

        const beforePublish = [...fake.events];
        yield* Deferred.succeed(publish, true);
        yield* Fiber.join(interrupt);
        const beforeSettlement = [...fake.events];

        if (outcome === "rejected") {
          fake.fail("cancel", adbcError());
        }

        yield* cancel.release;
        const exit = yield* Fiber.await(next);

        expect(beforePublish).toEqual(["connect", "1:commit", "cancel"]);
        expect(beforeSettlement).toEqual(beforePublish);
        expect(Exit.hasInterrupts(yield* Fiber.await(first))).toBe(true);

        if (outcome === "acknowledged") {
          expect(Exit.isSuccess(exit)).toBe(true);
          expect(fake.events.slice(3)).toEqual(["1:cancel", "1:rollback"]);
        } else {
          expect(
            Exit.isFailure(exit) && Cause.squash(exit.cause)
          ).toMatchObject({
            reason: { operation: SnowflakeOperation.Closed },
          });
          expect(state.status).toBe("retired");
          expect(fake.events).not.toContain("1:rollback");
        }
      })
  );

  for (const method of ["rollback", "setAutoCommit"] as const) {
    it.effect.each(["acknowledged", "rejected", "waiter interrupted"])(
      `rechecks cancellation immediately before ${method} dispatch (%s)`,
      (outcome) =>
        Effect.gen(function* canceledAfterReady() {
          const { canceller, fake, native } = yield* cancelFixture;
          const state = initialState(canceller, {});
          state.cancel = native.cancel;
          const scheduler = new MixedScheduler("async", () => constVoid);

          const event =
            method === "rollback" ? "1:rollback" : "1:autocommit:true";

          const second = (
            method === "rollback"
              ? callNative(
                  state,
                  SnowflakeOperation.TransactionRollback,
                  () => native.rollback(),
                  {}
                )
              : callNativeSync(
                  state,
                  SnowflakeOperation.TransactionAutoCommit,
                  () => native.setAutoCommit(true),
                  {}
                )
          ).pipe(
            Effect.provideService(Scheduler, scheduler),
            Effect.forkChild({ startImmediately: true })
          );

          // Measure the last scheduler step before driver entry, independently of Effect's op count.
          let steps = 0;
          scheduler.shouldYield = () => {
            if (!fake.events.includes(event)) {
              steps += 1;
            }

            return false;
          };

          yield* Fiber.join(yield* second);
          expect(fake.events.at(-1)).toBe(event);
          expect(steps).toBeGreaterThan(0);
          const from = fake.events.length;

          const original = fake.hold("commit");
          const cancel = fake.hold("cancel");

          const first = yield* Effect.forkChild(
            callNative(
              state,
              SnowflakeOperation.TransactionCommit,
              () => native.commit(),
              {}
            )
          );

          yield* original.entered;
          scheduler.shouldYield = () => {
            steps -= 1;

            return steps === 0;
          };

          const paused = yield* second;
          const interrupt = yield* Effect.forkChild(Fiber.interrupt(first));
          yield* cancel.entered;
          yield* original.release;
          yield* Fiber.join(interrupt);
          expect(state.inFlight).toBeUndefined();
          expect(steps).toBe(0);
          paused.currentDispatcher.flush();
          const beforeAck = fake.events.slice(from);
          expect(paused.pollUnsafe()).toBeUndefined();

          if (outcome === "waiter interrupted") {
            yield* Fiber.interrupt(paused);
          }

          if (outcome === "rejected") {
            fake.fail("cancel", adbcError());
          }

          yield* cancel.release;
          const exit = yield* Fiber.await(paused);

          expect(beforeAck).toEqual(["1:commit", "cancel"]);

          if (outcome === "acknowledged") {
            expect(Exit.isSuccess(exit)).toBe(true);
            expect(fake.events.slice(from)).toEqual([
              ...beforeAck,
              "1:cancel",
              event,
            ]);
          } else if (outcome === "rejected") {
            expect(
              Exit.isFailure(exit) && Cause.squash(exit.cause)
            ).toMatchObject({
              reason: { operation: SnowflakeOperation.Closed },
            });
            expect(fake.events.slice(from)).toEqual(beforeAck);
            expect(state.status).toBe("retired");
          } else {
            expect(Exit.hasInterrupts(exit)).toBe(true);
            expect(fake.events.slice(from)).not.toContain(event);
          }
        })
    );
  }

  it.effect("classifies a synchronous driver throw and clears ownership", () =>
    Effect.gen(function* synchronousThrow() {
      const state = initialState(noCancel, {});

      const failure = yield* Effect.flip(
        callNative(
          state,
          SnowflakeOperation.Query,
          (): Promise<never> => {
            throw new Error(secret);
          },
          {}
        )
      );

      expect(failure.reason.operation).toBe(SnowflakeOperation.Query);
      expect(failure.reason.message).not.toContain(secret);
      expect(state.inFlight).toBeUndefined();
      expect(state.status).toBe("quarantined");
    })
  );

  it.effect(
    "handles a rejection when the caller is interrupted before it starts waiting",
    () =>
      Effect.gen(function* interruptedBeforeWait() {
        const state = initialState(noCancel, {});
        const runDriver = yield* FiberSet.makeRuntimePromise();

        const { exit, seen } = yield* unhandledDuring(
          callNative(
            state,
            SnowflakeOperation.Query,
            () => {
              // The interrupt lands while the call starts (uninterruptibly), so
              // the fiber is interrupted as soon as it would start waiting.
              Fiber.getCurrent()?.interruptUnsafe();

              return runDriver(rejectSoon);
            },
            {}
          ).pipe(Effect.forkChild, Effect.flatMap(Fiber.await))
        );

        expect(Exit.isSuccess(exit) && Exit.hasInterrupts(exit.value)).toBe(
          true
        );
        expect(state.inFlight).toBeUndefined();
        expect(seen).toEqual([]);
      })
  );

  it.effect(
    "handles a rejection when the connection closes before the caller waits",
    () =>
      Effect.gen(function* closedBeforeWait() {
        const state = initialState(noCancel, {});
        const runDriver = yield* FiberSet.makeRuntimePromise();
        const rejection = yield* Deferred.make<never, Error>();

        const { exit, seen } = yield* unhandledDuring(
          Effect.gen(function* closeBeforeRejection() {
            const failure = yield* Effect.flip(
              callNative(
                state,
                SnowflakeOperation.Query,
                () => {
                  state.closing.openUnsafe();

                  return runDriver(Deferred.await(rejection));
                },
                {}
              )
            );

            expect(failure.reason.operation).toBe(SnowflakeOperation.Closed);
            expect(state.inFlight).toBeDefined();
            yield* Deferred.fail(rejection, new Error(secret));
          })
        );

        expect(Exit.isSuccess(exit)).toBe(true);
        expect(state.inFlight).toBeUndefined();
        expect(seen).toEqual([]);
      })
  );
});

describe("results that arrive for nobody", () => {
  it.effect(
    "releases a result interrupted before the caller starts waiting",
    () =>
      Effect.gen(function* interruptedBeforeRegistration() {
        const state = initialState({ ...noCancel, timeout: Duration.zero }, {});
        const result = yield* Deferred.make<string>();
        const runDriver = yield* FiberSet.makeRuntimePromise();
        const released: string[] = [];

        const acquiring = yield* Effect.forkChild(
          callNative(
            state,
            SnowflakeOperation.Query,
            () => {
              Fiber.getCurrent()?.interruptUnsafe();

              return runDriver(Deferred.await(result));
            },
            {},
            {
              orphan: {
                operation: SnowflakeOperation.ReaderClose,
                run: (reader) => {
                  released.push(reader);

                  return Promise.resolve();
                },
              },
            }
          )
        );

        expect(Exit.hasInterrupts(yield* Fiber.await(acquiring))).toBe(true);
        expect(state.releasesIdle.isOpen()).toBe(false);
        expect(released).toEqual([]);
        yield* Deferred.succeed(result, "reader");
        yield* state.releasesIdle.await;
        expect(state.inFlight).toBeUndefined();
        expect(state.releasesIdle.isOpen()).toBe(true);
        expect(released).toEqual(["reader"]);
      })
  );

  // The window between the native promise settling (in-flight latch cleared)
  // and the value reaching its caller. Only fibers awaiting the latch run in
  // it; this one starts the connection's shutdown there, which fails the
  // caller with `closed` and finds nothing in flight.
  it.effect(
    "releases a result whose caller shutdown detached after it settled",
    () =>
      Effect.gen(function* settledThenDetached() {
        const state = initialState(noCancel, {});
        const releases: string[] = [];
        const delivered: string[] = [];
        // Shutdown must own the reader even if the signalled caller cannot run yet.
        const scheduler = new MixedScheduler();
        scheduler.shouldYield = () =>
          state.closed && !releases.includes("finish connection");
        const runDriver = yield* FiberSet.makeRuntimePromise();
        // Resolve the driver's Promise directly to exercise settlement before caller delivery.
        const value = Promise.withResolvers<string>();

        const close = (name: string) =>
          runDriver(
            Effect.gen(function* closeHandle() {
              releases.push(`start ${name}`);
              yield* eventLoopTurn;
              releases.push(`finish ${name}`);
            })
          );

        yield* Scope.addFinalizer(
          state.handles,
          release(state, {
            operation: SnowflakeOperation.StatementClose,
            options: {},
            run: () => close("statement"),
          })
        );

        const caller = yield* Effect.forkChild(
          Effect.flip(
            callNative(
              state,
              SnowflakeOperation.Query,
              () => value.promise,
              {},
              {
                onDeliver: (reader) => {
                  delivered.push(reader);
                },
                orphan: {
                  operation: SnowflakeOperation.ReaderClose,
                  run: close,
                },
              }
            )
          ).pipe(Effect.provideService(Scheduler, scheduler)),
          { startImmediately: true }
        );

        const { inFlight } = state;
        assert(inFlight !== undefined);

        const closing = yield* Effect.forkChild(
          Effect.andThen(
            Deferred.await(inFlight.settled),
            shutdown(state, {
              operation: SnowflakeOperation.ConnectionClose,
              options: {},
              run: () => close("connection"),
            })
          ),
          { startImmediately: true }
        );

        value.resolve("reader");
        const failure = yield* Fiber.join(caller);
        yield* Fiber.join(closing);

        expect(failure.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(delivered).toEqual([]);
        expect(releases).toEqual([
          "start reader",
          "finish reader",
          "start statement",
          "finish statement",
          "start connection",
          "finish connection",
        ]);
      })
  );
});
