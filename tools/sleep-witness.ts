import type { Duration } from "effect";
import { Clock, Effect, Fiber, Queue } from "effect";
import { TestClock } from "effect/testing";

// Why: Fork immediately so the virtual timer is registered before its caller can advance time.
export const sleepWitness = Effect.fn("Testing.sleepWitness")(
  function* sleepWitness(matches: (duration: Duration.Duration) => boolean) {
    const clock = yield* TestClock.testClockWith(Effect.succeed);

    const armed = yield* Effect.acquireRelease(
      Queue.unbounded<Duration.Duration>(),
      Queue.shutdown
    );

    const observed: Clock.Clock = {
      ...clock,
      sleep: (duration) =>
        matches(duration)
          ? Effect.acquireUseRelease(
              Effect.forkChild(clock.sleep(duration), {
                startImmediately: true,
              }),
              (sleeper) =>
                Queue.offer(armed, duration).pipe(
                  Effect.andThen(Fiber.join(sleeper))
                ),
              Fiber.interrupt
            )
          : clock.sleep(duration),
    };

    const next = Queue.take(armed).pipe(
      Effect.timeout("3 seconds"),
      TestClock.withLive
    );

    return {
      next,
      advance: next.pipe(Effect.flatMap(TestClock.adjust)),
      clock: observed,
      provide: <A, E, R>(effect: Effect.Effect<A, E, R>) =>
        Effect.provideService(effect, Clock.Clock, observed),
    };
  }
);
