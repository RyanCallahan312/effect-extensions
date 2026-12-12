import assert from "node:assert/strict";
import { test } from "node:test";

import { Context, Deferred, Effect, Exit, Fiber, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";

import { makeSessionReservation } from "../src/internal/session-reservation.ts";
import { SessionError } from "../src/session.ts";

const unavailable = () =>
  new SessionError({
    kind: "protocol",
    message: "Session unavailable",
    operation: "query",
  });

const transaction = Context.Service<boolean>("test/reservation/transaction");
const immediately = { startImmediately: true };

test("reservation serializes owned fibers and drains before admitting ordinary work", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyDrain() {
      const { reservation, run } = yield* makeSessionReservation(unavailable);
      const scope = yield* Scope.make("parallel");
      const lease = yield* Scope.provide(reservation, scope);
      const finish = yield* Deferred.make<boolean>();
      const trace: string[] = [];
      const add = (value: string) => Effect.sync(() => trace.push(value));

      const first = yield* Effect.forkChild(
        lease.provide(
          run(Effect.andThen(add("first"), Deferred.await(finish)))
        ),
        immediately
      );

      const second = yield* Effect.forkChild(
        Effect.exit(lease.provide(run(add("second")))),
        immediately
      );

      const outside = yield* Effect.forkChild(run(add("outside")), immediately);

      const closing = yield* Effect.forkChild(
        Scope.close(scope, Exit.void),
        immediately
      );

      assert.deepEqual(trace, ["first"]);

      yield* Deferred.succeed(finish, true);
      yield* Fiber.join(first);
      assert.ok(Exit.isFailure(yield* Fiber.join(second)));
      yield* Fiber.join(closing);
      yield* Fiber.join(outside);
      assert.deepEqual(trace, ["first", "outside"]);
    }).pipe(Effect.timeout("2 seconds"))
  );
});

test("an interrupted reservation wait does not take the next available permit", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyInterruptibleWait() {
      const { reservation, run } = yield* makeSessionReservation(unavailable);
      const scope = yield* Scope.make();
      yield* Scope.provide(reservation, scope);

      const waiting = yield* Effect.forkChild(
        Effect.scoped(reservation),
        immediately
      );

      yield* Fiber.interrupt(waiting);
      yield* Scope.close(scope, Exit.void);

      const actual = yield* Effect.scoped(
        reservation.pipe(
          Effect.flatMap((lease) => lease.provide(run(Effect.succeed(42))))
        )
      );

      assert.equal(actual, 42);
    }).pipe(Effect.timeout("2 seconds"))
  );
});

test("guarded reservations require the inherited transaction key and escaped handles fail", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyAccess() {
      const { reservation, run } = yield* makeSessionReservation(unavailable);
      const scope = yield* Scope.make();
      const lease = yield* Scope.provide(reservation, scope);
      const ordinary = run(Effect.succeed(42));
      const guarded = lease.provide(ordinary, transaction);
      const guardedWithKey = Effect.provideService(guarded, transaction, true);
      let ordinaryRan = false;

      const withoutKey = yield* Effect.forkChild(
        lease.provide(
          run(
            Effect.sync(() => {
              ordinaryRan = true;
            })
          ),
          transaction
        ),
        immediately
      );

      assert.equal(ordinaryRan, false);

      assert.equal(yield* guardedWithKey, 42);
      assert.deepEqual(
        yield* Stream.runCollect(
          lease.provideStream(Stream.fromEffect(ordinary))
        ),
        [42]
      );

      yield* Scope.close(scope, Exit.void);
      yield* Fiber.join(withoutKey);
      assert.equal(ordinaryRan, true);
      assert.equal(yield* guarded, 42);
      assert.ok(Exit.isFailure(yield* Effect.exit(guardedWithKey)));
      assert.ok(Exit.isFailure(yield* Effect.exit(lease.provide(ordinary))));
      assert.ok(
        Exit.isFailure(
          yield* Effect.exit(
            Stream.runCollect(lease.provideStream(Stream.fromEffect(ordinary)))
          )
        )
      );
    }).pipe(Effect.timeout("2 seconds"))
  );
});

test(
  "sealing a transaction bounds permit drain and invalidates a stuck physical session",
  { timeout: 5000 },
  async () => {
    await Effect.runPromise(
      Effect.gen(function* verifyBoundedDrain() {
        const retired = yield* Deferred.make<boolean>();
        const blocked = yield* Deferred.make<boolean>();
        const release = yield* Deferred.make<boolean>();

        const gate = yield* makeSessionReservation(
          unavailable,
          Deferred.succeed(retired, true).pipe(Effect.asVoid)
        );

        const scope = yield* Scope.make();
        const lease = yield* Scope.provide(gate.reservation, scope);
        assert.ok(lease.beginTransaction);
        yield* lease.beginTransaction;

        const worker = yield* Effect.forkChild(
          lease.provide(
            gate.run(
              Deferred.succeed(blocked, true).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.uninterruptible
              )
            )
          )
        );

        yield* Deferred.await(blocked);

        const closing = yield* Effect.forkChild(
          lease.seal.pipe(Effect.uninterruptible)
        );

        yield* TestClock.adjust("9999 millis");
        assert.equal(yield* Deferred.isDone(retired), false);
        yield* TestClock.adjust("1 millis");
        assert.equal(yield* Deferred.isDone(retired), true);
        yield* Fiber.join(closing);
        yield* Scope.close(scope, Exit.void);
        assert.ok(Exit.isFailure(yield* Effect.exit(gate.run(Effect.void))));
        yield* Deferred.succeed(release, true);
        yield* Fiber.await(worker);
      }).pipe(Effect.provide(TestClock.layer()))
    );
  }
);

test("invalidating an owned session prevents both reserved and future access", async () => {
  await Effect.runPromise(
    Effect.gen(function* verifyInvalidation() {
      const { reservation, run } = yield* makeSessionReservation(unavailable);
      const other = yield* makeSessionReservation(unavailable);
      const scope = yield* Scope.make();
      const lease = yield* Scope.provide(reservation, scope);

      const waiting = yield* Effect.forkChild(
        Effect.exit(run(Effect.void)),
        immediately
      );

      yield* lease.invalidate;
      assert.ok(
        Exit.isFailure(yield* Effect.exit(lease.provide(run(Effect.void))))
      );
      yield* Scope.close(scope, Exit.void);
      assert.ok(Exit.isFailure(yield* Fiber.join(waiting)));
      assert.ok(Exit.isFailure(yield* Effect.exit(Effect.scoped(reservation))));
      assert.equal(
        yield* other.run(Effect.succeed("independent")),
        "independent"
      );
    }).pipe(Effect.timeout("2 seconds"))
  );
});
