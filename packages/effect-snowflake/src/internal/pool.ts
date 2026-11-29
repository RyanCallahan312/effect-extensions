/**
 * Connection pool over `effect/Pool`, used like mssql's (`Pool.makeWithTTL`,
 * creation TTL, a lease loop that re-checks each connection and
 * `Pool.invalidate`s rejects) with these additions:
 *
 * - Every lease is bounded by `acquireTimeout` (as `PgPool`): waiting for a
 *   permit, connecting, and revalidating. Expiry fails with a
 *   `ConnectionError` (operation `pool.acquire`); the lease and its permit are
 *   returned. The bound can be overrun by up to `cancelTimeout` (an
 *   interrupted handshake or revalidation waits for its native call) plus one
 *   native close (`Pool.invalidate` closes a rejected idle connection inline,
 *   which keeps `maxConnections` exact).
 * - `make` never fails because a handshake failed, and does not wait for the
 *   optional warm-up, which opens one connection in the background and logs a
 *   failure; the next lease connects again.
 * - A quarantined connection is revalidated before it is lent, after any
 *   cancel request for its session ended (see `cancellation.ts`). A retired
 *   one is invalidated, and closed, as soon as its lease ends (a retired
 *   connection may hold an open transaction and its locks), before the pool
 *   opens a replacement, so the pool never holds more than `maxConnections`
 *   native connections. (A connection retired with a native call still
 *   running is closed only once the call returns; until then it is open but
 *   outside the pool.)
 * - Shutdown is bounded (see {@link make}).
 */
import {
  Cause,
  Effect,
  Exit,
  Fiber,
  Latch,
  Pool,
  Predicate,
  Ref,
  Scope,
} from "effect";
import type { SqlError } from "effect/sql/SqlError";

import { AdbcDriver } from "../adbc-driver.ts";
import type { Connection, Database } from "../adbc-driver.ts";
import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakeClientConfig } from "../snowflake-client.ts";
import type { SnowflakeError } from "../snowflake-error.ts";
import * as Canceller from "./cancellation.ts";
import { resolvePoolConfig } from "./config.ts";
import type { ResolvedPoolConfig } from "./config.ts";
import { configuration } from "./configuration.ts";
import * as PooledConnection from "./pooled-connection.ts";
import { classifyError, driverError } from "./sql-error.ts";

/** The connection one lease attempt took, once it took one. */
interface Leased {
  current: PooledConnection.PooledConnection | undefined;
}

export interface SnowflakePool {
  /** A lease: the effect/sql `Acquirer` shape. The scope returns the connection. */
  readonly acquire: Effect.Effect<
    PooledConnection.PooledConnection,
    SqlError,
    Scope.Scope
  >;
  readonly config: ResolvedPoolConfig;
  readonly stats: Effect.Effect<Pool.Stats>;
}

const openFailure = (error: SnowflakeError, config: ResolvedPoolConfig) =>
  classifyError(
    error,
    error.operation === SnowflakeOperation.DriverLoad
      ? SnowflakeOperation.DriverLoad
      : SnowflakeOperation.DatabaseOpen,
    { exposeRawCause: config.exposeRawCause }
  );

const closeDatabase = (database: Database, config: ResolvedPoolConfig) =>
  Effect.tryPromise({
    catch: (cause) =>
      classifyError(cause, SnowflakeOperation.DatabaseClose, {
        exposeRawCause: config.exposeRawCause,
      }),
    try: () => database.close(),
  }).pipe(
    Effect.tapError((failure) =>
      Effect.logWarning("Snowflake database.close failed", failure)
    ),
    Effect.ignore
  );

// Both the pool and the canceller can stop waiting before a login or connection
// close completes. Count native children from the start of login, not from
// the point at which their Effect callers receive them.
const trackConnections = Effect.fnUntraced(function* trackNativeChildren(
  native: Database,
  config: ResolvedPoolConfig
) {
  const state = yield* Ref.make({ closing: false, pending: 0 });
  const drained = yield* Latch.make();
  const runNative = Effect.runPromiseWith(yield* Effect.context<never>());

  const settled = Ref.updateAndGet(state, ({ closing, pending }) => ({
    closing,
    pending: pending - 1,
  })).pipe(
    Effect.flatMap(({ closing, pending }) =>
      closing && pending === 0 ? drained.open : Effect.void
    )
  );

  // These Effects run at the driver's Promise boundary, independent of the
  // Effect waiting for the result. Only physical settlement releases a count.
  const connect = Effect.gen(function* connectNative() {
    const accepted = yield* Ref.modify(state, (current) =>
      current.closing
        ? [false, current]
        : [true, { closing: false, pending: current.pending + 1 }]
    );

    if (!accepted) {
      return yield* driverError(SnowflakeOperation.Closed, "unknown");
    }

    return yield* Effect.tryPromise(() => native.connect()).pipe(
      // Preserve the native failure for classification by the caller.
      Effect.mapError((error) => error.cause),
      Effect.map((connection): Connection => ({
        cancel: connection.cancel?.bind(connection),
        close: () =>
          runNative(
            Effect.tryPromise(() => connection.close()).pipe(
              Effect.mapError((error) => error.cause),
              // Keep database close best-effort if a child close fails.
              Effect.ensuring(settled)
            )
          ),
        commit: connection.commit.bind(connection),
        createStatement: connection.createStatement.bind(connection),
        rollback: connection.rollback.bind(connection),
        setAutoCommit: connection.setAutoCommit.bind(connection),
      })),
      Effect.onError(() => settled)
    );
  });

  const database: Database = {
    close: native.close.bind(native),
    connect: () => runNative(connect),
  };

  const release = closeDatabase(native, config);

  const close = Ref.updateAndGet(state, ({ pending }) => ({
    closing: true,
    pending,
  })).pipe(
    Effect.flatMap(({ pending }) =>
      pending === 0
        ? release
        : drained.await.pipe(
            Effect.andThen(release),
            Effect.forkDetach,
            Effect.asVoid
          )
    )
  );

  return { close, database };
});

/**
 * Open the native database and make the pool. Fails only for invalid options or
 * a driver/database that cannot load, never for a failed handshake.
 *
 * Closing the scope, in order:
 * 1. New leases fail with operation `closed`.
 * 2. Every open connection closes concurrently, without waiting for its
 *    lease: callers waiting on a native call fail with `closed`, a call in
 *    flight is cancelled and waited for at most `cancelTimeout`, open
 *    statements and readers (e.g. of a stream paused in its consumer) are
 *    released, then the connection is closed — in the background, once the
 *    call returns, if it did not return in time. Holders keep their fibers;
 *    their next call fails with `closed`.
 * 3. Outstanding leases are returned and the pool shuts down; a connection
 *    still opening is interrupted (bounded the same way).
 * 4. Cancel requests still running finish (each bounded by `cancelTimeout`)
 *    and the control connection closes. The database closes only after every
 *    native login and connection close settles, in the background if needed.
 *
 * Total: about two `cancelTimeout`s plus the native close calls.
 *
 * The order holds whatever the caller's scope does with its finalizers: the
 * pool owns a private sequential child scope, closed as one finalizer of the
 * caller's (a `parallel` caller scope would otherwise close the database
 * while sessions still use it).
 */
const makeOwned = Effect.fnUntraced(function* makePool(
  options: SnowflakeClientConfig
): Effect.fn.Return<SnowflakePool, SqlError, Scope.Scope | AdbcDriver> {
  const config = yield* resolvePoolConfig(options);
  const driver = yield* AdbcDriver;

  const native = yield* Effect.try({
    catch: () => driverError(SnowflakeOperation.Options, "unknown"),
    try: () => configuration(options),
  });

  const { database } = yield* Effect.acquireRelease(
    driver.open(native).pipe(
      Effect.mapError((error) => openFailure(error, config)),
      Effect.flatMap((resource) => trackConnections(resource, config))
    ),
    (resource) => resource.close
  );

  // Closed after the pool and before the database.
  const canceller = yield* Canceller.make(database, config.cancelTimeout, {
    exposeRawCause: config.exposeRawCause,
  });

  if (config.warmUpControlConnection) {
    // Interrupted (before the canceller closes) if still opening at shutdown.
    yield* Effect.forkScoped(canceller.warmUp);
  }

  yield* Canceller.warnIfThreadpoolSmall(config.maxConnections);

  const owner = yield* Effect.scope;
  // Reverse finalizer order: close all connections, release leases, then shut down Effect's pool.
  const poolOwner = yield* Scope.fork(owner);
  const leaseOwner = yield* Scope.fork(owner);
  const connectionOwner = yield* Scope.fork(owner, "parallel");

  const connect = Effect.gen(function* connect() {
    // Register first so eviction detaches this child only after the item's native close.
    const child = yield* Effect.acquireRelease(
      Scope.fork(connectionOwner),
      Scope.close
    );

    const connection = yield* PooledConnection.make(
      database,
      config,
      canceller
    );

    yield* Scope.addFinalizer(child, connection.close);

    return connection;
  });

  const pool = yield* Pool.makeWithTTL({
    acquire: connect,
    max: config.maxConnections,
    min: config.minConnections,
    timeToLive: config.connectionTTL,
    timeToLiveStrategy: "creation",
  }).pipe(Scope.provide(poolOwner));

  // Refuse new leases before any close starts.
  const admission = yield* Effect.acquireRelease(
    Latch.make(true),
    (gate) => gate.close
  );

  // A connection retired during its lease (failed COMMIT and rollback, failed
  // autocommit restore, abandoned call, a cancel that may still land) may
  // hold an open transaction and its locks: close it when the lease ends,
  // not when a later lease draws it. Invalidating an idle item closes it
  // before the pool opens a replacement, so `maxConnections` holds.
  const invalidateIfRetired = (leased: Leased) =>
    Effect.suspend(() => {
      const { current } = leased;

      return current !== undefined &&
        current.state.status === "retired" &&
        admission.isOpen()
        ? Pool.invalidate(pool, current)
        : Effect.void;
    });

  // Retirement can race with the pool lending the item, so the state is
  // checked on every lease (as mssql's `ended` latch). The item is recorded
  // as soon as the pool grants it, so a revalidation that retires it and is
  // then cut short (acquire timeout) still invalidates it when the attempt's
  // scope closes.
  const leaseOnce = (leased: Leased) =>
    Effect.gen(function* leaseAndRevalidate() {
      const connection = yield* Effect.uninterruptibleMask((restore) =>
        Effect.tap(restore(Pool.get(pool)), (granted) =>
          Effect.sync(() => {
            leased.current = granted;
          })
        )
      );

      const reusable = yield* connection.revalidate;

      return { connection, reusable };
    });

  // Enough to pass every connection the pool can hold, twice; the acquire
  // timeout bounds the loop in time as well.
  const maxAttempts = 2 * config.maxConnections + 2;

  const checkout = Effect.gen(function* checkout() {
    for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
      if (!admission.isOpen()) {
        return yield* driverError(SnowflakeOperation.Closed, "unknown");
      }

      // Borrower release detaches this child from the pool; shutdown closes any still attached.
      const scope = yield* Effect.acquireRelease(
        Scope.fork(leaseOwner),
        Scope.close
      );

      const leased: Leased = { current: undefined };

      // Registered first, so it runs after the pool took the connection back.
      yield* Scope.addFinalizer(scope, invalidateIfRetired(leased));

      const { connection, reusable } = yield* leaseOnce(leased).pipe(
        Scope.provide(scope),
        Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause)))
      );

      if (reusable && admission.isOpen()) {
        return connection;
      }

      // Rejected connections are retired; releasing invalidates and closes it.
      yield* Scope.close(scope, Exit.void);
      yield* Effect.yieldNow;
    }

    return yield* driverError(SnowflakeOperation.PoolAcquire, "connection");
  });

  const acquire = Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* leaseWithTimeout() {
      const lifetime = yield* Scope.fork(yield* Effect.scope, "sequential");
      // Close in reverse order: interrupt and join validation before giving its item back.
      const resources = yield* Scope.fork(lifetime);

      const worker = yield* checkout.pipe(
        Scope.provide(resources),
        Effect.timeoutOrElse({
          duration: config.acquireTimeout,
          orElse: () =>
            Effect.fail(
              driverError(SnowflakeOperation.PoolAcquire, "connection")
            ),
        }),
        Effect.forkIn(lifetime)
      );

      return yield* restore(Fiber.await(worker)).pipe(
        Effect.flatMap((exit) => {
          if (Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause)) {
            return exit;
          }

          return Predicate.isTagged(lifetime.state, "Closed") ||
            (Exit.isSuccess(exit) && !admission.isOpen())
            ? Effect.fail(driverError(SnowflakeOperation.Closed, "unknown"))
            : exit;
        }),
        Effect.onError((cause) => Scope.close(lifetime, Exit.failCause(cause)))
      );
    })
  );

  // In the background, so a hung handshake cannot hold up `make` (it would
  // for `acquireTimeout` plus `cancelTimeout`). Interrupted at shutdown.
  if (config.warmUp) {
    yield* Effect.scoped(acquire).pipe(
      Effect.asVoid,
      Effect.tapError((error) =>
        Effect.logWarning(
          "Snowflake pool warm-up failed; connecting on demand",
          error
        )
      ),
      Effect.ignore,
      Effect.forkScoped
    );
  }

  return {
    acquire,
    config,
    stats: Pool.stats(pool),
  } satisfies SnowflakePool;
});

/**
 * Open the native database and make the pool, in a private sequential scope
 * forked from the caller's (see {@link makeOwned} for the shutdown order).
 */
export const make = (
  options: SnowflakeClientConfig
): Effect.Effect<SnowflakePool, SqlError, Scope.Scope | AdbcDriver> =>
  Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* makeInOwnScope() {
      const owned = yield* Scope.fork(yield* Effect.scope, "sequential");

      return yield* restore(Scope.provide(makeOwned(options), owned)).pipe(
        Effect.onError((cause) => Scope.close(owned, Exit.failCause(cause)))
      );
    })
  );
