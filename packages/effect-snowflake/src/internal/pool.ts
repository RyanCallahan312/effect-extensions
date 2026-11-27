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
import { Effect, Exit, Pool, Scope } from "effect";
import type { SqlError } from "effect/sql/SqlError";

import { AdbcDriver } from "../adbc-driver.ts";
import type { Database } from "../adbc-driver.ts";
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
  /** Connections currently open, leased or idle. */
  readonly connections: ReadonlySet<PooledConnection.PooledConnection>;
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
 *    and the control connection closes; then the database.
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

  const database = yield* Effect.acquireRelease(
    Effect.mapError(driver.open(native), (error) => openFailure(error, config)),
    (resource) => closeDatabase(resource, config)
  );

  // Closed after the pool and before the database.
  const canceller = yield* Canceller.make(database, config.cancelTimeout, {
    exposeRawCause: config.exposeRawCause,
  });

  yield* Effect.addFinalizer(() => canceller.close);

  if (config.warmUpControlConnection) {
    // Interrupted (before the canceller closes) if still opening at shutdown.
    yield* Effect.forkScoped(canceller.warmUp);
  }

  yield* Canceller.warnIfThreadpoolSmall(config.maxConnections);

  const connections = new Set<PooledConnection.PooledConnection>();

  // Registered first, so a connection leaves the set after its native close.
  const connect = Effect.gen(function* connect() {
    const opened: PooledConnection.PooledConnection[] = [];

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        for (const connection of opened) {
          connections.delete(connection);
        }
      })
    );

    const connection = yield* PooledConnection.make(
      database,
      config,
      canceller
    );

    opened.push(connection);
    connections.add(connection);

    return connection;
  });

  const pool = yield* Pool.makeWithTTL({
    acquire: connect,
    max: config.maxConnections,
    min: config.minConnections,
    timeToLive: config.connectionTTL,
    timeToLiveStrategy: "creation",
  });

  let open = true;

  // The scope of every lease handed out and not yet returned.
  const leases = new Set<Scope.Closeable>();

  // Runs before the pool shuts down: new leases fail instead of interrupting,
  // and no lease holder can keep the pool's shutdown waiting.
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* closeConnections() {
      open = false;

      yield* Effect.forEach(
        [...connections],
        (connection) => connection.close,
        {
          concurrency: "unbounded",
          discard: true,
        }
      );

      for (const lease of leases) {
        yield* Scope.close(lease, Exit.void);
      }
    })
  );

  // A connection retired during its lease (failed COMMIT and rollback, failed
  // autocommit restore, abandoned call, a cancel that may still land) may
  // hold an open transaction and its locks: close it when the lease ends,
  // not when a later lease draws it. Invalidating an idle item closes it
  // before the pool opens a replacement, so `maxConnections` holds.
  const invalidateIfRetired = (leased: Leased) =>
    Effect.suspend(() => {
      const { current } = leased;

      return current !== undefined && current.state.status === "retired" && open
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
    const parent = yield* Effect.scope;

    for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
      if (!open) {
        return yield* driverError(SnowflakeOperation.Closed, "unknown");
      }

      // Each attempt leases into its own scope, so a rejected connection is
      // released (and closed) before the next attempt opens a replacement.
      const scope = yield* Scope.fork(parent);
      const leased: Leased = { current: undefined };

      // Registered first, so it runs after the pool took the connection back.
      yield* Scope.addFinalizer(scope, invalidateIfRetired(leased));

      const { connection, reusable } = yield* leaseOnce(leased).pipe(
        Scope.provide(scope),
        Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause)))
      );

      if (reusable && open) {
        leases.add(scope);
        yield* Scope.addFinalizer(
          scope,
          Effect.sync(() => leases.delete(scope))
        );

        return connection;
      }

      // Rejected connections are retired; releasing invalidates and closes it.
      yield* Scope.close(scope, Exit.void);
      yield* Effect.yieldNow;
    }

    return yield* driverError(SnowflakeOperation.PoolAcquire, "connection");
  });

  // As PgPool: the attempt runs in a child scope, so a timeout or failure
  // gives back any lease it already took instead of leaving it to the caller.
  const acquire = Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* leaseWithTimeout() {
      const scope = yield* Scope.fork(yield* Effect.scope);

      return yield* checkout.pipe(
        Scope.provide(scope),
        Effect.timeoutOrElse({
          duration: config.acquireTimeout,
          orElse: () =>
            Effect.fail(
              driverError(SnowflakeOperation.PoolAcquire, "connection")
            ),
        }),
        restore,
        Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause)))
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
    connections,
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
  Effect.gen(function* makeInOwnScope() {
    const owned = yield* Scope.fork(yield* Effect.scope, "sequential");

    return yield* Scope.provide(makeOwned(options), owned);
  });
