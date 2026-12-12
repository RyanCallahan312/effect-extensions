import {
  Clock,
  Config,
  Context,
  Deferred,
  Duration,
  Effect,
  Exit,
  Layer,
  Option,
  Pool,
  Predicate,
  Scope,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";

import type { SnowflakeInsert } from "./insert.ts";
import { sessionArrowIpc } from "./internal/session-ipc.ts";
import { queryMethod, withCheckedId } from "./internal/session-query-status.ts";
import { SessionRenewalObserver } from "./internal/session-renewal-observer.ts";
import {
  CloseSession,
  ReserveSession,
  SessionNaming,
  SessionReusable,
  SessionTransactionControl,
} from "./internal/session-reservation.ts";
import type { SessionReservation } from "./internal/session-reservation.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- Each Pool item owns its physical session's scope.
import {
  connectorInsertMode,
  ConnectorSession,
  SessionError,
  validateConnectorSessionConfig,
} from "./session.ts";
import type {
  ConnectorInsertOptions,
  ConnectorSessionConfig,
  ConnectorSessionService,
} from "./session.ts";

export interface SessionPoolOptions {
  /** Minimum live sessions. Defaults to zero for lazy login. */
  readonly minConnections?: number;
  /** Maximum simultaneous checked-out sessions. Defaults to four. */
  readonly maxConnections?: number;
  /** Idle lifetime above the minimum, at least one millisecond. Defaults to ten minutes. */
  readonly idleTimeToLive?: Duration.Input;
  /**
   * Maximum reuse age measured from successful login. An active lease can
   * finish, and an expired idle session is retired before reuse. Defaults to
   * no age limit.
   */
  readonly maxLifetime?: Duration.Input;
  /**
   * Deadline for a fresh checkout, including queueing and time waiting for login.
   * Defaults to no checkout deadline. Pool-owned login remains subject to its
   * own connectTimeout and can finish after the individual caller stops waiting.
   */
  readonly acquireTimeout?: Duration.Input;
  /**
   * Maximum extra checkout requests beyond maxConnections outstanding at once.
   * Zero admits work up to maxConnections only. Defaults to an unbounded queue.
   */
  readonly maxWaiting?: number;
}

export interface SessionPoolStats {
  /** Logged-in sessions currently held by the pool. */
  readonly open: number;
  readonly idle: number;
  /** Sessions checked out or assigned to a caller. */
  readonly borrowed: number;
  /** Outstanding requests for a checkout, including requests waiting for login. */
  readonly waiting: number;
  /** Cumulative invalidations on return. Excludes idle expiry. */
  readonly retired: number;
  /** Cumulative successful session token renewals. */
  readonly renewals: number;
  /** Cumulative failed session token renewals. */
  readonly renewalFailures: number;
}

export interface SessionPoolReadyOptions {
  /** Maximum time to obtain one usable lease. Defaults to five seconds. */
  readonly timeout?: Duration.Input;
}

interface PoolItem {
  readonly session: Required<ConnectorSessionService>;
  readonly expiresAt: bigint | undefined;
  retired: boolean;
}

interface Pin {
  readonly session: PoolItem["session"];
  readonly lease: SessionReservation;
  readonly transaction?: Context.Service<unknown, unknown> | undefined;
}

const PoolPins = Context.Service<ReadonlyMap<object, Pin>>(
  "@rc312/snowflake/ConnectorSession/PoolPins"
);

const poolError = (message: string) =>
  new SessionError({ kind: "protocol", message, operation: "reserve" });

const acquireTimeoutError = () =>
  new SessionError({
    kind: "transport",
    message: "Snowflake session pool acquisition timed out",
    operation: "reserve",
    timedOut: true,
  });

const invalidPoolSettings = () =>
  new SessionError({
    kind: "configuration",
    message:
      "Snowflake pool requires valid integer connection and queue bounds and finite durations of at least one millisecond",
    operation: "configure",
  });

const isOptionsObject = (
  value: SessionPoolOptions | SessionPoolReadyOptions
): boolean => Predicate.isObject(value) && !Array.isArray(value);

const closedError = () => poolError("Snowflake session pool is closed");

const notAPool = () =>
  poolError("Snowflake connector service is not a session pool");

interface PoolOperations {
  readonly stats: Effect.Effect<SessionPoolStats>;
  readonly ready: (
    options?: SessionPoolReadyOptions
  ) => Effect.Effect<void, SessionError>;
}

const operations = new WeakMap<ConnectorSessionService, PoolOperations>();

/** Read a snapshot without borrowing a session. Snapshots remain available after close. */
export const stats = (session: ConnectorSessionService) =>
  operations.get(session)?.stats ?? Effect.fail(notAPool());

/** Borrow and immediately return one usable session without issuing SQL. */
export const ready = (
  session: ConnectorSessionService,
  options?: SessionPoolReadyOptions
) => operations.get(session)?.ready(options) ?? Effect.fail(notAPool());

const positiveDuration = (duration: Duration.Duration) =>
  Number.isFinite(Duration.toMillis(duration)) &&
  Duration.toMillis(duration) >= 1;

const optionalDuration = (input: Duration.Input | undefined) =>
  input === undefined
    ? undefined
    : Option.getOrNull(
        Option.filter(Duration.fromInput(input), positiveDuration)
      );

const poolSettings = (options: SessionPoolOptions) => {
  if (!isOptionsObject(options)) {
    return Effect.fail(invalidPoolSettings());
  }

  const min = options.minConnections === undefined ? 0 : options.minConnections;
  const max = options.maxConnections === undefined ? 4 : options.maxConnections;
  const { maxWaiting } = options;

  const lifetime = optionalDuration(options.maxLifetime);
  const timeout = optionalDuration(options.acquireTimeout);

  const ttl =
    options.idleTimeToLive === undefined
      ? Duration.minutes(10)
      : Option.getOrUndefined(Duration.fromInput(options.idleTimeToLive));

  if (
    Number.isSafeInteger(min) &&
    Number.isSafeInteger(max) &&
    min >= 0 &&
    max > 0 &&
    min <= max &&
    ttl !== undefined &&
    positiveDuration(ttl) &&
    lifetime !== null &&
    timeout !== null &&
    (maxWaiting === undefined ||
      (Number.isSafeInteger(maxWaiting) && maxWaiting >= 0))
  ) {
    return Effect.succeed({ lifetime, max, maxWaiting, min, timeout, ttl });
  }

  return Effect.fail(invalidPoolSettings());
};

/** Create a scoped pooled connector service. */
export const make = Effect.fnUntraced(function* makePool(
  config: ConnectorSessionConfig,
  options: SessionPoolOptions = {}
) {
  const {
    lifetime: maxAge,
    max,
    maxWaiting,
    min,
    timeout,
    ttl,
  } = yield* Effect.try({
    catch: invalidPoolSettings,
    try: () => poolSettings(options),
  }).pipe(Effect.flatten);

  const { acquire: openSession, naming } =
    yield* validateConnectorSessionConfig(config);

  let renewalFailures = 0;
  let renewals = 0;
  const clock = yield* Clock.Clock;

  const login = openSession.pipe(
    Effect.provideService(SessionRenewalObserver, (outcome) => {
      if (outcome === "success") {
        renewals += 1;
      } else {
        renewalFailures += 1;
      }
    })
  );

  const lifetimeNanos =
    maxAge === undefined ? undefined : Duration.toNanosUnsafe(maxAge);

  const pool = yield* Pool.makeWithTTL({
    acquire: login.pipe(
      Effect.map((session): PoolItem => ({
        expiresAt:
          lifetimeNanos === undefined
            ? undefined
            : clock.monotonicTimeNanosUnsafe() + lifetimeNanos,
        retired: false,
        session,
      }))
    ),
    concurrency: 1,
    max,
    min,
    targetUtilization: 1,
    timeToLive: ttl,
    timeToLiveStrategy: "usage",
  });

  const reservations = new Set<Scope.Closeable>();
  const retirements = yield* Scope.make("parallel");
  const stopping = yield* Deferred.make<SessionError>();
  let closed = false;
  let admitted = 0;
  let waiting = 0;
  let retired = 0;
  const stop = Deferred.await(stopping).pipe(Effect.flatMap(Effect.fail));

  const getStats = Pool.stats(pool).pipe(
    Effect.map(({ idle, used }): SessionPoolStats => ({
      borrowed: used,
      idle,
      open: idle + used,
      renewalFailures,
      renewals,
      retired,
      waiting,
    }))
  );

  // The native pool waits for borrowers. Wake work before allowing it to drain.
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* stopBorrowers() {
      closed = true;
      yield* Deferred.succeed(stopping, closedError());
      yield* Effect.forEach(
        [...reservations],
        (scope) => Scope.close(scope, Exit.interrupt()),
        { concurrency: "unbounded", discard: true }
      );
    }).pipe(Effect.ensuring(Scope.close(retirements, Exit.void)))
  );

  const retire = (item: PoolItem) =>
    Effect.suspend(() => {
      item.retired = true;
      retired += 1;

      return item.session[CloseSession];
    });

  const expired = (item: PoolItem) =>
    item.expiresAt !== undefined &&
    clock.monotonicTimeNanosUnsafe() >= item.expiresAt;

  const returnSession = (item: PoolItem) =>
    item.session[SessionReusable].pipe(
      Effect.flatMap((reusable) =>
        reusable && !expired(item) ? Effect.void : retire(item)
      )
    );

  const freshCheckout = Effect.fnUntraced(function* freshCheckout(
    mayChangeSession: boolean
  ) {
    const owner = yield* Effect.scope;

    const attempt = Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* leaseOne() {
        const leaseScope = yield* Scope.make("sequential");

        const item = yield* restore(
          Scope.provide(Pool.get(pool), leaseScope)
        ).pipe(
          Effect.onExit((exit) =>
            Exit.isFailure(exit) ? Scope.close(leaseScope, exit) : Effect.void
          )
        );

        // A waiter can win the release/invalidation race. A retired item
        // can never escape checkout, even while its pool slot is visible.
        if (item.retired) {
          yield* Pool.invalidate(pool, item).pipe(
            Effect.ensuring(Scope.close(leaseScope, Exit.void))
          );

          return;
        }

        if (expired(item)) {
          // Hold the native lease until logout finishes, but leave retirement
          // with the pool so this waiter can time out while it runs.
          const retirement = yield* Scope.fork(retirements, "sequential");
          yield* Scope.addFinalizer(
            retirement,
            retire(item).pipe(
              Effect.ensuring(Pool.invalidate(pool, item)),
              Effect.ensuring(Scope.close(leaseScope, Exit.void))
            )
          );
          yield* Effect.forkIn(
            Scope.close(retirement, Exit.void),
            retirements,
            {
              uninterruptible: true,
            }
          );

          return;
        }

        if (mayChangeSession) {
          yield* Scope.addFinalizer(leaseScope, returnSession(item));
        }

        // Invalidation while still borrowed makes Effect provision a replacement
        // even with min=0 and no demand. Mark and close before release, then
        // invalidate once the lease no longer contributes to the pool target.
        yield* Scope.addFinalizerExit(owner, (exit) =>
          Scope.close(leaseScope, exit).pipe(
            Effect.ensuring(
              Effect.suspend(() =>
                item.retired ? Pool.invalidate(pool, item) : Effect.void
              )
            )
          )
        );

        return item.session;
      })
    );

    let session = yield* attempt;

    while (session === undefined) {
      session = yield* attempt;
    }

    return session;
  });

  const checkoutWithin = (
    deadline: Duration.Duration | undefined,
    mayChangeSession: boolean
  ) => {
    const acquire = freshCheckout(mayChangeSession);

    const clockedCheckout =
      deadline === undefined
        ? acquire
        : acquire.pipe(
            Effect.timeoutOrElse({
              duration: deadline,
              orElse: () => Effect.fail(acquireTimeoutError()),
            })
          );

    return Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* borrow() {
        if (closed) {
          return yield* closedError();
        }

        if (maxWaiting !== undefined && admitted - max >= maxWaiting) {
          return yield* new SessionError({
            kind: "capacity",
            message: "Snowflake session pool wait queue is full",
            operation: "reserve",
          });
        }

        admitted += 1;
        // Release admission after Pool.get returns the physical lease to the pool.
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            admitted -= 1;
          })
        );
        waiting += 1;

        const session = yield* restore(clockedCheckout).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              waiting -= 1;
            })
          )
        );

        return session;
      })
    ).pipe(Effect.withSpan("Snowflake.Connector.acquire"));
  };

  const checkout = checkoutWithin(timeout, true);

  const awaitReady = Effect.fn("Snowflake.Connector.ready")(
    function* awaitReady(settings: SessionPoolReadyOptions = {}) {
      const requested = isOptionsObject(settings)
        ? optionalDuration(settings.timeout)
        : null;

      if (requested === null) {
        return yield* new SessionError({
          kind: "configuration",
          message:
            "Snowflake pool readiness requires a finite timeout of at least one millisecond",
          operation: "configure",
        });
      }

      const budget = requested ?? Duration.seconds(5);

      const deadline =
        timeout === undefined ? budget : Duration.min(budget, timeout);

      // A check sends no statement. The next borrower still validates expiry,
      // so readiness need not wait for logout if the session just aged out.
      yield* checkoutWithin(deadline, false).pipe(
        Effect.scoped,
        Effect.raceFirst(stop)
      );
    }
  );

  const currentPin = Effect.contextWith((context: Context.Context<never>) => {
    if (closed) {
      return Effect.fail(closedError());
    }

    const pin = Context.getOrUndefined(context, PoolPins)?.get(pool);

    if (pin === undefined) {
      return Effect.undefined;
    }

    if (
      pin.transaction !== undefined &&
      Context.getOrUndefined(context, pin.transaction) === undefined
    ) {
      // Explicitly opting out and Effect's afterCommit callbacks both borrow
      // afresh. Only the latter runs after the original checkout is released.
      return Effect.undefined;
    }

    return pin.lease.active
      ? Effect.succeed(pin)
      : Effect.fail(
          poolError("Snowflake pooled session reservation is closed")
        );
  });

  const select = currentPin.pipe(
    Effect.flatMap((pin) =>
      pin === undefined ? checkout : Effect.succeed(pin.session)
    )
  );

  const use = <A>(
    f: (session: PoolItem["session"]) => Effect.Effect<A, SessionError>
  ) => select.pipe(Effect.flatMap(f), Effect.scoped, Effect.raceFirst(stop));

  const stream = <A>(
    f: (session: PoolItem["session"]) => Stream.Stream<A, SessionError>
  ) =>
    Stream.unwrap(select.pipe(Effect.map(f))).pipe(Stream.interruptWhen(stop));

  const reserve = Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* pinSession() {
      const existingPin = yield* currentPin;

      if (existingPin !== undefined) {
        return yield* poolError("Snowflake pooled session is already reserved");
      }

      const owner = yield* Effect.scope;
      const scope = yield* Scope.fork(owner, "sequential");

      if (closed) {
        yield* Scope.close(scope, Exit.interrupt());

        return yield* closedError();
      }

      reservations.add(scope);
      yield* Scope.addFinalizer(
        scope,
        Effect.sync(() => {
          reservations.delete(scope);
        })
      );

      const pinned = yield* restore(
        Scope.provide(
          Effect.gen(function* reservePhysicalSession() {
            const session = yield* checkout;

            return { lease: yield* session[ReserveSession], session };
          }),
          scope
        ).pipe(Effect.raceFirst(stop))
      ).pipe(
        Effect.onExit((exit) =>
          Exit.isFailure(exit) ? Scope.close(scope, exit) : Effect.void
        )
      );

      if (!pinned.lease.active || closed) {
        return yield* closedError();
      }

      const { lease, session } = pinned;

      const mark = (
        transactionService?: { readonly key: string },
        control = false
      ) =>
        Effect.contextWith((context: Context.Context<never>) => {
          const current = Context.getOrUndefined(context, PoolPins);
          const inherited = current?.get(pool);

          const inheritedTransaction =
            !control && inherited?.lease === lease
              ? inherited.transaction
              : undefined;

          const transaction =
            transactionService === undefined
              ? inheritedTransaction
              : Context.Service<unknown>(transactionService.key);

          return Effect.succeed(
            new Map([
              ...(current ?? []),
              [pool, { lease, session, transaction }],
            ])
          );
        });

      const reservation: SessionReservation = {
        get active() {
          return lease.active;
        },
        beginTransaction: lease.beginTransaction ?? Effect.void,
        invalidate: lease.invalidate,
        provide: (effect, transactionService) =>
          Effect.provideServiceEffect(
            lease.provide(effect, transactionService),
            PoolPins,
            mark(transactionService)
          ),
        provideControl: (effect) =>
          Effect.provideServiceEffect(
            lease.provideControl(effect),
            PoolPins,
            mark(undefined, true)
          ),
        provideStream: (source) =>
          Stream.provideServiceEffect(
            lease.provideStream(source),
            PoolPins,
            mark()
          ),
        seal: lease.seal,
      };

      return reservation;
    })
  );

  const service = ConnectorSession.of({
    cancelQuery: queryMethod("cancel", (id) =>
      use((session) => withCheckedId(session.cancelQuery, id))
    ),
    describe: (sql, binds) => use((session) => session.describe(sql, binds)),
    execute: (sql, binds) => use((session) => session.execute(sql, binds)),
    getQueryStatus: queryMethod("status", (id) =>
      use((session) => withCheckedId(session.getQueryStatus, id))
    ),
    getResultsFromQueryId: queryMethod("result", (id) =>
      use((session) => withCheckedId(session.getResultsFromQueryId, id))
    ),
    insertRows: (
      input: SnowflakeInsert,
      queryOptions?: ConnectorInsertOptions
    ) =>
      connectorInsertMode(queryOptions).pipe(
        Effect.andThen(
          use((session) => session.insertRows(input, queryOptions))
        )
      ),
    query: (sql, binds, queryOptions) =>
      use((session) => session.query(sql, binds, queryOptions)),
    queryValues: (sql, binds) =>
      use((session) => session.queryValues(sql, binds)),
    [ReserveSession]: reserve,
    [SessionNaming]: naming,
    [SessionTransactionControl]: (sql) =>
      currentPin.pipe(
        Effect.flatMap((pin) => {
          const control = pin?.session[SessionTransactionControl];

          return control === undefined
            ? Effect.fail(
                poolError("Snowflake transaction has no active session")
              )
            : control(sql);
        })
      ),
    stream: (sql, binds, queryOptions) =>
      stream((session) => session.stream(sql, binds, queryOptions)),
    streamArrowBatches: (sql, binds) =>
      stream((session) => session.streamArrowBatches(sql, binds)),
    streamArrowIpc: (sql, binds) =>
      stream((session) => sessionArrowIpc(session, sql, binds)),
    streamValues: (sql, binds) =>
      stream((session) => session.streamValues(sql, binds)),
    submitAsync: (sql, binds) =>
      use((session) => session.submitAsync(sql, binds)),
  });

  operations.set(service, { ready: awaitReady, stats: getStats });

  return service;
});

/** Create a scoped pool of connector sessions using the supplied Effect HttpClient. */
export const layerWithHttpClient = (
  config: ConnectorSessionConfig,
  options: SessionPoolOptions = {}
) => Layer.effect(ConnectorSession, make(config, options));

/** Create a scoped pool of connector sessions using the standard Fetch client. */
export const layer = (
  config: ConnectorSessionConfig,
  options?: SessionPoolOptions
) =>
  layerWithHttpClient(config, options).pipe(
    Layer.provide(FetchHttpClient.layer)
  );

/** Create a connector pool from Effect configuration. */
export const layerConfig = (
  config: Config.Wrap<ConnectorSessionConfig>,
  options: Config.Wrap<SessionPoolOptions> = {}
) =>
  Layer.unwrap(
    Effect.map(
      Config.all([Config.unwrap(config), Config.unwrap(options)]),
      ([session, pool]) => layer(session, pool)
    )
  );
