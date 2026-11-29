/**
 * One native ADBC connection as the pool leases it: the effect/sql
 * `Connection` methods, Arrow-level operations, transaction primitives, and the
 * state the pool consults before reuse.
 *
 * State machine (owned here, read by the pool):
 * - `healthy` → `quarantined` after any failed native call, and after a reader
 *   is released before it was exhausted (abandoned stream, interrupted or
 *   failed collection). The pool revalidates a quarantined connection before
 *   lending it again.
 * - `retired` is terminal: failed revalidation, failed cleanup (statement,
 *   reader, or connection close), a failed COMMIT, an abandoned call, or a
 *   cancel that may still land. The pool never lends a retired connection
 *   again and closes it when its lease ends.
 *
 * Cleanup failures are not defects here (0.3.0 raised them as defects): the
 * operation's own outcome stands, the failure retires the connection, and a
 * sanitized `SqlError` is logged at warning level.
 *
 * Native calls are interruptible (see `native.ts`): an interrupted statement
 * quarantines the connection, is cancelled, and is waited for at most the
 * cancel timeout; one still running then retires the connection, which is
 * closed in the background once the call settles. A transaction rollback on
 * such a connection is skipped: the transaction is abandoned and Snowflake
 * rolls it back when the session ends.
 *
 * Users only ever see a lease face from {@link lease}: a plain effect/sql
 * `Connection` (what `sql.reserve` and the transaction service hold), valid
 * until its lease ends. The pool internals stay on the `PooledConnection`,
 * reachable from an active face through {@link internalsOf}.
 */
import type { Field, RecordBatch } from "apache-arrow";
import { Schema, Table } from "apache-arrow";
import {
  Array as Arr,
  Cause,
  Context,
  Effect,
  Exit,
  Predicate,
  Ref,
  Scope,
  Semaphore,
  Stream,
} from "effect";
import type { Result } from "effect";
import type { Connection } from "effect/sql/SqlConnection";
import type { SqlError } from "effect/sql/SqlError";

import type {
  Cancellable,
  Connection as NativeConnection,
  Database,
  Statement,
} from "../adbc-driver.ts";
import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakeOperationLabel } from "../operations.ts";
import * as SnowflakeTypes from "../snowflake-types.ts";
import * as Canceller from "./cancellation.ts";
import type { ConnectionSettings } from "./config.ts";
import {
  awaitCancelRequest,
  callNative,
  callNativeSync,
  initialState,
  promoteUnsafe,
  quarantineUnsafe,
  retireUnsafe,
  shutdown,
} from "./native.ts";
import type {
  Cancellation,
  Cleanup,
  ConnectionState,
  NativeCallOptions,
  NativeRun,
} from "./native.ts";
import {
  classifyError,
  driverError,
  mappingError,
  outcomeUnknown,
} from "./sql-error.ts";
import type { ClassifyOptions } from "./sql-error.ts";

export type { ConnectionState, ConnectionStatus } from "./native.ts";

// The seam's optional native cancel, bound to its object.
const seamCancel = (target: Cancellable) => target.cancel?.bind(target);

/**
 * Arrow-level operations for `SnowflakeArrow`. Each takes optional Arrow
 * parameter columns in placeholder order.
 */
export interface ArrowOperations {
  /** Collect the result; the schema is kept for empty results. */
  readonly query: (
    sql: string,
    parameters?: Table
  ) => Effect.Effect<Table, SqlError>;
  /** Affected row count, or `-1` when the driver cannot report it. */
  readonly execute: (
    sql: string,
    parameters?: Table
  ) => Effect.Effect<number, SqlError>;
  /** Holds the connection until the stream's scope closes. */
  readonly stream: (
    sql: string,
    parameters?: Table
  ) => Stream.Stream<RecordBatch, SqlError>;
}

/** Transaction primitives for `makeWithTransaction` (wired in a later stage). */
export interface TransactionPrimitives {
  /** `setAutoCommit(false)`; operation `transaction.autocommit`. */
  readonly begin: Effect.Effect<void, SqlError>;
  readonly commit: Effect.Effect<void, SqlError>;
  readonly rollback: Effect.Effect<void, SqlError>;
  /** `setAutoCommit(true)`; operation `transaction.autocommit`. */
  readonly restoreAutoCommit: Effect.Effect<void, SqlError>;
}

/** A leased connection. Methods are serialized per connection. */
export interface PooledConnection extends Connection {
  readonly arrow: ArrowOperations;
  readonly transaction: TransactionPrimitives;
  /** `CURRENT_SESSION()` captured at connect; digits only. */
  readonly sessionId: string;
  /** Mutable state, including the in-flight latch; read it, do not write it. */
  readonly state: ConnectionState;
  /** Includes queued work so a lease cannot be reused during a FIFO handoff. */
  readonly permitUsers: number;
  /**
   * Close in bounded time (see `native.ts` `shutdown`); idempotent. Callers
   * still using the connection fail with operation `closed`.
   */
  readonly close: Effect.Effect<void>;
  readonly quarantine: Effect.Effect<void>;
  /** Never reuse this connection; it closes when the pool next releases it. */
  readonly retire: Effect.Effect<void>;
  /** Retire if work on a released lease still owns the permit. */
  readonly retireIfBusy: Effect.Effect<void>;
  /**
   * `true` when the connection may be lent: healthy, or quarantined and then
   * validated with `SELECT CURRENT_TRANSACTION()` (an open transaction is
   * rolled back and checked again). Otherwise retires it and returns `false`.
   */
  readonly revalidate: Effect.Effect<boolean>;
}

type Reader = Awaited<ReturnType<Statement["executeQuery"]>>;

const closeReader = (reader: Reader) => reader.cancel();

interface Lease {
  readonly pooled: PooledConnection;
  readonly arrow: ArrowOperations;
  readonly isActive: () => boolean;
}

// Face → lease. Module-private, so users cannot reach `state`, `retire` or
// `revalidate` from a reserved or transaction connection.
const registry = new WeakMap<Connection, Lease>();

const closedError = () => driverError(SnowflakeOperation.Closed, "unknown");

const busyError = () =>
  driverError(SnowflakeOperation.ConnectionBusy, "unknown");

// Rechecked after waiting for the permit and on reader pulls. The pool's own
// work (validation and transaction primitives) does not use a lease face.
const LeaseGuard = Context.Reference<Effect.Effect<void, SqlError>>(
  "@rc312/effect-snowflake/internal/LeaseGuard",
  { defaultValue: () => Effect.void }
);

const checkLease = Effect.flatten(LeaseGuard);

const leaseOf = (connection: Connection) =>
  Effect.suspend(() => {
    const entry = registry.get(connection);

    if (entry === undefined) {
      return Effect.die(new Error("Not a Snowflake pooled connection"));
    }

    return entry.isActive()
      ? Effect.succeed(entry)
      : Effect.fail(closedError());
  });

/** The physical connection, for transaction control only. */
export const internalsOf = (connection: Connection) =>
  Effect.map(leaseOf(connection), (entry) => entry.pooled);

export const arrowOf = (connection: Connection) =>
  Effect.map(leaseOf(connection), (entry) => entry.arrow);

/**
 * The `Connection` handed to users for one lease. Once the scope closes (the
 * statement, stream, reservation, or transaction ended and the connection may
 * be lent to someone else) every call fails with operation `closed`, so an
 * escaped fiber cannot run on another lease's connection.
 */
export const lease = Effect.fnUntraced(function* leaseFace(
  pooled: PooledConnection,
  checkTransaction: Effect.Effect<void, SqlError> = Effect.void
): Effect.fn.Return<Connection, SqlError, Scope.Scope> {
  const owner = yield* Effect.scope;
  let active = false;

  const check = Effect.suspend(() =>
    active ? checkTransaction : Effect.fail(closedError())
  );

  const guard = <A>(run: () => Effect.Effect<A, SqlError>) =>
    check.pipe(Effect.flatMap(run), Effect.provideService(LeaseGuard, check));

  const guardStream = <A>(run: () => Stream.Stream<A, SqlError>) =>
    Stream.unwrap(check.pipe(Effect.map(run))).pipe(
      Stream.provideService(LeaseGuard, check)
    );

  const face: Connection = {
    execute: (sql, params, transformRows) =>
      guard(() => pooled.execute(sql, params, transformRows)),
    executeRaw: (sql, params) => guard(() => pooled.executeRaw(sql, params)),
    executeStream: (sql, params, transformRows) =>
      guardStream(() => pooled.executeStream(sql, params, transformRows)),
    executeUnprepared: (sql, params, transformRows) =>
      guard(() => pooled.executeUnprepared(sql, params, transformRows)),
    executeValues: (sql, params) =>
      guard(() => pooled.executeValues(sql, params)),
    executeValuesUnprepared: (sql, params) =>
      guard(() => pooled.executeValuesUnprepared(sql, params)),
  };

  const entry: Lease = {
    arrow: {
      execute: (sql, parameters) =>
        guard(() => pooled.arrow.execute(sql, parameters)),
      query: (sql, parameters) =>
        guard(() => pooled.arrow.query(sql, parameters)),
      stream: (sql, parameters) =>
        guardStream(() => pooled.arrow.stream(sql, parameters)),
    },
    isActive: () => active,
    pooled,
  };

  yield* Scope.addFinalizer(
    owner,
    Effect.suspend(() => {
      // A late registration on a closed scope must not retire the next borrower's session.
      if (!active) {
        return Effect.void;
      }

      active = false;

      return pooled.retireIfBusy;
    })
  );

  if (Predicate.isTagged(owner.state, "Closed") || pooled.state.closed) {
    return yield* closedError();
  }

  active = true;
  registry.set(face, entry);

  return face;
});

type ReadOperation =
  | typeof SnowflakeOperation.QueryRead
  | typeof SnowflakeOperation.StreamRead;

const sessionIdPattern = /^[0-9]+$/u;

const firstCell = (values: readonly (readonly SnowflakeTypes.Value[])[]) =>
  values[0]?.[0];

/**
 * Open a native connection and prepare it for the pool; closes it with
 * `Scope`. `cancellation` defaults to the driver seam only (no control
 * connection) and a 5 second wait.
 */
export const make = Effect.fnUntraced(function* openPooledConnection(
  database: Database,
  settings: ConnectionSettings,
  cancellation?: Cancellation
): Effect.fn.Return<PooledConnection, SqlError, Scope.Scope> {
  const classify: ClassifyOptions = {
    exposeRawCause: settings.exposeRawCause,
  };

  const state = initialState(
    cancellation ??
      (yield* Canceller.make(
        undefined,
        Canceller.defaultCancelTimeout,
        classify
      )),
    classify
  );

  const connecting: ClassifyOptions = { ...classify, fallback: "connection" };

  // Until the session is set up, every failure is part of establishing the
  // connection, so it carries operation `connect` (and the connection fallback).
  let opening = true;

  const labelled = (operation: SnowflakeOperationLabel) =>
    opening ? SnowflakeOperation.Connect : operation;

  const options = () => (opening ? connecting : classify);

  const ensureUsable = Effect.suspend(() =>
    state.closed ? Effect.fail(closedError()) : checkLease
  );

  // Lazy, so effects built while opening (e.g. `rollback`) pick the label
  // that applies when they run.
  const call = <A>(
    operation: SnowflakeOperationLabel,
    run: NativeRun<A>,
    extra?: NativeCallOptions<A>
  ) =>
    Effect.andThen(
      ensureUsable,
      Effect.suspend(() =>
        callNative(state, labelled(operation), run, options(), {
          ...extra,
          dispatchGuard: checkLease,
        })
      )
    );

  const fromResult = <A>(
    result: Result.Result<A, SnowflakeTypes.SnowflakeTypesError>,
    operation: SnowflakeOperationLabel
  ) =>
    Effect.fromResult(result).pipe(
      Effect.mapError((cause) =>
        mappingError(cause, labelled(operation), options())
      )
    );

  const cleanup = (
    operation: SnowflakeOperationLabel,
    run: NativeRun<void>
  ): Cleanup => ({ operation: labelled(operation), options: options(), run });

  // The connection owns the acquisition; delivery also gives its borrower a release.
  const acquireHandle = Effect.fnUntraced(function* acquireHandle<A>(
    operation: SnowflakeOperationLabel,
    run: NativeRun<A>,
    closeOperation: SnowflakeOperationLabel,
    close: (value: A) => void | PromiseLike<void>,
    cancel?: () => Promise<void>
  ) {
    const scope = yield* Effect.scope;

    return yield* call(operation, run, {
      cancel,
      orphan: {
        operation: closeOperation,
        owner: {
          cleanup: (value) => cleanup(closeOperation, () => close(value)),
          scope,
        },
        run: close,
      },
    });
  });

  const permit = yield* Semaphore.make(1);
  const users = yield* Ref.make(0);

  const takePermit = Effect.gen(function* takePermit() {
    yield* Effect.acquireRelease(
      Ref.update(users, (n) => n + 1),
      () => Ref.update(users, (n) => n - 1)
    );
    yield* permit.takeScoped(1);

    if (state.closed) {
      return yield* closedError();
    }
  });

  // The lease may have ended while waiting for the permit.
  const exclusive = <A, E>(effect: Effect.Effect<A, E>) =>
    Effect.scoped(
      takePermit.pipe(Effect.andThen(ensureUsable), Effect.andThen(effect))
    );

  // A statement issued while a stream holds this connection (only possible on
  // a reserved or transaction connection) would wait for the stream to end;
  // if the stream's consumer issued it, that wait never ends. Fail fast.
  const ensureIdle = Effect.suspend(() =>
    state.streaming ? Effect.fail(busyError()) : Effect.void
  );

  const statementExclusive = <A, E>(effect: Effect.Effect<A, E>) =>
    Effect.andThen(ensureIdle, exclusive(effect));

  // Check `closed` under a separate permit: it marks shutdown's start, not its completion.
  const closeLock = yield* Semaphore.make(1);
  let connected: NativeConnection | undefined;

  const closeOnce = Effect.suspend(() =>
    state.closed
      ? Effect.void
      : shutdown(
          state,
          cleanup(SnowflakeOperation.ConnectionClose, () => connected?.close()),
          // After `closed` is set, even waiters behind a paused stream must see it.
          permit.resize(Number.POSITIVE_INFINITY)
        )
  ).pipe(closeLock.withPermit, Effect.uninterruptible);

  // Arm shutdown before login; delivery publishes the connection before dropping orphan cleanup.
  yield* Effect.addFinalizer(() => closeOnce);

  const native = yield* call(
    SnowflakeOperation.Connect,
    () => database.connect(),
    {
      onDeliver: (connection) => {
        connected = connection;
      },
      orphan: {
        operation: SnowflakeOperation.ConnectionClose,
        run: (connection) => connection.close(),
      },
    }
  );

  state.cancel = seamCancel(native);

  const statement = Effect.fnUntraced(function* acquireStatement(
    sql: string,
    parameters: Table | undefined
  ) {
    const resource = yield* acquireHandle(
      SnowflakeOperation.StatementCreate,
      () => native.createStatement(),
      SnowflakeOperation.StatementClose,
      (value) => value.close()
    );

    const cancel = seamCancel(resource);

    yield* call(
      SnowflakeOperation.StatementSql,
      () => resource.setSqlQuery(sql),
      { cancel }
    );

    if (parameters !== undefined) {
      yield* call(
        SnowflakeOperation.StatementBind,
        () => resource.bind(parameters),
        { cancel }
      );
    }

    return { cancel, resource };
  });

  // The reader is released before its statement. Releasing it before it was
  // exhausted quarantines the connection. In ADBC 0.24 JS, `executeQuery`
  // itself drives the native read that downloads the whole result (Arrow
  // peeks the first IPC bytes); later reads decode buffered batches.
  const openReader = Effect.fnUntraced(function* acquireReader(
    sql: string,
    parameters: Table | undefined,
    operation: ReadOperation
  ) {
    const { cancel, resource } = yield* statement(sql, parameters);

    const source: Reader = yield* acquireHandle(
      SnowflakeOperation.Query,
      () => resource.executeQuery(),
      SnowflakeOperation.ReaderClose,
      closeReader,
      cancel
    );

    let exhausted = false;

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        if (!exhausted) {
          quarantineUnsafe(state);
        }
      })
    );

    const next = call(operation, () => source.next(), { cancel }).pipe(
      Effect.flatMap((result) =>
        Effect.try({
          catch: (cause) => {
            quarantineUnsafe(state);

            return classifyError(cause, labelled(operation), options());
          },
          try: () => {
            if (result.done === true) {
              exhausted = true;

              return;
            }

            exhausted = false;
            const batch = result.value;
            const fields: Field[] = batch.data.type.children;

            // Arrow JS merges fields by name. The struct data still has the
            // original fields in positional order.
            if (
              new Set(fields.map((field) => field.name)).size !== fields.length
            ) {
              const { dictionaries, metadata, metadataVersion } = batch.schema;
              Object.assign(batch, {
                schema: new Schema(
                  fields,
                  metadata,
                  dictionaries,
                  metadataVersion
                ),
              });
            }

            return batch;
          },
        })
      )
    );

    const schema = call(operation, () => source.open(), { cancel }).pipe(
      Effect.map(() => source.schema)
    );

    return { next, schema };
  });

  const collect = Effect.fnUntraced(function* collectTable(
    sql: string,
    parameters: Table | undefined
  ) {
    const reader = yield* openReader(
      sql,
      parameters,
      SnowflakeOperation.QueryRead
    );

    const schema = yield* reader.schema;

    const batches: RecordBatch[] = [];
    let batch = yield* reader.next;

    while (batch !== undefined) {
      batches.push(batch);
      batch = yield* reader.next;
    }

    return yield* Effect.try({
      catch: (cause) =>
        classifyError(cause, labelled(SnowflakeOperation.QueryRead), options()),
      try: () => new Table(schema, batches),
    });
  });

  const query = (sql: string, parameters?: Table) =>
    statementExclusive(Effect.scoped(collect(sql, parameters)));

  const execute = (sql: string, parameters?: Table) =>
    statementExclusive(
      Effect.scoped(
        statement(sql, parameters).pipe(
          Effect.flatMap(({ cancel, resource }) =>
            call(SnowflakeOperation.Execute, () => resource.executeUpdate(), {
              cancel,
            })
          )
        )
      )
    );

  // The permit is held for the stream's lifetime, so the stream must end
  // before another statement can run on this connection; until then other
  // statements fail with `connection.busy` instead of waiting. The wait for
  // the permit is interruptible, and ends with `closed` when the connection
  // closes.
  const holdForStream = Effect.andThen(
    takePermit,
    Effect.acquireRelease(
      Effect.sync(() => {
        state.streaming = true;
      }),
      () =>
        Effect.sync(() => {
          state.streaming = false;
        })
    )
  );

  const openStream = Effect.fnUntraced(function* openStream(
    sql: string,
    parameters: Table | undefined
  ) {
    yield* ensureIdle;
    // Release reader and statement before the permit, even in a parallel caller scope.
    const scope = yield* Scope.fork(yield* Effect.scope, "sequential");

    return yield* holdForStream.pipe(
      Effect.andThen(ensureUsable),
      Effect.andThen(
        openReader(sql, parameters, SnowflakeOperation.StreamRead)
      ),
      Scope.provide(scope),
      Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause)))
    );
  });

  const stream = (sql: string, parameters?: Table) =>
    Stream.unwrap(
      Effect.map(openStream(sql, parameters), ({ next }) =>
        Stream.fromPull(
          Effect.succeed(
            next.pipe(
              Effect.flatMap((batch) =>
                batch === undefined
                  ? Cause.done()
                  : Effect.succeed([batch] as const)
              )
            )
          )
        )
      )
    );

  const decodeRows = (table: Table) =>
    fromResult(
      SnowflakeTypes.decodeTable(table, settings.typeMapping),
      SnowflakeOperation.QueryRead
    );

  const decodeValues = (table: Table) =>
    fromResult(
      SnowflakeTypes.decodeTableValues(table, settings.typeMapping),
      SnowflakeOperation.QueryRead
    );

  // Statement.custom values reach here as `SnowflakeTypes.param` objects in
  // `params`, which `encodeParameters` binds with their Arrow type.
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compiled effect/sql statements yield unknown bind values; encodeParameters classifies each.
  const bind = (params: readonly unknown[]) =>
    fromResult(
      SnowflakeTypes.encodeParameters(params),
      SnowflakeOperation.StatementBind
    );

  const rowStream = (
    sql: string,
    parameters: Table | undefined,
    transformRows: Parameters<Connection["executeStream"]>[2]
  ) =>
    Stream.unwrap(
      Effect.map(openStream(sql, parameters), ({ next }) => {
        let decoder: SnowflakeTypes.RowDecoder | undefined;

        const pull = Effect.gen(function* pullRows() {
          while (true) {
            const batch = yield* next;

            if (batch === undefined) {
              return yield* Cause.done();
            }

            decoder ??= yield* fromResult(
              SnowflakeTypes.makeDecoder(batch.schema, settings.typeMapping),
              SnowflakeOperation.StreamRead
            );

            const rows = yield* fromResult(
              decoder.rows(batch),
              SnowflakeOperation.StreamRead
            );

            const output =
              transformRows === undefined ? rows : transformRows(rows);

            if (Arr.isReadonlyArrayNonEmpty(output)) {
              return output;
            }
          }
        });

        return Stream.fromPull(Effect.succeed(pull));
      })
    );

  const setAutoCommit = (enabled: boolean) =>
    exclusive(
      callNativeSync(
        state,
        SnowflakeOperation.TransactionAutoCommit,
        () => {
          native.setAutoCommit(enabled);
          state.autoCommit = enabled;
        },
        classify
      )
    );

  // A connection that is closed, whose call was abandoned, or whose cancel
  // may still land gets no native call: its transaction is abandoned, and
  // Snowflake rolls it back when the session ends. It is retired, never lent
  // again. Decided under the permit, after any cancel request ended, so an
  // interruption stays an interruption instead of a failed rollback.
  const abandonTransaction = Effect.sync(() => retireUnsafe(state));

  const rollbackOnce = Effect.andThen(
    awaitCancelRequest(state),
    Effect.suspend(() =>
      state.closed || state.abandoned || state.cancelUncertain
        ? abandonTransaction
        : call(SnowflakeOperation.TransactionRollback, () => native.rollback())
    )
  );

  const rollback = Effect.scoped(
    Effect.matchEffect(takePermit, {
      // The only failure: the connection closed while waiting.
      onFailure: () => abandonTransaction,
      onSuccess: () => rollbackOnce,
    })
  );

  const restoreAutoCommit = setAutoCommit(true);

  const readCell = (sql: string) =>
    query(sql).pipe(Effect.flatMap(decodeValues), Effect.map(firstCell));

  // NULL: no open transaction. A transaction id is a string.
  const transactionOpen = readCell("SELECT CURRENT_TRANSACTION()").pipe(
    Effect.filterOrFail(
      (value) => value === null || Predicate.isString(value),
      () => driverError(SnowflakeOperation.ConnectionValidate, "unknown")
    ),
    Effect.map((value) => value !== null)
  );

  // With autocommit on, the transaction was opened with SQL (BEGIN), and ADBC's
  // rollback requires autocommit off.
  const endTransaction = Effect.suspend(() =>
    state.autoCommit
      ? Effect.asVoid(execute("ROLLBACK"))
      : Effect.andThen(rollback, restoreAutoCommit)
  );

  const validated = Effect.gen(function* validate() {
    if (yield* transactionOpen) {
      yield* endTransaction;

      if (yield* transactionOpen) {
        return false;
      }
    }

    return true;
  });

  const checkReusable = Effect.suspend(() => {
    if (state.closed || state.abandoned || state.status === "retired") {
      return Effect.succeed(false);
    }

    if (state.status === "healthy") {
      return Effect.succeed(true);
    }

    // Validation's own cleanup (a failed statement or reader close) may have
    // retired the connection: that stands.
    return validated.pipe(
      Effect.orElseSucceed(() => false),
      Effect.map((reusable) => {
        if (reusable) {
          return promoteUnsafe(state);
        }

        retireUnsafe(state);

        return false;
      })
    );
  });

  // Lent to nobody while a cancel for its session may still be sent (see
  // `awaitCancelRequest`); one that may still land retires it.
  const revalidate = Effect.andThen(awaitCancelRequest(state), checkReusable);

  if (settings.statementTimeoutSeconds !== undefined) {
    // An integer produced by config validation; never user text.
    yield* execute(
      `ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = ${settings.statementTimeoutSeconds}`
    );
  }

  const sessionId = yield* readCell("SELECT CURRENT_SESSION()").pipe(
    Effect.filterOrFail(
      (value): value is string =>
        Predicate.isString(value) && sessionIdPattern.test(value),
      () => driverError(SnowflakeOperation.ConnectionValidate, "connection")
    )
  );

  state.sessionId = sessionId;
  opening = false;

  const rows: PooledConnection["execute"] = (sql, params, transformRows) =>
    bind(params).pipe(
      Effect.flatMap((parameters) => query(sql, parameters)),
      Effect.flatMap(decodeRows),
      Effect.map((decoded) =>
        transformRows === undefined ? decoded : transformRows(decoded)
      )
    );

  const values: PooledConnection["executeValues"] = (sql, params) =>
    bind(params).pipe(
      Effect.flatMap((parameters) => query(sql, parameters)),
      Effect.flatMap(decodeValues)
    );

  const statements: Connection = {
    execute: rows,
    // The raw result is the Arrow table (schema kept for empty results).
    executeRaw: (sql, params) =>
      bind(params).pipe(Effect.flatMap((parameters) => query(sql, parameters))),
    executeStream: (sql, params, transformRows) =>
      Stream.unwrap(
        Effect.map(bind(params), (parameters) =>
          rowStream(sql, parameters, transformRows)
        )
      ),
    // ADBC has no separate prepare step: unprepared runs the same statement.
    executeUnprepared: rows,
    executeValues: values,
    executeValuesUnprepared: values,
  };

  const pooled: PooledConnection = {
    ...statements,
    arrow: { execute, query, stream },
    close: closeOnce,
    get permitUsers() {
      return Ref.getUnsafe(users);
    },
    quarantine: Effect.sync(() => quarantineUnsafe(state)),
    retire: Effect.sync(() => retireUnsafe(state)),
    retireIfBusy: Effect.sync(() => {
      if (pooled.permitUsers > 0) {
        retireUnsafe(state);
      }
    }),
    revalidate,
    sessionId,
    state,
    transaction: {
      begin: setAutoCommit(false),
      // Whatever stopped it, a failed COMMIT may have committed.
      commit: exclusive(
        call(SnowflakeOperation.TransactionCommit, () => native.commit())
      ).pipe(
        Effect.mapError((failure) =>
          outcomeUnknown(failure, SnowflakeOperation.TransactionCommit)
        )
      ),
      restoreAutoCommit,
      rollback,
    },
  };

  return pooled;
});
