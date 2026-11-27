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
import type { RecordBatch, Schema } from "apache-arrow";
import { Table } from "apache-arrow";
import {
  Array as Arr,
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Predicate,
  Stream,
} from "effect";
import type { Result, Scope } from "effect";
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
  acquireInterruptible,
  awaitCancelRequest,
  callNative,
  callNativeSync,
  initialState,
  promoteUnsafe,
  quarantineUnsafe,
  register,
  releaseHandle,
  retireUnsafe,
  shutdown,
} from "./native.ts";
import type {
  Cancellation,
  Cleanup,
  ConnectionState,
  NativeCallOptions,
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
const seamCancel = (target: Cancellable) =>
  target.cancel === undefined
    ? undefined
    : async () => {
        await target.cancel?.();
      };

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
  /**
   * Close in bounded time (see `native.ts` `shutdown`); idempotent. Callers
   * still using the connection fail with operation `closed`.
   */
  readonly close: Effect.Effect<void>;
  readonly quarantine: Effect.Effect<void>;
  /** Never reuse this connection; it closes when the pool next releases it. */
  readonly retire: Effect.Effect<void>;
  /**
   * `true` when the connection may be lent: healthy, or quarantined and then
   * validated with `SELECT CURRENT_TRANSACTION()` (an open transaction is
   * rolled back and checked again). Otherwise retires it and returns `false`.
   */
  readonly revalidate: Effect.Effect<boolean>;
}

type Reader = Awaited<ReturnType<Statement["executeQuery"]>>;

/** A caller waiting for a connection's permit. */
interface PermitWaiter {
  /** Wakes the caller with `closed`; registered in `state.waiters`. */
  readonly closed: () => void;
  /** The permit was handed to this waiter. */
  granted: boolean;
  /** Set once the waiter is queued. */
  resume: ((effect: Effect.Effect<undefined, SqlError>) => void) | undefined;
}

const closeReader = async (reader: Reader) => {
  await reader.cancel();
};

interface Lease {
  readonly pooled: PooledConnection;
  active: boolean;
}

// Face → lease. Module-private, so users cannot reach `state`, `retire` or
// `revalidate` from a reserved or transaction connection.
const registry = new WeakMap<Connection, Lease>();

const leaseEnded = () => driverError(SnowflakeOperation.Closed, "unknown");

const closedError = () => driverError(SnowflakeOperation.Closed, "unknown");

const busyError = () =>
  driverError(SnowflakeOperation.ConnectionBusy, "unknown");

// Whether the lease a call came through is still active. A face provides it
// around every call, so a call that waited for the connection checks again
// once it has it: the lease may have ended (and the connection gone to
// someone else) meanwhile. Calls made by the pool itself are always active.
const LeaseActive = Context.Reference<() => boolean>(
  "@rc312/effect-snowflake/internal/LeaseActive",
  { defaultValue: () => () => true }
);

/**
 * The pooled connection behind an active face from {@link lease}. A face
 * whose lease ended fails with operation `closed`; a value that is not a
 * face is a defect.
 */
export const internalsOf = (connection: Connection) =>
  Effect.suspend(() => {
    const entry = registry.get(connection);

    if (entry === undefined) {
      return Effect.die(new Error("Not a Snowflake pooled connection"));
    }

    return entry.active
      ? Effect.succeed(entry.pooled)
      : Effect.fail(leaseEnded());
  });

/**
 * The `Connection` handed to users for one lease. Once the scope closes (the
 * statement, stream, reservation, or transaction ended and the connection may
 * be lent to someone else) every call fails with operation `closed`, so an
 * escaped fiber cannot run on another lease's connection.
 */
export const lease = Effect.fnUntraced(function* leaseFace(
  pooled: PooledConnection
): Effect.fn.Return<Connection, never, Scope.Scope> {
  const entry: Lease = { active: true, pooled };

  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      entry.active = false;
    })
  );

  const active = () => entry.active;

  const guard = <A>(run: () => Effect.Effect<A, SqlError>) =>
    Effect.suspend(() =>
      entry.active ? run() : Effect.fail(leaseEnded())
    ).pipe(Effect.provideService(LeaseActive, active));

  const face: Connection = {
    execute: (sql, params, transformRows) =>
      guard(() => pooled.execute(sql, params, transformRows)),
    executeRaw: (sql, params) => guard(() => pooled.executeRaw(sql, params)),
    executeStream: (sql, params, transformRows) =>
      Stream.suspend(() =>
        entry.active
          ? pooled.executeStream(sql, params, transformRows)
          : Stream.fail(leaseEnded())
      ).pipe(Stream.provideService(LeaseActive, active)),
    executeUnprepared: (sql, params, transformRows) =>
      guard(() => pooled.executeUnprepared(sql, params, transformRows)),
    executeValues: (sql, params) =>
      guard(() => pooled.executeValues(sql, params)),
    executeValuesUnprepared: (sql, params) =>
      guard(() => pooled.executeValuesUnprepared(sql, params)),
  };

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

  // Lazy, so effects built while opening (e.g. `rollback`) pick the label
  // that applies when they run.
  const call = <A>(
    operation: SnowflakeOperationLabel,
    run: () => Promise<A>,
    extra?: NativeCallOptions<A>
  ) =>
    Effect.suspend(() =>
      callNative(state, labelled(operation), run, options(), extra)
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
    run: () => Promise<void>
  ): Cleanup => ({ operation: labelled(operation), options: options(), run });

  // A native handle (statement, reader) acquired interruptibly, released by
  // its scope or, if the connection closes first, by the close. It is
  // registered in the step that delivers it, so a close never misses it. A
  // handle that arrives after its caller was interrupted is released on
  // arrival.
  const acquireHandle = <A>(
    operation: SnowflakeOperationLabel,
    run: () => Promise<A>,
    closeOperation: SnowflakeOperationLabel,
    close: (value: A) => Promise<void>,
    cancel?: () => Promise<void>
  ) =>
    Effect.suspend(() => {
      let handle: Cleanup | undefined;

      return acquireInterruptible(
        call(operation, run, {
          cancel,
          onDeliver: (value) => {
            handle = register(
              state,
              cleanup(closeOperation, () => close(value))
            );
          },
          orphan: { operation: closeOperation, run: close },
        }),
        () =>
          handle === undefined ? Effect.void : releaseHandle(state, handle)
      );
    });

  // One statement at a time per connection, also inside one transaction: a
  // FIFO permit. Unlike a Semaphore, a waiter is woken with `closed` when the
  // connection closes (shutdown wakes `state.waiters`), so nothing waits on a
  // closed connection (e.g. a COMMIT behind a stream paused in its consumer).
  // The wait is interruptible wherever the caller is, including a stream
  // opener's.
  let held = false;
  const queue: PermitWaiter[] = [];

  const dequeue = (waiter: PermitWaiter) => {
    const index = queue.indexOf(waiter);

    if (index !== -1) {
      queue.splice(index, 1);
    }

    state.waiters.delete(waiter.closed);
  };

  const releasePermit = () => {
    const next = queue.shift();

    if (next === undefined) {
      held = false;

      return;
    }

    state.waiters.delete(next.closed);
    next.granted = true;
    next.resume?.(Effect.undefined);
  };

  // Waits interruptibly (through `restore`) and leaves the permit held on
  // success. Any failure, including an interruption that lands after the
  // permit was handed over, gives back a permit it was granted.
  const acquirePermit = (
    restore: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>
  ) =>
    Effect.suspend(() => {
      const waiter: PermitWaiter = {
        closed: () => {
          dequeue(waiter);
          waiter.resume?.(Effect.fail(closedError()));
        },
        granted: false,
        resume: undefined,
      };

      const wait = Effect.callback<undefined, SqlError>((resume) => {
        if (state.closed) {
          resume(Effect.fail(closedError()));

          return;
        }

        if (!held) {
          held = true;
          waiter.granted = true;
          resume(Effect.undefined);

          return;
        }

        waiter.resume = resume;
        queue.push(waiter);
        state.waiters.add(waiter.closed);

        return Effect.sync(() => dequeue(waiter));
      });

      return restore(wait).pipe(
        Effect.onExit((exit) =>
          Exit.isFailure(exit) && waiter.granted
            ? Effect.sync(releasePermit)
            : Effect.void
        )
      );
    });

  // Checked once the permit is held: the connection may have closed, or the
  // caller's lease ended, while it waited.
  const ensureUsable = Effect.gen(function* ensureUsable() {
    const leaseActive = yield* LeaseActive;

    if (state.closed) {
      return yield* closedError();
    }

    if (!leaseActive()) {
      return yield* leaseEnded();
    }
  });

  const exclusive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.andThen(
        acquirePermit(restore),
        restore(Effect.andThen(ensureUsable, effect)).pipe(
          Effect.ensuring(Effect.sync(releasePermit))
        )
      )
    );

  // A statement issued while a stream holds this connection (only possible on
  // a reserved or transaction connection) would wait for the stream to end;
  // if the stream's consumer issued it, that wait never ends. Fail fast.
  const ensureIdle = Effect.suspend(() =>
    state.streaming ? Effect.fail(busyError()) : Effect.void
  );

  const statementExclusive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.andThen(ensureIdle, exclusive(effect));

  let closing: Deferred.Deferred<undefined> | undefined;

  // Bounded and idempotent; no permit, so a stream paused in its consumer or a
  // statement in flight cannot hold it up. Pool shutdown and the connection's
  // scope both call it.
  const closeOnce = (connection: NativeConnection) =>
    Effect.suspend(() => {
      if (closing !== undefined) {
        return Deferred.await(closing);
      }

      const done = Deferred.makeUnsafe<undefined>();
      closing = done;

      return shutdown(
        state,
        cleanup(SnowflakeOperation.ConnectionClose, () => connection.close())
      ).pipe(
        Effect.ensuring(
          Effect.sync(() => Deferred.doneUnsafe(done, Effect.undefined))
        )
      );
    });

  const native = yield* acquireInterruptible(
    call(SnowflakeOperation.Connect, () => database.connect(), {
      orphan: {
        operation: SnowflakeOperation.ConnectionClose,
        run: (connection) => connection.close(),
      },
    }),
    closeOnce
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

    const next = call(
      operation,
      async () => {
        const result = await source.next();

        return result.done === true ? undefined : result.value;
      },
      { cancel }
    ).pipe(
      Effect.tap((batch) =>
        Effect.sync(() => {
          exhausted = batch === undefined;
        })
      )
    );

    const schema = call(
      operation,
      async (): Promise<Schema> => {
        await source.open();

        return source.schema;
      },
      { cancel }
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
  const holdForStream = Effect.uninterruptibleMask((restore) =>
    acquirePermit(restore).pipe(
      Effect.andThen(
        Effect.sync(() => {
          state.streaming = true;
        })
      ),
      Effect.andThen(
        Effect.addFinalizer(() =>
          Effect.sync(() => {
            state.streaming = false;
            releasePermit();
          })
        )
      )
    )
  );

  const openStream = (sql: string, parameters: Table | undefined) =>
    Effect.andThen(ensureIdle, holdForStream).pipe(
      Effect.andThen(ensureUsable),
      Effect.andThen(openReader(sql, parameters, SnowflakeOperation.StreamRead))
    );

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
        () => native.setAutoCommit(enabled),
        classify
      ).pipe(
        Effect.tap(() =>
          Effect.sync(() => {
            state.autoCommit = enabled;
          })
        )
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

  const rollback = Effect.uninterruptibleMask((restore) =>
    Effect.matchEffect(acquirePermit(restore), {
      // The only failure: the connection closed while waiting.
      onFailure: () => abandonTransaction,
      onSuccess: () =>
        restore(rollbackOnce).pipe(Effect.ensuring(Effect.sync(releasePermit))),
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
    close: closeOnce(native),
    quarantine: Effect.sync(() => quarantineUnsafe(state)),
    retire: Effect.sync(() => retireUnsafe(state)),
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
