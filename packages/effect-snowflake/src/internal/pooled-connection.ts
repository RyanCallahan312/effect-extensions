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
 *   reader, or connection close), and later a failed COMMIT. The pool never
 *   lends a retired connection again.
 *
 * Cleanup failures are not defects here (0.3.0 raised them as defects): the
 * operation's own outcome stands, the failure retires the connection, and a
 * sanitized `SqlError` is logged at warning level.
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
  Deferred,
  Effect,
  Predicate,
  Semaphore,
  Stream,
} from "effect";
import type { Result, Scope } from "effect";
import type { Connection } from "effect/sql/SqlConnection";
import type { SqlError } from "effect/sql/SqlError";

import type { Database, Statement } from "../adbc-driver.ts";
import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakeOperationLabel } from "../operations.ts";
import * as SnowflakeTypes from "../snowflake-types.ts";
import type { ConnectionSettings } from "./config.ts";
import { classifyError, driverError } from "./sql-error.ts";
import type { ClassifyOptions } from "./sql-error.ts";

/** Reuse state of a pooled connection; `retired` is terminal. */
export type ConnectionStatus = "healthy" | "quarantined" | "retired";

/** Mutable per-connection state shared with {@link callNative}. */
export interface ConnectionState {
  status: ConnectionStatus;
  /** Settles when the native call in flight settles; absent when idle. */
  inFlight: Deferred.Deferred<undefined> | undefined;
  /** Snowflake's AUTOCOMMIT as last set through this connection. */
  autoCommit: boolean;
  /** Set once close starts; later operations fail with operation `closed`. */
  closed: boolean;
  /** A stream holds the connection; other statements fail with `connection.busy`. */
  streaming: boolean;
}

/** Quarantine unless already retired. */
export const quarantineUnsafe = (state: ConnectionState) => {
  if (state.status === "healthy") {
    state.status = "quarantined";
  }
};

export const retireUnsafe = (state: ConnectionState) => {
  state.status = "retired";
};

/** Join the native call in flight, if any. Unbounded in this stage. */
export const awaitSettled = (state: ConnectionState) =>
  Effect.suspend(() =>
    state.inFlight === undefined ? Effect.void : Deferred.await(state.inFlight)
  );

// The latch settles from the native promise itself (this `finally`), so it
// reports the call's real end even if the calling fiber has moved on.
const track = async <A>(state: ConnectionState, run: () => Promise<A>) => {
  const settled = Deferred.makeUnsafe<undefined>();
  state.inFlight = settled;

  try {
    return await run();
  } finally {
    Deferred.doneUnsafe(settled, Effect.undefined);

    if (state.inFlight === settled) {
      state.inFlight = undefined;
    }
  }
};

/**
 * The single wrapper for native async calls. Marks `inFlight`, classifies a
 * failure into a sanitized `SqlError`, and quarantines the connection.
 * Uninterruptible because ADBC JS cannot cancel; the cancellation stage swaps
 * this body for an interruptible one with a bounded wait.
 */
export const callNative = <A>(
  state: ConnectionState,
  operation: SnowflakeOperationLabel,
  run: () => Promise<A>,
  options: ClassifyOptions
): Effect.Effect<A, SqlError> =>
  Effect.tryPromise({
    catch: (cause) => classifyError(cause, operation, options),
    try: () => track(state, run),
  }).pipe(
    Effect.tapError(() => Effect.sync(() => quarantineUnsafe(state))),
    Effect.uninterruptible
  );

/** Synchronous native calls (`setAutoCommit`). Same classification and quarantine. */
const callNativeSync = <A>(
  state: ConnectionState,
  operation: SnowflakeOperationLabel,
  run: () => A,
  options: ClassifyOptions
): Effect.Effect<A, SqlError> =>
  Effect.try({
    catch: (cause) => classifyError(cause, operation, options),
    try: run,
  }).pipe(Effect.tapError(() => Effect.sync(() => quarantineUnsafe(state))));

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

interface Lease {
  readonly pooled: PooledConnection;
  active: boolean;
}

// Face → lease. Module-private, so users cannot reach `state`, `retire` or
// `revalidate` from a reserved or transaction connection.
const registry = new WeakMap<Connection, Lease>();

const leaseEnded = () => driverError(SnowflakeOperation.Closed, "unknown");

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

  const guard = <A>(run: () => Effect.Effect<A, SqlError>) =>
    Effect.suspend(() => (entry.active ? run() : Effect.fail(leaseEnded())));

  const face: Connection = {
    execute: (sql, params, transformRows) =>
      guard(() => pooled.execute(sql, params, transformRows)),
    executeRaw: (sql, params) => guard(() => pooled.executeRaw(sql, params)),
    executeStream: (sql, params, transformRows) =>
      Stream.suspend(() =>
        entry.active
          ? pooled.executeStream(sql, params, transformRows)
          : Stream.fail(leaseEnded())
      ),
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

/** Open a native connection and prepare it for the pool; closes it with `Scope`. */
export const make = Effect.fnUntraced(function* openPooledConnection(
  database: Database,
  settings: ConnectionSettings
): Effect.fn.Return<PooledConnection, SqlError, Scope.Scope> {
  const state: ConnectionState = {
    autoCommit: true,
    closed: false,
    inFlight: undefined,
    status: "healthy",
    streaming: false,
  };

  const classify: ClassifyOptions = {
    exposeRawCause: settings.exposeRawCause,
  };

  const connecting: ClassifyOptions = { ...classify, fallback: "connection" };

  // Until the session is set up, every failure is part of establishing the
  // connection, so it carries operation `connect` (and the connection fallback).
  let opening = true;

  const labelled = (operation: SnowflakeOperationLabel) =>
    opening ? SnowflakeOperation.Connect : operation;

  const options = () => (opening ? connecting : classify);

  // Lazy, so effects built while opening (e.g. `rollback`) pick the label
  // that applies when they run.
  const call = <A>(operation: SnowflakeOperationLabel, run: () => Promise<A>) =>
    Effect.suspend(() =>
      callNative(state, labelled(operation), run, options())
    );

  const fromResult = <A>(
    result: Result.Result<A, SnowflakeTypes.SnowflakeTypesError>,
    operation: SnowflakeOperationLabel
  ) =>
    Effect.fromResult(result).pipe(
      Effect.mapError((cause) =>
        classifyError(cause, labelled(operation), options())
      )
    );

  const retireAfter =
    (operation: SnowflakeOperationLabel) => (error: SqlError) =>
      Effect.sync(() => retireUnsafe(state)).pipe(
        Effect.andThen(
          Effect.logWarning(
            `Snowflake ${operation} failed; connection retired`,
            error
          )
        )
      );

  // The operation's outcome stands; the failure retires the connection.
  const cleanup = (
    operation: SnowflakeOperationLabel,
    run: () => Promise<void>
  ) =>
    call(operation, run).pipe(
      Effect.tapError(retireAfter(operation)),
      Effect.ignore
    );

  const mutex = yield* Semaphore.make(1);

  const ensureOpen = Effect.suspend(() =>
    state.closed
      ? Effect.fail(driverError(SnowflakeOperation.Closed, "unknown"))
      : Effect.void
  );

  // One statement at a time per connection, also inside one transaction.
  const exclusive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    mutex.withPermit(Effect.andThen(ensureOpen, effect));

  // A statement issued while a stream holds this connection (only possible on
  // a reserved or transaction connection) would wait for the stream to end;
  // if the stream's consumer issued it, that wait never ends. Fail fast.
  const ensureIdle = Effect.suspend(() =>
    state.streaming
      ? Effect.fail(driverError(SnowflakeOperation.ConnectionBusy, "unknown"))
      : Effect.void
  );

  const statementExclusive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.andThen(ensureIdle, exclusive(effect));

  const native = yield* Effect.acquireRelease(
    call(SnowflakeOperation.Connect, () => database.connect()),
    (connection) =>
      mutex.withPermit(
        Effect.sync(() => {
          state.closed = true;
        }).pipe(
          // Never call other native methods with a call pending on this
          // connection; close only after it settles.
          Effect.andThen(awaitSettled(state)),
          Effect.andThen(
            cleanup(SnowflakeOperation.ConnectionClose, () =>
              connection.close()
            )
          )
        )
      )
  );

  const statement = Effect.fnUntraced(function* acquireStatement(
    sql: string,
    parameters: Table | undefined
  ) {
    const resource = yield* Effect.acquireRelease(
      call(SnowflakeOperation.StatementCreate, () => native.createStatement()),
      (value) => cleanup(SnowflakeOperation.StatementClose, () => value.close())
    );

    yield* call(SnowflakeOperation.StatementSql, () =>
      resource.setSqlQuery(sql)
    );

    if (parameters !== undefined) {
      yield* call(SnowflakeOperation.StatementBind, () =>
        resource.bind(parameters)
      );
    }

    return resource;
  });

  // The reader is released before its statement. Releasing it before it was
  // exhausted quarantines the connection.
  const openReader = Effect.fnUntraced(function* acquireReader(
    sql: string,
    parameters: Table | undefined,
    operation: ReadOperation
  ) {
    const resource = yield* statement(sql, parameters);

    const source: Reader = yield* Effect.acquireRelease(
      call(SnowflakeOperation.Query, () => resource.executeQuery()),
      (value) =>
        cleanup(SnowflakeOperation.ReaderClose, async () => {
          await value.cancel();
        })
    );

    let exhausted = false;

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        if (!exhausted) {
          quarantineUnsafe(state);
        }
      })
    );

    const next = call(operation, async () => {
      const result = await source.next();

      return result.done === true ? undefined : result.value;
    }).pipe(
      Effect.tap((batch) =>
        Effect.sync(() => {
          exhausted = batch === undefined;
        })
      )
    );

    const schema = call(operation, async (): Promise<Schema> => {
      await source.open();

      return source.schema;
    });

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
        classifyError(cause, SnowflakeOperation.QueryRead, classify),
      try: () => new Table(schema, batches),
    });
  });

  const query = (sql: string, parameters?: Table) =>
    statementExclusive(Effect.scoped(collect(sql, parameters)));

  const execute = (sql: string, parameters?: Table) =>
    statementExclusive(
      Effect.scoped(
        statement(sql, parameters).pipe(
          Effect.flatMap((resource) =>
            call(SnowflakeOperation.Execute, () => resource.executeUpdate())
          )
        )
      )
    );

  // The permit is held for the stream's lifetime, so the stream must end
  // before another statement can run on this connection; until then other
  // statements fail with `connection.busy` instead of waiting.
  const holdForStream = Effect.acquireRelease(
    Effect.andThen(
      mutex.take(1),
      Effect.sync(() => {
        state.streaming = true;
      })
    ),
    () =>
      Effect.andThen(
        Effect.sync(() => {
          state.streaming = false;
        }),
        mutex.release(1)
      )
  );

  const openStream = (sql: string, parameters: Table | undefined) =>
    Effect.andThen(ensureIdle, holdForStream).pipe(
      Effect.andThen(ensureOpen),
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

  const rollback = exclusive(
    call(SnowflakeOperation.TransactionRollback, () => native.rollback())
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

  const revalidate = Effect.suspend(() => {
    if (state.closed || state.status === "retired") {
      return Effect.succeed(false);
    }

    if (state.status === "healthy") {
      return Effect.succeed(true);
    }

    return validated.pipe(
      Effect.orElseSucceed(() => false),
      Effect.tap((reusable) =>
        Effect.sync(() => {
          if (reusable) {
            state.status = "healthy";
          } else {
            retireUnsafe(state);
          }
        })
      )
    );
  });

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
    quarantine: Effect.sync(() => quarantineUnsafe(state)),
    retire: Effect.sync(() => retireUnsafe(state)),
    revalidate,
    sessionId,
    state,
    transaction: {
      begin: setAutoCommit(false),
      commit: exclusive(
        call(SnowflakeOperation.TransactionCommit, () => native.commit())
      ),
      restoreAutoCommit,
      rollback,
    },
  };

  return pooled;
});
