import {
  Context,
  Data,
  Effect,
  Layer,
  ManagedRuntime,
  Predicate,
  Redacted,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";

import type { SnowflakeInsert } from "./insert.ts";
import {
  manageClient,
  rowsInBatch,
  singleBatch,
  withFetch,
} from "./internal/js-runtime.ts";
import type { SnowflakeTokenProvider } from "./internal/js-runtime.ts";
import { sessionArrowIpc } from "./internal/session-ipc.ts";
import type { SessionReservation } from "./internal/session-reservation.ts";
import {
  withReservedSession,
  withSessionTransaction,
} from "./internal/session-transaction.ts";
import { CurrentQueryTag } from "./query-tag.ts";
import {
  layer as poolLayer,
  ready as poolReady,
  stats as poolStats,
} from "./session-pool.ts";
import type {
  SessionPoolOptions,
  SessionPoolReadyOptions,
} from "./session-pool.ts";
import {
  cancelQuery,
  ConnectorSession,
  describe,
  getQueryStatus,
  getResultsFromQueryId,
  SessionError,
  insertRows,
  layer,
  submitAsync,
} from "./session.ts";
import type {
  ConnectorInsertOptions,
  ConnectorQueryOptions,
  ConnectorResult,
  ConnectorSessionConfig,
  ConnectorSessionService,
} from "./session.ts";
import type { SnowflakeTokenType } from "./transport.ts";
import type {
  SnowflakeBinding,
  SnowflakeRow,
  SnowflakeValueRow,
} from "./values.ts";

export { readArrowColumn, SessionError } from "./session.ts";

export type { SnowflakeInsert } from "./insert.ts";

export type { SnowflakeTokenProvider } from "./internal/js-runtime.ts";

export type {
  ConnectorDescription,
  ConnectorArrowBatch,
  ConnectorArrowIpcChunk,
  ConnectorResult,
} from "./session.ts";

export type {
  SessionPoolOptions,
  SessionPoolReadyOptions,
  SessionPoolStats,
} from "./session-pool.ts";

export type SessionOptions = Omit<
  ConnectorSessionConfig,
  "token" | "privateKey" | "tokenType"
> & {
  /** A per-client Fetch implementation for connector requests and result chunks. */
  readonly fetch?: typeof globalThis.fetch;
} & (
    | {
        readonly token: string | SnowflakeTokenProvider;
        readonly tokenType?: SnowflakeTokenType;
      }
    | { readonly privateKey: string }
  );

export interface SessionLifecycleOptions {
  readonly signal?: AbortSignal;
}

export interface SessionStatementOptions extends SessionLifecycleOptions {
  /** Override the query tag for this statement or reservation callback. */
  readonly queryTag?: string;
}

export interface SessionNamedQueryOptions
  extends SessionStatementOptions, ConnectorQueryOptions {}

/** Compatibility alias for the named-query options. */
export type SessionRequestOptions = SessionNamedQueryOptions;

/** Per-call insert binding strategy, cancellation and query tag. */
export type SessionInsertOptions = SessionStatementOptions &
  ConnectorInsertOptions;

/** Minimum Promise connector surface for executing bound SQL in an adapter. */
export interface SessionAdapterConnection {
  readonly execute: (
    sql: string,
    binds?: readonly SnowflakeBinding[],
    call?: SessionStatementOptions
  ) => Promise<ConnectorResult>;
  readonly queryValues: (
    sql: string,
    binds?: readonly SnowflakeBinding[],
    call?: SessionStatementOptions
  ) => Promise<readonly SnowflakeValueRow[]>;
}

/** A Promise adapter that can run a transaction on one leased session. */
export interface SessionAdapterPool extends SessionAdapterConnection {
  readonly transaction: <A>(
    use: (session: SessionAdapterConnection, signal: AbortSignal) => Promise<A>,
    call?: SessionStatementOptions
  ) => Promise<A>;
}

const credential = (token: string | SnowflakeTokenProvider) =>
  Predicate.isString(token)
    ? Redacted.make(token)
    : Effect.tryPromise({
        catch: () =>
          new SessionError({
            kind: "configuration",
            message: "Snowflake session credential provider failed",
            operation: "login",
          }),
        try: (signal) => token(signal),
      }).pipe(Effect.map(Redacted.make));

const manageSession = (
  runtime: ManagedRuntime.ManagedRuntime<ConnectorSessionService, SessionError>,
  defaultQueryTag?: string
) =>
  manageClient(runtime, (context) => Context.get(context, ConnectorSession), {
    defaultQueryTag,
  });

type RowSource<Row, Call extends SessionStatementOptions> = (
  session: ConnectorSessionService
) => (
  sql: string,
  binds?: readonly SnowflakeBinding[],
  call?: Call
) => Stream.Stream<Row, SessionError>;

const named: RowSource<SnowflakeRow, SessionNamedQueryOptions> = (session) =>
  session.stream;

const positional: RowSource<SnowflakeValueRow, SessionStatementOptions> = (
  session
) => session.streamValues;

const sessionOperations = (
  managed: ReturnType<typeof manageSession>,
  lease?: SessionReservation
) => {
  const owned = <A, E>(effect: Effect.Effect<A, E>) =>
    lease?.provide(effect) ?? effect;

  const ownedStream = <A, E>(stream: Stream.Stream<A, E>) =>
    lease?.provideStream(stream) ?? stream;

  const rowStream =
    <Row, A, Call extends SessionStatementOptions>(
      select: RowSource<Row, Call>,
      iterate: (rows: readonly Row[]) => Iterator<A>
    ) =>
    (sql: string, binds?: readonly SnowflakeBinding[], call?: Call) =>
      managed.asAsyncIterable(
        (session) =>
          Stream.chunks(ownedStream(select(session)(sql, binds, call))),
        iterate,
        call
      );

  return {
    /** Request cancellation by query ID. Read status to confirm the terminal outcome. */
    cancelQuery: (queryId: string, call?: SessionLifecycleOptions) =>
      managed.run(
        (session) =>
          owned(
            Effect.provideService(
              cancelQuery(queryId),
              ConnectorSession,
              session
            )
          ),
        call
      ),
    describe: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionStatementOptions
    ) =>
      managed.run(
        (session) =>
          owned(
            Effect.provideService(
              describe(sql, binds),
              ConnectorSession,
              session
            )
          ),
        call
      ),
    execute: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionStatementOptions
    ) => managed.run((session) => owned(session.execute(sql, binds)), call),
    /** Read one query status snapshot. In an unreserved pool this checks out a session. */
    getQueryStatus: (queryId: string, call?: SessionLifecycleOptions) =>
      managed.run(
        (session) =>
          owned(
            Effect.provideService(
              getQueryStatus(queryId),
              ConnectorSession,
              session
            )
          ),
        call
      ),
    /** Retrieve existing query results without submitting another statement. */
    getResultsFromQueryId: (queryId: string, call?: SessionLifecycleOptions) =>
      managed.run(
        (session) =>
          owned(
            Effect.provideService(
              getResultsFromQueryId(queryId),
              ConnectorSession,
              session
            )
          ),
        call
      ),
    insertRows: (input: SnowflakeInsert, call?: SessionInsertOptions) =>
      managed.run(
        (session) =>
          owned(
            Effect.provideService(
              insertRows(input, call),
              ConnectorSession,
              session
            )
          ),
        call
      ),
    query: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionNamedQueryOptions
    ) => managed.run((session) => owned(session.query(sql, binds, call)), call),
    queryValues: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionStatementOptions
    ) => managed.run((session) => owned(session.queryValues(sql, binds)), call),
    stream: rowStream(named, rowsInBatch),
    streamArrowBatches: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionStatementOptions
    ) =>
      managed.asAsyncIterable(
        (session) =>
          Stream.chunks(ownedStream(session.streamArrowBatches(sql, binds))),
        (batches) => batches.values(),
        call
      ),
    /** Iterate the independently readable IPC streams returned by Snowflake. */
    streamArrowIpc: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionStatementOptions
    ) =>
      managed.asAsyncIterable(
        (session) =>
          Stream.chunks(ownedStream(sessionArrowIpc(session, sql, binds))),
        (chunks) => chunks.values(),
        call
      ),
    /** Yield nonempty pages of named rows from the connector as they are decoded. */
    streamBatches: rowStream(named, singleBatch),
    /** Yield nonempty pages of positional rows, preserving duplicate column labels. */
    streamValueBatches: rowStream(positional, singleBatch),
    streamValues: rowStream(positional, rowsInBatch),
    /** Submit once and return its query ID after acknowledgement. */
    submitAsync: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      call?: SessionStatementOptions
    ) =>
      managed.run(
        (session) =>
          owned(
            Effect.provideService(
              submitAsync(sql, binds),
              ConnectorSession,
              session
            )
          ),
        call
      ),
  };
};

export type SessionConnection = ReturnType<typeof sessionOperations>;

export type SessionTransaction = SessionConnection;

class SessionCallbackFailure extends Data.TaggedError(
  "SessionCallbackFailure"
)<{ readonly reason: unknown }> {}

type SessionUse<A> = (
  session: SessionConnection,
  signal: AbortSignal
) => Promise<A>;

const useConnection = <A>(
  session: ConnectorSessionService,
  lease: SessionReservation,
  use: SessionUse<A>
) =>
  Effect.acquireUseRelease(
    Effect.gen(function* manageReservation() {
      const tag = yield* CurrentQueryTag;

      const fetch = Context.getOrUndefined(
        yield* Effect.context(),
        FetchHttpClient.Fetch
      );

      const reserved = withFetch(
        Layer.succeed(ConnectorSession, session),
        fetch
      );

      return manageSession(ManagedRuntime.make(reserved), tag);
    }),
    (child) =>
      Effect.tryPromise({
        catch: (reason) => new SessionCallbackFailure({ reason }),
        try: (signal) => use(sessionOperations(child, lease), signal),
      }),
    (child) => Effect.promise(() => child.close())
  );

const sessionConfig = (options: SessionOptions): ConnectorSessionConfig =>
  "token" in options
    ? { ...options, token: credential(options.token) }
    : { ...options, privateKey: Redacted.make(options.privateKey) };

const openManagedSession = async <Extras extends object>(
  sessionLayer: () => Layer.Layer<ConnectorSessionService, SessionError>,
  extras: (
    session: ConnectorSessionService,
    managed: ReturnType<typeof manageSession>
  ) => Extras,
  request?: SessionLifecycleOptions
) => {
  const managed = manageSession(ManagedRuntime.make(sessionLayer()));

  const properties = await managed
    .run((session) => Effect.sync(() => extras(session, managed)), request)
    .catch(async (error) => {
      await managed.close();
      throw error;
    });

  const runWith = async <A>(
    reserve: typeof withSessionTransaction,
    use: SessionUse<A>,
    call?: SessionStatementOptions
  ) => {
    let commitStarted = false;

    try {
      return await managed.run(
        (session) =>
          reserve(
            session,
            (lease) => useConnection(session, lease, use),
            () => {
              commitStarted = true;
            }
          ),
        call,
        () => !commitStarted
      );
    } catch (error) {
      throw error instanceof SessionCallbackFailure ? error.reason : error;
    }
  };

  return {
    ...sessionOperations(managed),
    ...properties,
    [Symbol.asyncDispose]: managed.close,
    close: managed.close,
    transaction: <A>(use: SessionUse<A>, call?: SessionStatementOptions) =>
      runWith(withSessionTransaction, use, call),
    withSession: <A>(use: SessionUse<A>, call?: SessionStatementOptions) =>
      runWith(withReservedSession, use, call),
  };
};

/** Log in now. Close the returned session to release its server-side resources. */
export const openSession = (
  options: SessionOptions,
  request?: SessionLifecycleOptions
) =>
  openManagedSession(
    () => withFetch(layer(sessionConfig(options)), options.fetch),
    () => ({}),
    request
  );

/** Open a pool of scoped sessions. Connections are acquired on demand by default. */
export const openPool = (
  options: SessionOptions,
  poolOptions?: SessionPoolOptions,
  request?: SessionLifecycleOptions
) =>
  openManagedSession(
    () =>
      withFetch(poolLayer(sessionConfig(options), poolOptions), options.fetch),
    (session, managed) => {
      const snapshot = poolStats(session);

      return {
        ready: (call?: SessionPoolReadyOptions & SessionLifecycleOptions) =>
          managed.run(() => poolReady(session, call), call),
        stats: () => Effect.runPromise(snapshot),
      };
    },
    request
  );
