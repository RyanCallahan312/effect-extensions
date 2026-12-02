/**
 * Snowflake client for `effect/sql`, over Apache Arrow ADBC and a connection
 * pool.
 *
 * `SnowflakeClient` is a `SqlClient`: tagged-template statements with `?`
 * binds, `sql.insert`/`sql.update`/`sql.in` helpers, row streams, `reserve`,
 * and `withTransaction`. Rows are plain objects decoded losslessly from Arrow
 * (see `SnowflakeTypes`); `client.arrow` is the lower-level Arrow surface
 * (see `SnowflakeArrow`).
 *
 * Identifiers: `sql("my_table")` and the insert/update helpers quote names
 * exactly as given (`"my_table"`), as every Effect driver does. Snowflake
 * treats quoted names as case-sensitive and folds unquoted names to upper
 * case, so a table created as `create table my_table` is `"MY_TABLE"`. Use
 * `transformQueryNames` to map application names (e.g. upper-case them) and
 * `transformResultNames` for result columns, which arrive upper-case unless
 * the query aliased them with quotes.
 *
 * Errors are `SqlError`s whose reason `cause` is a sanitized `SnowflakeError`
 * (operation label, SQLSTATE, vendor code, ADBC status; never native messages,
 * SQL text or bind values) unless `exposeRawCause` is set.
 *
 * @since 0.4.0
 */
import type { DataType } from "apache-arrow";
import { Config, Context, Effect, Exit, Layer, Scope } from "effect";
import type { Duration, Redacted } from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";

import type { AdbcDriver } from "./internal/adbc-driver.ts";
import { layer as driverLayer } from "./internal/adbc-node.ts";
import * as InternalArrow from "./internal/arrow.ts";
import * as Compiler from "./internal/compiler.ts";
import * as Dialect from "./internal/dialect.ts";
import * as Pool from "./internal/pool.ts";
import * as PooledConnection from "./internal/pooled-connection.ts";
import * as Transaction from "./internal/transaction.ts";
import type { ArrowClient } from "./snowflake-arrow.ts";
import type { DecodeOptions } from "./snowflake-types.ts";

/**
 * @since 0.4.0
 */
// oxlint-disable-next-line no-redeclare -- The type below intentionally shares the symbol's name, as in Effect's drivers.
export const TypeId: unique symbol = Symbol.for(
  "@rc312/effect-snowflake/SnowflakeClient"
);

/**
 * @since 0.4.0
 */
export type TypeId = typeof TypeId;

/**
 * A `SqlClient` for Snowflake with typed binds and the Arrow surface.
 *
 * `withTransaction` turns autocommit off on one pooled connection and commits
 * or rolls back through ADBC. Every statement, Arrow call and concurrent fiber
 * inside it uses that connection, one statement at a time. Nested
 * `withTransaction` fails with operation `transaction.nested` (Snowflake has
 * no savepoints) without running the nested effect; catching that error
 * leaves the outer transaction usable. `SqlClient.BeginTransaction` is
 * ignored. Snowflake DDL commits implicitly, so keep DDL out of transactions.
 *
 * A failed body or an interruption rolls back; after an acknowledged rollback
 * the connection is reused. A failed COMMIT fails with an `UnknownError`
 * (operation `transaction.commit`, not retryable, whatever the native failure
 * was; its cause keeps the SQLSTATE and vendor code), because **its outcome
 * is unknown**: the transaction may or may not have committed, and a retry
 * could apply it twice. The driver attempts a rollback and retires the
 * connection either way; it is closed when the transaction ends. If that
 * rollback fails too, both errors become defects. A failed rollback is a defect and retires the
 * connection. Once COMMIT starts, fiber interruption waits for finalization.
 * The caller can observe interruption even though the transaction committed.
 *
 * A row stream holds its connection until it ends or is closed. Inside a
 * transaction (or on a reserved connection), another statement issued while a
 * stream is open fails at once with operation `connection.busy`, instead of
 * waiting for a stream that may never end. The ADBC Node driver downloads a
 * query's whole result in one native call before the first batch is
 * available, so a stream re-chunks a buffered result: memory is proportional
 * to the result, and there is no back-pressure on the download.
 *
 * Interrupting a statement cancels it (see `cancelTimeout`): the interrupted
 * fiber returns once the statement stops, or after `cancelTimeout` at most.
 * Interrupting `withTransaction` while a statement runs rolls back if that
 * statement stopped in time and no cancel sent for it can still land;
 * otherwise the transaction is **abandoned** without a ROLLBACK call, the
 * connection is
 * retired, and Snowflake rolls the transaction back when the session ends at
 * the deferred close (or when the session expires). Either way the result is
 * an interruption, never a defect, and nothing is committed.
 *
 * Snowflake is not one of effect/sql's dialects (`Statement.Dialect` is a
 * closed union), so the client reports dialect `snowflake`:
 * `onDialectOrElse` takes an optional `snowflake` branch and otherwise runs
 * `orElse`, never another database's branch; `onDialect`, which only names
 * effect/sql's five dialects, is typed `never`. Snowflake has no `RETURNING`,
 * so the insert/update helpers have no usable `.returning`.
 *
 * These narrowings are types on `SnowflakeClient` only. Code holding the same
 * client as a plain `SqlClient.SqlClient` still sees upstream's types: there,
 * `.returning(…)` throws `ReturningNotSupportedError` while the statement
 * compiles, and `onDialect` without a `snowflake` key throws
 * `DialectNotSupportedError` (both defects inside an Effect).
 *
 * @since 0.4.0
 */
// oxlint-disable-next-line no-redeclare -- The service tag below intentionally shares this interface's name.
export interface SnowflakeClient extends SqlClient.Base {
  readonly [TypeId]: TypeId;
  readonly config: SnowflakeClientConfig;
  /** The lower-level Arrow surface; see `SnowflakeArrow`. */
  readonly arrow: ArrowClient;
  /**
   * A bind value with an explicit Arrow type instead of the default mapping,
   * e.g. ``sql`select ${sql.param(new Utf8(), "2024-01-01 00:00:00.123456789")}::timestamp_ntz` ``.
   * The value must be stored unchanged (see `SnowflakeTypes.param`); one
   * Arrow would wrap, truncate or convert fails with operation
   * `statement.bind`.
   */
  readonly param: <T extends DataType>(
    type: T,
    value: T["TValue"] | null
  ) => Statement.Fragment;

  /** Insert columns and multi-row `VALUES`; see {@link RecordInsertHelper}. */
  readonly insert: {
    (value: Statement.RecordInsertHelper["value"]): RecordInsertHelper;
    // oxlint-disable-next-line typescript/unified-signatures -- Mirrors the two overloads of Statement.Constructor["insert"] exactly.
    (value: Statement.RecordUpdateHelperSingle["value"]): RecordInsertHelper;
  };

  /** Update a single row; see {@link RecordUpdateHelperSingle}. */
  readonly update: <A extends Statement.RecordUpdateHelperSingle["value"]>(
    value: A,
    omit?: readonly (keyof A)[]
  ) => RecordUpdateHelperSingle;

  /**
   * Update multiple rows from `(VALUES …) AS alias(columns)`, for
   * `UPDATE t SET … FROM ${sql.updateValues(rows, "alias")} WHERE …`; see
   * {@link RecordUpdateHelper}. The alias is not passed through name transforms.
   */
  readonly updateValues: (
    value: Statement.RecordUpdateHelper["value"],
    alias: string
  ) => RecordUpdateHelper;

  /**
   * Not available: it requires a branch for each of effect/sql's five
   * dialects and none for Snowflake. Use
   * `sql.onDialectOrElse({ snowflake: …, orElse: … })`.
   */
  readonly onDialect: never;

  /**
   * Runs `snowflake` when given, otherwise `orElse`. Other dialects' branches
   * are accepted (for code written against `SqlClient`) but never run.
   */
  readonly onDialectOrElse: <
    A,
    B = never,
    C = never,
    D = never,
    E = never,
    F = never,
    G = never,
  >(options: {
    readonly orElse: () => A;
    readonly sqlite?: () => B;
    readonly pg?: () => C;
    readonly mysql?: () => D;
    readonly mssql?: () => E;
    readonly clickhouse?: () => F;
    readonly snowflake?: () => G;
  }) => A | G;
}

/**
 * `sql.insert(…)` on Snowflake: usable inside a statement
 * (``sql`INSERT INTO t ${sql.insert(rows)}` ``), without `.returning`.
 * @since 0.4.0
 */
export interface RecordInsertHelper extends Statement.RecordInsertHelper {
  /** Not available: Snowflake has no `RETURNING`; read rows back with a `SELECT`. */
  readonly returning: never;
}

/**
 * `sql.updateValues(…)` on Snowflake, without `.returning`.
 * @since 0.4.0
 */
export interface RecordUpdateHelper extends Statement.RecordUpdateHelper {
  /** Not available: Snowflake has no `RETURNING`; read rows back with a `SELECT`. */
  readonly returning: never;
}

/**
 * `sql.update(…)` on Snowflake, without `.returning`.
 * @since 0.4.0
 */
export interface RecordUpdateHelperSingle
  extends Statement.RecordUpdateHelperSingle {
  /** Not available: Snowflake has no `RETURNING`; read rows back with a `SELECT`. */
  readonly returning: never;
}

/**
 * The dialect a Snowflake compiler reports at runtime (`compiler.dialect`),
 * outside `Statement.Dialect`'s closed union.
 * @since 0.4.0
 */
// oxlint-disable-next-line no-redeclare -- The type below intentionally shares the constant's name.
export const SnowflakeDialect: Dialect.SnowflakeDialect =
  Dialect.SnowflakeDialect;

/**
 * @since 0.4.0
 */
export type SnowflakeDialect = Dialect.SnowflakeDialect;

/**
 * Thrown while compiling `.returning(…)`, reachable only through the generic
 * `SqlClient` type.
 * @since 0.4.0
 */
export const { ReturningNotSupportedError } = Compiler;

/**
 * Thrown by `onDialect` without a `snowflake` branch, reachable only through
 * the generic `SqlClient` type.
 * @since 0.4.0
 */
export const { DialectNotSupportedError } = Dialect;

/**
 * @since 0.4.0
 */
// oxlint-disable-next-line no-redeclare -- The service tag intentionally shares the interface's name, as in Effect's drivers.
export const SnowflakeClient = Context.Service<SnowflakeClient>(
  "@rc312/effect-snowflake/SnowflakeClient"
);

/**
 * Connection, pool, and statement settings. Named connection fields override
 * `databaseOptions`; credentials are revealed only while constructing the
 * native database options.
 * @since 0.4.0
 */
export interface SnowflakeClientConfig {
  /** Snowflake account identifier, for example `myorg-myaccount`. */
  readonly account: string;
  /** Login user. Some native authentication methods obtain identity elsewhere. */
  readonly username?: string | undefined;
  /** Login password. */
  readonly password?: Redacted.Redacted<string> | undefined;
  /** Default database for unqualified names; also the span `db.namespace`. */
  readonly database?: string | undefined;
  /** Default schema within the selected database. */
  readonly schema?: string | undefined;
  /** Compute warehouse used to execute queries. */
  readonly warehouse?: string | undefined;
  /** Snowflake role to activate for each session. */
  readonly role?: string | undefined;
  /** ADBC authentication name; the driver defaults to `auth_snowflake`. These differ from SDK authenticator names. */
  readonly authenticator?:
    | "auth_snowflake"
    | "auth_oauth"
    | "auth_ext_browser"
    | "auth_okta"
    | "auth_jwt"
    | "auth_mfa"
    | "auth_pat"
    | "auth_wif"
    | undefined;
  /** Authentication token, passed as the native `auth_token` option. */
  readonly token?: Redacted.Redacted<string> | undefined;
  /** Inline PKCS#8 PEM used with `auth_jwt`. */
  readonly privateKey?: Redacted.Redacted<string> | undefined;
  /** Passphrase for an encrypted inline PKCS#8 PEM. */
  readonly privateKeyPass?: Redacted.Redacted<string> | undefined;
  /** Path to a native-driver-supported private-key file; not inline PEM. */
  readonly privateKeyPath?: string | undefined;
  /** Driver name or absolute library/manifest path. Defaults to `snowflake`. */
  readonly driver?: string | undefined;
  /** Additional driver manifest directories, searched before standard locations. */
  readonly manifestSearchPaths?: readonly string[] | undefined;
  /** Advanced native options. Redact every value, including connection URIs. */
  readonly databaseOptions?:
    | Readonly<Record<string, Redacted.Redacted<string>>>
    | undefined;

  /** Connections kept open. Defaults to `0`: connections open on demand. */
  readonly minConnections?: number | undefined;
  /** Upper bound on native connections. Defaults to `10`. */
  readonly maxConnections?: number | undefined;
  /** Age after which a connection is closed and replaced. Defaults to 45 minutes. */
  readonly connectionTTL?: Duration.Input | undefined;
  /**
   * Bound on waiting for, opening, and validating a lease. Defaults to 30
   * seconds; expiry fails with a `ConnectionError`, operation `pool.acquire`.
   * The lease can return later than this by up to `cancelTimeout` (an
   * interrupted handshake or revalidation waits for its native call that
   * long) plus one native close (a rejected connection is closed before the
   * next attempt).
   */
  readonly acquireTimeout?: Duration.Input | undefined;
  /**
   * Open one connection in the background when the client is made; `make`
   * does not wait for it. A failed handshake is logged and tolerated: a later
   * lease connects again. Defaults to `false`.
   */
  readonly warmUp?: boolean | undefined;
  /**
   * Bound on waiting for an interrupted statement, like mssql's
   * `cancelTimeout`. Defaults to 5 seconds; must be positive (infinite waits
   * until the statement returns).
   *
   * The ADBC Node driver cannot cancel a running call, so an interruption
   * (or closing the client) asks Snowflake to cancel it with
   * `SYSTEM$CANCEL_ALL_QUERIES(<session>)` from a separate control session
   * (opened on first use, outside `maxConnections`), then waits up to this
   * long for the native call to return. In time: the connection is
   * revalidated before reuse (an open transaction is rolled back). Not in
   * time: the interrupted fiber is released anyway and the connection is
   * retired and closed in the background once the native call returns; until
   * then it keeps a libuv thread, a Snowflake session, and Node's event loop
   * busy. A failed cancel is only logged (operation `statement.cancel`).
   *
   * The control session's login is not bounded by this wait: a login slower
   * than `cancelTimeout` still completes and serves later cancels. No cancel
   * is sent once the statement returned, and the connection runs nothing
   * else until no cancel for its session can still arrive; a cancel sent and
   * not completed within this bound retires the connection.
   */
  readonly cancelTimeout?: Duration.Input | undefined;
  /**
   * Open the control session used for cancels while the client is made, in
   * the background, instead of on the first interruption. Useful when logins
   * take longer than `cancelTimeout` (key-pair, SSO, distant regions): the
   * first cancel then does not wait for a login. A failed login is logged and
   * the next cancel tries again. Defaults to `false`.
   */
  readonly warmUpControlConnection?: boolean | undefined;
  /**
   * Session `STATEMENT_TIMEOUT_IN_SECONDS`, set on every connection when it
   * opens. Rounded up to whole seconds, at most 604800. Unset keeps the
   * account/user/warehouse value (Snowflake's default is two days).
   *
   * The only bound on server-side work when a cancel never lands (the cancel
   * failed or was starved, or the process exited first): Snowflake keeps
   * running a statement whose client went away until this timeout.
   */
  readonly statementTimeout?: Duration.Input | undefined;
  /**
   * Put the raw native error on `SqlError` reasons instead of the sanitized
   * `SnowflakeError`. Raw errors can contain SQL text, bind values, and
   * account details. Defaults to `false`. Not applied to `driver.load` and
   * `database.open` failures: `AdbcDriver.open` already returns them
   * sanitized.
   */
  readonly exposeRawCause?: boolean | undefined;
  /** Per-kind result decoding overrides; see `SnowflakeTypes.DecodeOptions`. */
  readonly typeMapping?: DecodeOptions | undefined;

  /** Extra attributes for every statement, Arrow and transaction span. */
  readonly spanAttributes?:
    | Readonly<Record<string, string | number | boolean>>
    | undefined;
  /** Rename result columns, e.g. `(name) => name.toLowerCase()`. */
  readonly transformResultNames?: ((name: string) => string) | undefined;
  /** Rename identifiers in statements, e.g. `(name) => name.toUpperCase()`. */
  readonly transformQueryNames?: ((name: string) => string) | undefined;
}

/**
 * The Snowflake statement compiler: `?` placeholders, `"`-quoted identifiers,
 * multi-row `VALUES` for `sql.insert`, and `FROM (VALUES …) AS alias(columns)`
 * for `sql.updateValues`. `.returning(…)` throws while compiling: Snowflake
 * has no `RETURNING`. Its `dialect` is `snowflake` at runtime (typed
 * `Statement.Dialect`, which cannot name it; see {@link SnowflakeDialect}).
 * @since 0.4.0
 */
export const makeCompiler: (
  transform?: (name: string) => string
) => Statement.Compiler = Compiler.makeCompiler;

// Statement.make's required "no row transform" argument.
const noRowTransform = undefined;

type SnowflakeConstructor = Pick<
  SnowflakeClient,
  "insert" | "onDialect" | "onDialectOrElse" | "update" | "updateValues"
>;

// The value implements both clients; the two service requirements stay distinct.
type Client = SnowflakeClient & SqlClient.SqlClient;

// The members `SnowflakeClient` narrows, over an upstream constructor. Applied
// to every constructor the client exposes (itself and `withoutTransforms()`).
const snowflakeMembers = (
  constructor: Statement.Constructor
): SnowflakeConstructor => {
  const { insert, update, updateValues } = constructor;

  return {
    // SAFETY: types only: upstream's helper, whose `returning` the type hides and the compiler rejects.
    insert: insert as SnowflakeClient["insert"],
    // SAFETY: typed `never` so that no call typechecks; Snowflake's version throws without a `snowflake` branch.
    onDialect: Dialect.onDialect as never,
    onDialectOrElse: Dialect.onDialectOrElse,
    // SAFETY: types only: upstream's helper, whose `returning` the type hides and the compiler rejects.
    update: update as SnowflakeClient["update"],
    // SAFETY: types only: upstream's helper, whose `returning` the type hides and the compiler rejects.
    updateValues: updateValues as SnowflakeClient["updateValues"],
  };
};

const spanAttributesOf = (config: SnowflakeClientConfig) => {
  const attributes: [string, unknown][] = [
    ...Object.entries(config.spanAttributes ?? {}),
    ["db.system.name", "snowflake"],
  ];

  if (config.database !== undefined) {
    attributes.push(["db.namespace", config.database]);
  }

  return attributes;
};

/**
 * Make a pooled client. Fails only for invalid options or a driver/database
 * that cannot load, never because a handshake failed (see `warmUp`). Logs a
 * warning once when `maxConnections + 2` exceeds `UV_THREADPOOL_SIZE` (4 when
 * unset): every running native call holds a libuv thread, so cancels could
 * queue behind the statements they cancel.
 *
 * Closing the scope is bounded by about two `cancelTimeout`s plus the native
 * close calls, whatever leases are outstanding: new statements fail with
 * operation `closed`; statements in flight fail with `closed` and are
 * cancelled; open streams are released (a consumer still holding one sees
 * `closed` on its next pull). The native database closes after every pooled
 * and control connection closes, even if a login or call is still draining
 * when the scope returns. A COMMIT still waiting for its connection (e.g.
 * behind a stream a forked fiber left open) fails as a failed COMMIT
 * without running. A connection whose native call did not return in
 * time is closed in the background when it does; until then its libuv
 * thread, native handles and Snowflake session stay allocated and Node's
 * event loop stays alive (so the process does not exit on its own), and the
 * statement keeps running server-side unless the cancel landed, up to
 * `statementTimeout`.
 * @since 0.4.0
 */
export const make = Effect.fnUntraced(function* makeClient(
  config: SnowflakeClientConfig
): Effect.fn.Return<
  Client,
  SqlError,
  Scope.Scope | Reactivity.Reactivity | AdbcDriver
> {
  const pool = yield* Pool.make(config);
  const compiler = makeCompiler(config.transformQueryNames);
  const spanAttributes = spanAttributesOf(config);

  const transformRows =
    config.transformResultNames === undefined
      ? undefined
      : Statement.defaultTransforms(config.transformResultNames).array;

  // End the face before returning the connection, even in a parallel scope.
  const acquirer = Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* acquireLease() {
      const scope = yield* Scope.fork(yield* Effect.scope, "sequential");

      return yield* Scope.provide(
        restore(pool.acquire).pipe(
          Effect.flatMap((pooled) => PooledConnection.lease(pooled))
        ),
        scope
      ).pipe(
        Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause)))
      );
    })
  );

  const client = yield* SqlClient.make({
    acquirer,
    compiler,
    driver: "snowflake",
    spanAttributes,
    transformRows,
  });

  const { transactionService } = client;
  const getConnection = Transaction.connection(acquirer, transactionService);

  // SAFETY: `TypeId` is the unique symbol; the object literal only widens it.
  const snowflake: Client = Object.assign(client, {
    ...snowflakeMembers(client),
    [TypeId]: TypeId as TypeId,
    arrow: InternalArrow.make(getConnection, spanAttributes),
    config,
    param: Compiler.param,
    withTransaction: Transaction.make(pool, transactionService, spanAttributes),
    // Drop both name transforms and retain Snowflake's dialect and helper overrides.
    withoutTransforms(this: Client) {
      const statement = Statement.make(
        getConnection,
        compiler.withoutTransform,
        spanAttributes,
        noRowTransform
      );

      // Spread first, as upstream does: `statement`'s own `unsafe` (no row
      // transform) must win over the transforming client's.
      const plain: Client = Object.assign(statement, {
        ...this,
        ...statement,
        ...snowflakeMembers(statement),
        withoutTransforms: () => plain,
      });

      return Object.assign(plain, { safe: plain });
    },
  });

  return Object.assign(snowflake, { safe: snowflake });
});

const layerFrom = <E>(
  acquire: Effect.Effect<
    Client,
    E,
    Scope.Scope | Reactivity.Reactivity | AdbcDriver
  >
) =>
  acquire.pipe(
    Effect.map((client) =>
      Context.make(SnowflakeClient, client).pipe(
        Context.add(SqlClient.SqlClient, client)
      )
    ),
    Layer.effectContext,
    Layer.provide(Reactivity.layer)
  );

/**
 * Provide `SnowflakeClient` and `SqlClient` (the same client), with
 * `Reactivity` provided and `AdbcDriver` left to the caller.
 * @since 0.4.0
 */
export const layerWithDriver = (
  config: SnowflakeClientConfig
): Layer.Layer<SqlClient.SqlClient | SnowflakeClient, SqlError, AdbcDriver> =>
  layerFrom(make(config));

/**
 * As {@link layerWithDriver}, reading the config when the layer is built.
 * @since 0.4.0
 */
export const layerConfigWithDriver = (
  config: Config.Wrap<SnowflakeClientConfig>
): Layer.Layer<
  SqlClient.SqlClient | SnowflakeClient,
  Config.ConfigError | SqlError,
  AdbcDriver
> => layerFrom(Effect.flatMap(Config.unwrap(config), make));

/**
 * Provide `SnowflakeClient` and `SqlClient` with the standard ADBC driver.
 * @since 0.4.0
 */
export const layer = (
  config: SnowflakeClientConfig
): Layer.Layer<SqlClient.SqlClient | SnowflakeClient, SqlError> =>
  layerWithDriver(config).pipe(Layer.provide(driverLayer));

/**
 * As {@link layer}, reading the config (a `Config` or a record of `Config`
 * fields) when the layer is built.
 * @since 0.4.0
 */
export const layerConfig = (
  config: Config.Wrap<SnowflakeClientConfig>
): Layer.Layer<
  SqlClient.SqlClient | SnowflakeClient,
  Config.ConfigError | SqlError
> => layerConfigWithDriver(config).pipe(Layer.provide(driverLayer));
