# @rc312/effect-snowflake

An [`effect/sql`](https://effect.website/docs/v4/api/effect/sql) `SqlClient` for Snowflake over Apache Arrow ADBC. It provides a pooled client with connection validation and retirement, lossless Arrow-to-row decoding, classified Snowflake errors with sanitized causes, server-side cancellation on fiber interruption, a Snowflake-safe migrator, and a lower-level Arrow surface.

> **Upgrading from 0.3.x?** In 0.4.0, the pooled `effect/sql` `SqlClient` replaces the single-connection `Snowflake` service, and Arrow operations move to `SnowflakeArrow`. See [Migrating from 0.3.x](#migrating-from-03x).

**Contents:** [Install](#install) · [Quick start](#quick-start) · [Queries](#queries) · [Transactions](#transactions) · [Configuration](#configuration) · [Connection pool](#connection-pool) · [Errors](#errors) · [Type mapping](#type-mapping) · [Cancellation and shutdown](#cancellation-and-shutdown) · [Dialect](#dialect) · [Migrations](#migrations) · [Arrow surface](#arrow-surface) · [Custom drivers and tests](#custom-drivers-and-tests) · [Verification status](#verification-status) · [Migrating from 0.3.x](#migrating-from-03x) · [Runnable examples](#runnable-examples) · [Development](#development)

## Install

To try this checkout before publication, run `bun install && bun run --cwd packages/effect-snowflake build` from the repository root. See the [runnable examples](#runnable-examples).

Install the client and its required peers for **Node.js 22.19 or newer**.

```sh
bun add @rc312/effect-snowflake 'effect@^4.1.7' 'apache-arrow@^21.2.0'
```

These packages are sufficient for applications that supply their own driver. See [Custom drivers and tests](#custom-drivers-and-tests).

For the standard driver used by `SnowflakeClient.layer` and `layerConfig`, also install the optional Node driver manager and the Snowflake native shared library. If you are upgrading from 0.4.x with the standard driver, add the manager to your application's runtime dependencies.

```sh
bun add '@apache-arrow/adbc-driver-manager@~0.24.0'
npm install -g @columnar-tech/dbc
dbc install snowflake
```

Key runtime requirements:

- **Driver discovery:** Building the standard client layer loads the Node addon and opens the ADBC database. If the manager is missing, the layer fails with operation `driver.load`. The manager finds `snowflake` via ADBC manifest search. Set `driver` to an absolute library or manifest path, or pass extra directories in `manifestSearchPaths`.
- **`Date` and `Uint8Array` binds:** Require a Snowflake ADBC driver from [adbc-drivers/snowflake](https://github.com/adbc-drivers/snowflake) **go/v1.11.0 or newer**. Older drivers (including the Go driver shipped with `apache/arrow-adbc` through release 23) only accept boolean, integer, float, and string binds and reject other types with ADBC status `NotImplemented`. On older drivers, bind text and cast in SQL (see [Typed binds](#typed-binds)).
- **libuv thread pool:** Every running native call holds a libuv thread. Start Node with `UV_THREADPOOL_SIZE` set to at least `maxConnections + 2` (see [Cancellation and shutdown](#cancellation-and-shutdown)).

## Quick start

`SnowflakeClient.layerConfig` reads configuration through Effect `Config` and provides both `SqlClient.SqlClient` and `SnowflakeClient.SnowflakeClient` (the same underlying client) using the standard ADBC driver:

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Config, Effect } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

// Provides both SqlClient.SqlClient and SnowflakeClient.SnowflakeClient (the
// same client), with the standard ADBC driver.
const SnowflakeLive = SnowflakeClient.layerConfig({
  account: Config.String("SNOWFLAKE_ACCOUNT"),
  authenticator: Config.succeed("auth_jwt"),
  database: Config.String("SNOWFLAKE_DATABASE"),
  privateKey: Config.Redacted("SNOWFLAKE_PRIVATE_KEY"),
  schema: Config.String("SNOWFLAKE_SCHEMA"),
  username: Config.String("SNOWFLAKE_USERNAME"),
  warehouse: Config.String("SNOWFLAKE_WAREHOUSE"),
});

const program = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const minimum = 10;

  return yield* sql<{
    readonly ID: string;
    readonly NAME: string;
  }>`select ID, NAME from ORDERS where AMOUNT > ${minimum}`;
});

Effect.runPromise(program.pipe(Effect.provide(SnowflakeLive)));
```

Use `SnowflakeClient.layer(config)` if you already have a plain config object. Both layers own the connection pool: it is created when the layer is built and closed when the layer's scope closes. Building the client does not open a Snowflake connection unless `warmUp` or `minConnections` requests one (and even then, layer construction does not wait for login or fail if login fails; the first statement reports login errors).

## Queries

Both service tags expose the standard `effect/sql` query API:

- Use `SqlClient.SqlClient` for portable SQL code.
- Use `SnowflakeClient.SnowflakeClient` for Snowflake-specific features (`sql.param`, `client.arrow`, `onDialectOrElse` with a `snowflake` branch). A layer providing only the generic `SqlClient.SqlClient` tag cannot satisfy `SnowflakeArrow` or effects requiring `SnowflakeClient.SnowflakeClient`.

Interpolated values are always bind parameters, never concatenated SQL text: each statement binds a single-row Arrow table with one column per `?` placeholder.

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Effect } from "effect";

const program = Effect.gen(function* () {
  const sql = yield* SnowflakeClient.SnowflakeClient;
  const orders = sql("ORDERS");

  // Multi-row INSERT: ("ID","NAME") VALUES (?,?),(?,?)
  yield* sql`insert into ${orders} ${sql.insert([
    { ID: 1, NAME: "first" },
    { ID: 2, NAME: "second" },
  ])}`;

  // "NAME" = ?
  yield* sql`update ${orders} set ${sql.update({ NAME: "renamed" })} where ID = ${1}`;

  // FROM (VALUES (?,?),(?,?)) AS "DATA"("ID","NAME")
  yield* sql`update ${orders} set NAME = DATA.NAME
    from ${sql.updateValues(
      [
        { ID: 1, NAME: "a" },
        { ID: 2, NAME: "b" },
      ],
      "DATA"
    )}
    where ${orders}.ID = DATA.ID`;

  // "ID" IN (?,?); an empty list compiles to 1=0.
  return yield* sql`select ID, NAME from ${orders} where ${sql.in("ID", [1, 2])}`;
});
```

Additional statement helpers and modifiers:

- `sql.in([])` (the form without a column name) compiles to `IN (SELECT NULL WHERE 1=0)`.
- `sql.and`, `sql.or`, `sql.csv`, `sql.literal`, `sql.unsafe`, `.values`, `.raw` (returns the Arrow `Table`), `.unprepared`, and `sql.reserve` work as in other `effect/sql` drivers. Because ADBC has no separate prepare step, prepared and unprepared statements execute identically.
- **Large bulk inserts:** Every interpolated value in a statement becomes a column in a single Arrow row (e.g. a 1,000-row × 10-column `sql.insert` binds a 10,000-column row). This package enforces no limit, but Snowflake limits statement size and rows per `VALUES` clause (not measured with this driver). Chunk large inserts, or bind a multi-row Arrow table with [`SnowflakeArrow.execute`](#arrow-surface).

### Identifiers and case

`sql("name")` and the `insert`/`update` helpers quote identifiers verbatim (`"name"`), matching other Effect SQL drivers. Snowflake treats quoted identifiers as case-sensitive and folds unquoted identifiers to uppercase:

- A table created as `create table orders (id number)` is stored as `ORDERS` with column `ID`.
- `sql("orders")` will not match it; `sql("ORDERS")` will.
- Result columns arrive in uppercase unless aliased with double quotes in the query.

To use lowercase or camelCase names in TypeScript without quoting everywhere, configure `transformQueryNames` and `transformResultNames`:

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Redacted } from "effect";

const SnowflakeLive = SnowflakeClient.layer({
  account: "myorg-myaccount",
  password: Redacted.make("…"),
  // Result columns ID, NAME → id, name.
  transformResultNames: (name) => name.toLowerCase(),
  // sql("id"), sql.insert({ id: 1 }) → "ID".
  transformQueryNames: (name) => name.toUpperCase(),
  username: "app",
});
```

With `layerConfig`, wrap function-valued fields in `Config.succeed`. Call `sql.withoutTransforms()` to disable both transforms for a block of queries. Note that the alias argument of `sql.updateValues` is never transformed.

### Streams

```ts
import { Effect, Stream } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

const program = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  return yield* sql`select * from EVENTS`.stream.pipe(
    Stream.take(100),
    Stream.runCollect
  );
});
```

> **A stream is not an incremental download.** The ADBC Node driver manager downloads the entire query result in one native call before the first batch is emitted. Streaming decodes and yields that buffered result batch by batch: memory usage is proportional to the full result set, and there is no download back-pressure. Use `LIMIT` or narrower filters for large results.

Stream lifecycle and concurrency rules:

- **Connection ownership:** A stream holds its pooled connection until it finishes or closes. Closing early (`Stream.take`, failure, or interruption) quarantines the connection so it is revalidated before reuse.
- **No overlapping statements on the same connection:** Inside `withTransaction` or `sql.reserve`, issuing another statement while a stream is open on that connection fails immediately with operation `connection.busy` rather than deadlocking on a stream that may never close. Finish or close the stream first (for example, ``Stream.runForEach((row) => sql`…`)`` inside `withTransaction` fails with `connection.busy`).
- **Queued statements:** A statement already waiting for the connection when the stream acquired it waits interruptibly for the stream to end.
- **Ended reservations and transactions:** If a `sql.reserve` scope closes while a stream is still open, the pool retires that connection so the next borrower is not blocked; the stream consumer's next pull fails with `closed`. Statements and `SnowflakeArrow` calls from a fiber that outlives its transaction body fail with `SqlError`, even if they were already queued when the body ended—they can never execute after `COMMIT` on a connection lent to another caller.

## Transactions

```ts
import { Effect } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

const transfer = (from: number, to: number, amount: number) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;

    yield* sql`update ACCOUNTS set BALANCE = BALANCE - ${amount} where ID = ${from}`;
    yield* sql`update ACCOUNTS set BALANCE = BALANCE + ${amount} where ID = ${to}`;
    yield* sql.afterCommit(Effect.logInfo("transfer committed"));
  });

// Wrap the whole workflow; a failure anywhere rolls all of it back.
const program = Effect.flatMap(SqlClient.SqlClient, (sql) =>
  sql.withTransaction(transfer(1, 2, 100))
);
```

`sql.withTransaction` disables autocommit on one pooled connection and commits or rolls back through ADBC. Every statement, `SnowflakeArrow` call, and forked fiber inside the transaction shares that connection (one statement at a time), while work outside uses other connections. `sql.afterCommit` effects run after commit once the connection is returned to the pool, and are discarded on rollback.

Important transaction behaviors:

- **Nested transactions fail:** Snowflake has no savepoints. A nested `withTransaction` fails with `SqlError` (`UnknownError`, operation `transaction.nested`) without running its body. Catching it leaves the outer transaction intact; letting it propagate rolls back the outer transaction.
- **Rollback:** A typed failure, defect, or interruption of the body triggers a rollback. After an acknowledged rollback, the connection is reused (revalidated first if a statement failed during the transaction). A failed rollback is a defect, retires the connection, and—matching `effect/sql`'s `makeWithTransaction`—also turns the body's typed failure into a defect.
- **Failed `COMMIT` has an unknown outcome:** The transaction may or may not have committed, so the caller receives a **non-retryable** `UnknownError` (operation `transaction.commit`), regardless of the underlying native error (preventing generic `isRetryable` retry loops from applying a write twice). Its cause preserves the SQLSTATE, vendor code, and ADBC status (or operation `closed` if cut short by shutdown). The driver attempts a rollback and retires the connection; if that rollback also fails, both errors become defects.
- **Interruption during `COMMIT`:** The fiber waits for `COMMIT` and connection cleanup to finish. Observing an interrupted exit does not mean the transaction rolled back—the write may already be committed.
- **`COMMIT` waits for open streams:** A stream opened inside the transaction by a forked fiber holds the connection, blocking `COMMIT` until it closes. If the client shuts down while `COMMIT` is waiting, the transaction fails with `UnknownError` (operation `transaction.commit`, cause operation `closed`), no `ROLLBACK` is sent, and Snowflake rolls back when the session ends. Always close streams before returning from the transaction body.
- **DDL commits implicitly:** Snowflake automatically commits an open transaction before executing DDL. Keep `CREATE`, `ALTER`, and `DROP` outside `withTransaction`.
- **Interruption during a statement:** The client requests cancellation. If the statement stops within `cancelTimeout` and no sent cancel can still land, the transaction rolls back normally. Otherwise the transaction is **abandoned**: no `ROLLBACK` is sent (the connection is still busy or a cancel may still land), the connection is retired, and Snowflake rolls back when the session ends (at deferred close or session expiry). Either way, nothing commits and the caller sees an interruption, not a defect.
- **`SqlClient.BeginTransaction`:** Ignored.

## Configuration

`SnowflakeClient.SnowflakeClientConfig` configures connection, pool, timeout, tracing, and type-mapping options. Invalid pool values fail `make` with a `SqlError` (operation `options`). Named connection fields override matching keys in `databaseOptions`. Credentials are revealed from `Redacted` only while constructing native database options.

| Field | Default | Description |
| --- | --- | --- |
| `account` | required | Account identifier, for example `myorg-myaccount`. |
| `username` | — | Login user. |
| `password` | — | `Redacted` password. |
| `database` | — | Default database; also sets the `db.namespace` span attribute. |
| `schema` | — | Default schema. |
| `warehouse` | — | Compute warehouse. |
| `role` | — | Role activated for each session. |
| `authenticator` | driver default (`auth_snowflake`) | ADBC authenticator name: `auth_snowflake`, `auth_oauth`, `auth_ext_browser`, `auth_okta`, `auth_jwt`, `auth_mfa`, `auth_pat`, `auth_wif`. Note: these differ from Snowflake SDK authenticator names. |
| `token` | — | `Redacted` token (native `auth_token`). |
| `privateKey` | — | `Redacted` inline PKCS#8 PEM for `auth_jwt`. |
| `privateKeyPass` | — | `Redacted` passphrase for an encrypted inline key. |
| `privateKeyPath` | — | Path to a key file read by the native driver. |
| `driver` | `"snowflake"` | Driver name, or absolute path to a driver library or manifest. |
| `manifestSearchPaths` | — | Extra driver manifest directories, searched before standard locations. |
| `databaseOptions` | — | Additional native driver options; every value must be `Redacted`, including connection URIs. |
| `minConnections` | `0` | Connections kept open. With `0`, connections open on demand. |
| `maxConnections` | `10` | Upper bound on pooled native connections. The cancellation control connection is outside this bound. |
| `connectionTTL` | 45 minutes | Age after which a connection is closed and replaced. |
| `acquireTimeout` | 30 seconds | Bound on waiting for, opening, and validating a lease. Expiry fails with `ConnectionError` (operation `pool.acquire`). Return time can exceed this by up to `cancelTimeout` plus one native close (see [Connection pool](#connection-pool)). |
| `warmUp` | `false` | Open one connection in the background when the client is created; `make` does not wait for it. Login failure is logged, not fatal. |
| `cancelTimeout` | 5 seconds | Bound on waiting for an interrupted statement to stop. Must be positive; an infinite duration waits until the statement returns. |
| `warmUpControlConnection` | `false` | Open the cancellation control session in the background at client creation instead of on the first interruption. Useful when logins exceed `cancelTimeout`. Login failure is logged; the next cancel retries. |
| `statementTimeout` | Snowflake's (two days by default) | Session `STATEMENT_TIMEOUT_IN_SECONDS`, applied to every connection on open. Rounded up to whole seconds, max `604800` (7 days). |
| `exposeRawCause` | `false` | Attach raw native errors to `SqlError` reasons instead of sanitized `SnowflakeError`s. Not applied to `driver.load` or `database.open`, which `AdbcDriver.open` returns already sanitized. |
| `typeMapping` | — | Per-kind result decoding hooks (`SnowflakeTypes.DecodeOptions`). |
| `spanAttributes` | — | Extra attributes added to every statement, Arrow, and transaction span. |
| `transformResultNames` | — | Rename result columns. |
| `transformQueryNames` | — | Rename identifiers in statements. |

Spans include `db.system.name = "snowflake"`, `db.namespace` (when `database` is set), and the compiled SQL with `?` placeholders as `db.query.text` (see [Tracing](#tracing): errors are sanitized, spans are not). Bind values and credentials never appear on spans.

## Connection pool

The client uses `effect/Pool` with a creation TTL (similar to `@effect/sql-mssql`), with Snowflake-specific safety rules:

- **Bounded leases (`acquireTimeout`):** Covers waiting for an idle connection, logging in, and revalidating. Timeout fails with `ConnectionError` (operation `pool.acquire`) without leaking a lease. Returning can take up to `cancelTimeout` (if an interrupted login or validation waits for its native call) plus one native close (rejected connections close before the next attempt to keep `maxConnections` exact).
- **Borrower scope close during checkout:** Stops waiting and requests cancellation of any in-flight validation. The permit is released once validation settles or its cancel wait expires; the borrower gets a `closed` error and no lease.
- **Login failures:** Never fail `make` or `warmUp`. A lease whose login fails receives the classified error immediately (e.g. `AuthenticationError`), not after `acquireTimeout`, and the next lease retries. A hanging login fails the lease at `acquireTimeout` and continues in the background, joining the pool if it eventually succeeds.
- **Connection handshake:** Each new connection runs `ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS` (if `statementTimeout` is set) and `SELECT CURRENT_SESSION()` to capture its session ID for cancellation.
- **Quarantine and revalidation:** Any failed native call or early-closed stream quarantines the connection. Before reuse, the pool runs `SELECT CURRENT_TRANSACTION()`. If a transaction is open, it rolls back (ADBC rollback for driver-opened transactions, SQL `ROLLBACK` after SQL `BEGIN`) and re-checks. Clean connections are reused; anything else is retired.
- **Retirement:** Final and permanent. Connections are retired after a failed revalidation, failed `COMMIT` (even if rollback succeeded), failed `BEGIN`/rollback/autocommit restore, failed native close of a statement or reader, an interrupted statement that missed `cancelTimeout`, or a sent cancel that missed `cancelTimeout`. A retired connection finishes its current lease, is closed immediately when that lease ends (including leases cut short by `acquireTimeout` during revalidation—ensuring Snowflake rolls back any open transaction and releases locks on logout), and is replaced by the pool.
- **Concurrency:** Each connection runs one statement at a time. Statements outside a transaction lease separate connections and run concurrently up to `maxConnections`.
- **Do not use raw SQL `BEGIN`/`COMMIT`:** The pool only checks for open transactions on quarantined connections (checking every lease would add a round trip per query). Opening a transaction via SQL `BEGIN` or `ALTER SESSION SET AUTOCOMMIT = FALSE` on a healthy connection leaves it open for the next borrower. Always use `sql.withTransaction`.
- **Session state is per connection:** Consecutive statements may hit different pooled connections. `USE`, `ALTER SESSION`, session variables, and `TEMPORARY` tables only apply to one connection. Use `sql.reserve`, `withTransaction`, `databaseOptions`, or regular/`TRANSIENT` tables instead.

## Errors

Every failure is an `effect/sql` `SqlError` whose `reason` is classified from the Snowflake error. `reason.operation` is a `SnowflakeOperation` label, `reason.message` is generic (`Snowflake <operation> failed`), and `reason.cause` is a sanitized `SnowflakeError`.

```ts
import { SnowflakeError } from "@rc312/effect-snowflake";
import { Effect } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

const program = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  return yield* sql`select * from ORDERS`;
}).pipe(
  Effect.catchTag("SqlError", (error) => {
    const { cause } = error.reason;

    if (cause instanceof SnowflakeError && cause.sqlState?.startsWith("22")) {
      // A data exception: effect/sql has no reason for it, so it is an
      // UnknownError; the SQLSTATE stays readable here.
      return Effect.succeed([]);
    }

    return Effect.fail(error);
  })
);
```

### The sanitized cause

`SnowflakeError` exposes only validated, fixed-shape metadata:

- `operation`: the `SnowflakeOperation` label.
- `message`: `Snowflake <operation> failed`.
- `sqlState`: five-character `[0-9A-Z]` SQLSTATE, when reported by the driver.
- `vendorCode`: Snowflake error number (e.g. `2003`).
- `code`: ADBC status name (`IO`, `InvalidArguments`, `NotImplemented`, …).
- **Bind/decode details** (for `statement.bind`, `query.read`, `stream.read`): `mappingReason` (`InvalidParameter`, `UnsupportedParameter`, `UnsupportedArrowType`, or `InvalidArrowData`), zero-based `parameterIndex` or `columnIndex`, and `valueKind` (`Date` for invalid dates, `array`, `object`, `function`, `symbol`, or `typed` when a `sql.param(type, value)` cannot be held unchanged). The Arrow type of a typed parameter is not included.

**Redaction guarantee:** No native message, SQL text, bind value, account detail, or raw native error object appears on any error, its `cause`, `toString()`, JSON serialization, or `util.inspect` output. Every field read from a native error is validated against its closed shape and dropped if it does not match. No native rejection is ever left unhandled. This guarantee covers package errors and the package's own log lines; logging configured inside the native driver itself is outside its scope.

> **Spans are not sanitized**; see [Tracing](#tracing).
>
> Setting `exposeRawCause: true` attaches the raw native error instead of `SnowflakeError`. Because raw errors contain SQL text, bind values, and account details, use `exposeRawCause: true` for local debugging only.

### Tracing

Statements and `SnowflakeArrow` calls are traced using Effect's SQL conventions:

- **Span naming:** One `client` span per statement, `.stream`, or `SnowflakeArrow` call, named by the executing fiber's `Statement.SpanNameGenerator`. The default uses `db.namespace` (`database` option), else `server.address[:server.port]` from `spanAttributes`, else `snowflake`.
- **Attributes:** Your `spanAttributes`, `db.system.name = "snowflake"`, `db.namespace`, `effect.sql.method` (`execute`, `executeStream`, … for statements; `arrow.query`, `arrow.execute`, or `arrow.stream` for Arrow), and `db.query.text`.
- **Propagation:** With `Statement.SpanPropagationEnabled`, native work is parented under the span and connection wait time is recorded as `db.client.connection.wait_time_ms`.
- **Transactions:** `withTransaction` emits upstream's `sql.transaction` span with `BEGIN <database>`, `COMMIT <database>`, and `ROLLBACK <database>` child spans.

`db.query.text` contains the compiled SQL with `?` placeholders (or the SQL string passed to `SnowflakeArrow`), **including anything spliced in with `sql.literal`, `sql.unsafe`, or identifier helpers** verbatim. Bind values (`?` parameters and Arrow parameter tables) never appear on spans, and failed spans still record the sanitized `SqlError`. If SQL text must not reach your tracing backend, filter `db.query.text` in your exporter. (In 0.3.x, spans carried no SQL.)

### Classification

The first decisive signal wins: known Snowflake vendor code → SQLSTATE (exact, then class) → ADBC status → fallback. Because Snowflake reuses broad SQLSTATEs, known vendor codes override SQLSTATE. A present SQLSTATE with no matching rule yields `UnknownError` without falling through to ADBC status.

| Signal | Reason | Retryable |
| --- | --- | --- |
| vendor 1003 (syntax), 904 (invalid identifier), 2003 (object does not exist), 2043 | `SqlSyntaxError` | no |
| vendor 3001 (insufficient privileges), 390189 (role not granted) | `AuthorizationError` | no |
| vendor 606 (no active warehouse) | `UnknownError` | no |
| vendor 604 (statement cancelled), 630 (statement or warehouse timeout) | `StatementTimeoutError` | yes |
| vendor 625 (lock waiters exceed limit) | `LockTimeoutError` | yes |
| vendor 100072 (NULL in a NOT NULL column) | `ConstraintError` | no |
| vendor 390100, 390144, 394300–394307, 390303, 390318 (login, JWT, OAuth) | `AuthenticationError` | no |
| vendor 390111, 390112, 390114 (session or token expired) | `ConnectionError` | yes |
| SQLSTATE 08004 (login rejected) | `AuthenticationError` | no |
| SQLSTATE class 08 | `ConnectionError` | yes |
| SQLSTATE class 22 (data exception) | `UnknownError` | no |
| SQLSTATE 23505 | `UniqueViolation` (`constraint: "unknown"`) | no |
| SQLSTATE class 23 | `ConstraintError` | no |
| SQLSTATE class 28 | `AuthenticationError` | no |
| SQLSTATE 40001 | `SerializationError` | yes |
| SQLSTATE 42501 | `AuthorizationError` | no |
| SQLSTATE class 42 | `SqlSyntaxError` | no |
| SQLSTATE 57014 | `StatementTimeoutError` | yes |
| any other SQLSTATE | `UnknownError` | no |
| vendor code without SQLSTATE (client-side driver error) | `UnknownError` | no |
| ADBC `IO` | `ConnectionError` | yes |
| ADBC `Timeout` | `StatementTimeoutError` | yes |
| ADBC `Unauthenticated` / `Unauthorized` | `AuthenticationError` / `AuthorizationError` | no |
| ADBC `AlreadyExists`, `NotFound` | `SqlSyntaxError` | no |
| ADBC `Integrity` | `ConstraintError` | no |
| ADBC `Cancelled`, `InvalidArguments`, `InvalidState`, `InvalidData`, `NotImplemented` | `UnknownError` | no |
| nothing readable | `ConnectionError` while connecting, otherwise `UnknownError` | per reason |

Classification notes:

- **Retryability:** Follows `effect/sql`'s reason classes with one override: a failed `COMMIT` is always a non-retryable `UnknownError` because the commit may have succeeded. Deciding whether to retry a `ConnectionError` or `StatementTimeoutError` on a standalone write is up to the caller. Failed `ROLLBACK` is a defect (never a typed error), and interrupted statements exit with interruption.
- **No message parsing:** Because native messages are never read, `UniqueViolation.constraint` is always `"unknown"`, and vendor code `604` (used for both cancels and some timeouts) cannot be distinguished further.
- **Driver-detected failures** carry a code-less `SnowflakeError`: closed client or ended lease (`UnknownError`, `closed`), nested transaction (`transaction.nested`), busy connection (`connection.busy`), acquire timeout (`ConnectionError`, `pool.acquire`), and invalid config (`options`).
- **Close failures:** Failing to close a statement, reader, connection, or database never overrides the operation's result. The connection is retired and the sanitized error is logged as a warning.

### Operation labels

`SnowflakeOperation` (frozen object; `SnowflakeOperationLabel` is the union of its values):

| Label | Emitted for |
| --- | --- |
| `closed` | A call on a closed client, an ended lease, or a connection closed by shutdown. |
| `connect` | Opening a connection, including its `ALTER SESSION` and `SELECT CURRENT_SESSION()`. |
| `connection.busy` | A statement on a connection whose stream is still open. |
| `connection.close` | Closing a native connection (logged). |
| `connection.validate` | A connection that reported an invalid session ID. |
| `database.close` | Closing the native database (logged). |
| `database.open` | Constructing the native database. |
| `driver.load` | Loading the ADBC driver manager. |
| `execute` | `SnowflakeArrow.execute`. |
| `options` | Invalid configuration. |
| `pool.acquire` | Lease timeout, or too many rejected connections in one lease. |
| `query` | Running a statement. |
| `query.read` | Reading or decoding a collected result. |
| `reader.close` | Releasing a result reader (logged). |
| `statement.bind` | Encoding or binding parameters. |
| `statement.cancel` | A failed cancel request (logged, never returned). |
| `statement.close` | Closing a native statement (logged). |
| `statement.create` | Creating a native statement. |
| `statement.sql` | Setting a statement's SQL text. |
| `stream.read` | Reading or decoding a streamed batch. |
| `transaction.autocommit` | Turning autocommit off (begin) or back on. |
| `transaction.commit` | `COMMIT` (always `UnknownError`: the outcome is unknown). |
| `transaction.nested` | A nested `withTransaction`. |
| `transaction.rollback` | `ROLLBACK`. |
| `transaction.invalidated` | Kept for compatibility; no longer emitted. |

## Type mapping

Results are decoded directly from Arrow without passing through lossy millisecond floats or floating-point decimals. With the Snowflake ADBC driver's default `use_high_precision=true`, every `NUMBER` arrives as Decimal128 and decodes to an exact decimal string.

| Snowflake type (Arrow type) | JavaScript value | Hook |
| --- | --- | --- |
| `NUMBER(p, s)` (Decimal128) | exact decimal string with the type's scale: `"1.50"`, `"-0.05"`, `"12345678901234567890"` | `decimal(unscaled, scale)` |
| `NUMBER(p, 0)` with `use_high_precision=false` (Int64) | `number` when safe, else decimal string | `int64(value)` |
| `FLOAT`; `NUMBER(p, s>0)` with `use_high_precision=false` (Float64) | `number` |  |
| `BOOLEAN` (Bool) | `boolean` |  |
| `VARCHAR` (Utf8) | `string`, verbatim (a leading U+FEFF is preserved) |  |
| `VARIANT`, `OBJECT`, `ARRAY` (Utf8) | JSON text, not parsed |  |
| `GEOGRAPHY`, `GEOMETRY` | GeoJSON text, or `Uint8Array` with a WKB output format |  |
| `BINARY` (Binary) | `Uint8Array` (a copy) |  |
| `UUID` (FixedSizeBinary(16), `arrow.uuid`) | lowercase hyphenated string |  |
| `DATE` (Date32) | `"YYYY-MM-DD"` | `date(epochDays)` |
| `TIME(s)` (Time32/Time64) | `"HH:MM:SS"` plus 0, 3, 6, or 9 fraction digits | `time(nanosecondOfDay)` |
| `TIMESTAMP_NTZ(s)` (Timestamp) | `"YYYY-MM-DDTHH:MM:SS"` plus fraction digits | `timestamp(epochNanoseconds, null)` |
| `TIMESTAMP_LTZ(s)`, `TIMESTAMP_TZ(s)` (Timestamp with zone) | UTC instant: `"YYYY-MM-DDTHH:MM:SS…Z"` | `timestamp(epochNanoseconds, zone)` |
| `NULL` of any type | `null` |  |
| Struct, List, Map (structured types, if sent as Arrow) | plain object, array, array of `[key, value]` |  |
| Dictionary-encoded columns | the decoded value |  |
| Interval, Union | rejected: `SqlError` with operation `query.read` (`stream.read` in streams) |  |

Decoding details:

- **Fractional digits:** Follow the Arrow unit selected by the driver from the column scale (`(scale + 2) / 3`: seconds, milliseconds, microseconds, or nanoseconds) and are never trimmed.
- **Years & timestamp range:** Years outside `0000–9999` use the signed six-digit ISO form. `TIMESTAMP_TZ` preserves the instant (normalized to UTC by the driver) but not the original offset. With default nanosecond timestamps, values outside `1677–2262` overflow inside the native driver; set driver option `max_timestamp_precision` to `microseconds` if you store dates outside that range.
- **Duplicate column names:** The last column wins in row objects; `.values` preserves every column by position.

Override decoding per kind with `typeMapping`; each hook receives the lossless raw value:

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Redacted } from "effect";

const SnowflakeLive = SnowflakeClient.layer({
  account: "myorg-myaccount",
  password: Redacted.make("…"),
  typeMapping: {
    // Timestamps as Date (millisecond precision).
    timestamp: (epochNanoseconds) =>
      new Date(Number(epochNanoseconds / 1_000_000n)),
  },
  username: "app",
});
```

This mapping table is also exported as data (`SnowflakeTypes.resultMapping`), alongside `decodeTable`, `decodeBatch`, and `makeDecoder` for Arrow results.

### Binds

| JavaScript value | Bound as |
| --- | --- |
| `string` | Utf8 |
| `number`, integer within signed 64-bit range (except `-0`) | Int64 |
| finite `number`, fractional or outside signed 64-bit range | Utf8 numeric text, cast to `DOUBLE` in compiled SQL |
| `NaN`, ±`Infinity`, `-0` | Float64 |
| `bigint` within int64 | Int64 |
| `bigint` outside int64 | Utf8 decimal text; Snowflake casts it |
| `boolean` | Bool |
| `Date` (valid) | Timestamp(ms, UTC); requires driver go/v1.11.0+ |
| `null`, `undefined` | null Utf8 value |
| `Uint8Array`, `Int8Array` | Binary (bytes copied); requires driver go/v1.11.0+ |
| `sql.param(type, value)` | that explicit Arrow type |
| anything else (objects, arrays, symbols, functions) | rejected: `SqlError` (`statement.bind`) before any native call |

Bind caveats:

- **Unknown objects are rejected:** Unlike Effect drivers that stringify unknown objects (risking `[object Object]`), this driver rejects them cleanly without echoing the value. Cast explicitly in SQL when the bound type differs from the column type: ``sql`select ${id}::number(38, 0)` ``.
- **Numeric precision:** Integer binds preserve the exact value represented in JavaScript—use `bigint` for integers JavaScript would round before binding. Binding fractional/large finite numbers as text cast to `DOUBLE` avoids the Go driver's 32-bit formatting of Float64 binds. In verbatim `sql.unsafe` queries, write `CAST(? AS DOUBLE)` wherever a text-backed bind needs a floating-point result. Explicit Arrow `Float64` binds via `sql.param` or `SnowflakeArrow` keep their requested type and remain subject to the native driver's formatting precision.

### Typed binds

`SnowflakeClient` provides `sql.param(type, value)` to specify an explicit Arrow type—useful for nanosecond timestamps (Arrow's timestamp builders take milliseconds) or on older drivers that lack `Date` and binary binds:

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Int32, Utf8 } from "apache-arrow";
import { Effect } from "effect";

const program = Effect.gen(function* () {
  const sql = yield* SnowflakeClient.SnowflakeClient;

  return yield* sql`select
    ${sql.param(new Utf8(), "2024-01-01 00:00:00.123456789")}::timestamp_ntz(9) as TS,
    ${sql.param(new Int32(), 7)} as SMALL`;
});
```

Arrow's builders silently coerce or truncate values (for example, `Int32` turns `2 ** 40` into `0` and `"12"` into `12`; `Utf8` turns `5` into `"5"`; `FixedSizeBinary(2)` pads or trims). To prevent silent corruption, `sql.param` reads every value back after building and fails with `InvalidParameter` (operation `statement.bind`, value omitted) unless it round-trips unchanged:

- Pass in-range integers (`bigint` for 64-bit types), numbers (not strings) for numeric types, strings for text, booleans for `Bool`, exact-length `Uint8Array`s for binary, and epoch milliseconds or `Date` for dates/timestamps (`DateDay` must fall on midnight UTC).
- **Timestamps:** Stored as the exact count of their Arrow unit. Whole milliseconds always convert exactly (e.g. `param(new TimestampNanosecond(), 1_700_000_000_001)` stores `1700000000001000000n`, whereas Arrow's own builder can be 64 ns off). Second-precision timestamps require whole seconds, and sub-millisecond fractions are accepted only while the total count stays below 2^53 units. Inside lists and structs, Arrow's builder performs the conversion, so microsecond/nanosecond timestamps there are accepted only below 2^53 units (~104 days past 1970 in nanoseconds); bind those top-level or via an Arrow table instead.
- `Float16`/`Float32` values may round, but cannot overflow. Lists and structs are validated item by item; `Map` and `Union` values cannot be verified and are rejected.

## Cancellation and shutdown

> **Upstream limitation:** The ADBC Node driver manager (`@apache-arrow/adbc-driver-manager` 0.24.0, 0.25.0, and `arrow-adbc` `main` as of November 2026) has **no cancel method** on any JavaScript object. Closing a connection or statement while a call is running does not interrupt it—the native call runs to completion before handles are freed. Although the Snowflake ADBC driver implements `AdbcStatementCancel` and `AdbcConnectionCancel`, Node cannot invoke them.

### What the client does instead

When a fiber executing a statement is interrupted:

1. **Quarantine:** The connection is immediately quarantined.
2. **Server-side cancel via control session:** The client runs `SELECT SYSTEM$CANCEL_ALL_QUERIES(<session id>)` (using the session ID captured at connect time) on a dedicated **control session**. This control session uses the same database options (same user), opens lazily on the first cancel (or at startup with `warmUpControlConnection: true`), is outside `maxConnections`, and runs one cancel at a time. Its login is not cut short by `cancelTimeout`, so a slow first login still finishes and serves subsequent cancels. Failed cancels are logged as warnings (`statement.cancel`) and never returned to the caller. Connections still logging in have no session ID yet and cannot be cancelled this way.
3. **Bounded wait:** The interrupted fiber waits at most `cancelTimeout` for the native call to return.
4. **Outcome:**
   - _Returned in time:_ The connection stays quarantined and is revalidated before reuse; an open transaction rolls back.
   - _Timed out:_ The fiber is released anyway, the connection is retired, and its native close is deferred until the native call eventually returns.
5. **Inside `withTransaction`:** If the statement stopped in time and no sent cancel can still land, the transaction rolls back normally. Otherwise it is abandoned (no `ROLLBACK` sent, connection retired, Snowflake rolls back on session end; see [Transactions](#transactions)).

**Cancel-safety latch:** Because `SYSTEM$CANCEL_ALL_QUERIES` cancels whatever the session is currently running, the client ensures a cancel can never collide with a subsequent query. No cancel is sent once the interrupted call has returned (checked right before sending; requests waiting on the control session's login abort as soon as the call returns). While a cancel could still reach Snowflake, the connection runs nothing else and is not lent out. A sent cancel is waited for up to `cancelTimeout`; if it times out or fails, the connection is retired instead of reused.

### Shutdown

Closing the client layer's scope is bounded by roughly **two `cancelTimeout`s plus native close calls**, regardless of active leases. Because the client maintains its own sequential scope, this order holds even if `SnowflakeClient.make` runs inside a scope with parallel finalizers:

1. New statements immediately fail with operation `closed`.
2. All connections close concurrently without waiting for callers. In-flight statements fail with `closed` and trigger cancellation; open streams release so paused consumers see `closed` on their next pull. Connections whose native calls exceed `cancelTimeout` close in the background once those calls return.
3. The pool shuts down and the control session closes. The native database closes only after the last connection (including any late login) finishes closing—if native work outlasts shutdown, this final step happens after scope closure.

Fibers holding connections are not interrupted; their next call fails with `closed`. A `COMMIT` whose wait is cut short by shutdown fails as a failed `COMMIT` (`UnknownError`, operation `transaction.commit`). Note that native `connection.close()` sends a logout request and may block the JS main thread for that round trip.

### Known issues

- **Hung native calls retain resources until they return:** One libuv thread, native statement/connection handles, the Snowflake session, any downloaded result buffer, and **Node's event loop** (preventing natural process exit, though `process.exit()` works). The server query keeps consuming warehouse credits unless cancelled. Active abandoned connections can temporarily push total native connections above `maxConnections`.
- **libuv thread-pool starvation:** Every native call (`connect`, `execute`, `read`, `commit`, `rollback`) occupies a libuv thread. Node's default pool has 4 threads, shared with `fs`, `dns.lookup`, async `crypto`, and `zlib`. With `maxConnections` long queries running, both the cancel call on the control session and unrelated file/DNS I/O queue behind the queries you are trying to cancel. Set `UV_THREADPOOL_SIZE` to at least `maxConnections + 2` **before Node starts**. The client logs a warning once if the configured size is smaller (read via Effect `Config`, so a custom `ConfigProvider` that does not read the environment makes it assume 4).
- **First-cancel login latency:** Without `warmUpControlConnection`, the control session logs in during the first interruption's `cancelTimeout`. If login exceeds `cancelTimeout`, no cancel is sent for that interruption (logged) and the call is likely abandoned, though the login finishes for later cancels. A control login that hangs forever is never retried. With interactive authenticators (`auth_ext_browser`, `auth_okta`, `auth_mfa`), that login may prompt at interruption time; enable `warmUpControlConnection` to move it to startup.
- **Extra Snowflake session:** One control session per client outside `maxConnections`, kept open after the first cancel (or from startup with `warmUpControlConnection`).
- **Serialized cancels:** Concurrent interruptions queue on the control session. Each cancel's `cancelTimeout` starts when requested, so queued requests can time out before sending (logged), retiring their connections if the statements do not stop on their own.
- **Session-wide cancel scope:** `SYSTEM$CANCEL_ALL_QUERIES` targets the whole session. This is safe because each pooled session runs one call at a time behind the cancel latch, assuming Snowflake only cancels statements running when the cancel executes (not verified live).
- **`statementTimeout` defaults to Snowflake's 2-day limit:** Unless configured on your account, user, or warehouse, `STATEMENT_TIMEOUT_IN_SECONDS` defaults to `172800` ([parameters](https://docs.snowflake.com/en/sql-reference/parameters#statement-timeout-in-seconds)). With `ABORT_DETACHED_QUERY = FALSE` (the default), an uncancelled query keeps running even if your process dies. **Set `statementTimeout`.**
- **Lease timeout overshoot:** A lease can outlast `acquireTimeout` by up to `cancelTimeout` plus one native close (see [Connection pool](#connection-pool)).
- **Unbounded native `close()`:** Native closes are waited for, never cancelled.
- **Interrupting a stream after batch 1:** Because `executeQuery` downloads the whole result up front (see [Streams](#streams)), interrupting during download sends a normal cancel (unverified whether it aborts an already-finished server query's download; expected: no). Once `executeQuery` returns, the server query is already complete and closing the stream only frees the local buffer.
- **Live verification scope:** The live E2E suite verifies same-user second-session cancellation, server error `604`, and client interruption within `cancelTimeout`. It does not test rollback-at-logout after abandoning a native call.

### Ways to improve it

None of the options below are implemented in this package; they document available mitigations and upstream paths:

**(a) Upstream native cancel in the ADBC Node binding.** Snowflake's Go ADBC driver implements `AdbcStatementCancel`, which cancels the call's Go context and asks Snowflake to abort the query (read from source; not run). Exposing it to Node requires a `cancel()` method in `arrow-adbc`'s JS binding. Two locks blocked this: the Rust driver manager's cancel lock ([apache/arrow-adbc#4817](https://github.com/apache/arrow-adbc/issues/4817), fixed in [#4858](https://github.com/apache/arrow-adbc/pull/4858) for ADBC 25) and the Node binding's own statement lock held during `executeQuery`. The standard layer targets driver manager 0.24.x.

Because the `AdbcDriver` seam already prefers a driver-supplied `cancel` (statement first, then connection) over the control session, a future binding can drop in via a custom driver layer (where `cancelStatement` stands in for the missing binding method):

```ts
import { AdbcDriver, SnowflakeClient } from "@rc312/effect-snowflake";
import { Effect, Layer } from "effect";

// Hypothetical: what a future ADBC Node binding would provide.
declare const cancelStatement: (
  statement: AdbcDriver.Statement
) => Promise<void>;

const withCancel = (database: AdbcDriver.Database): AdbcDriver.Database => ({
  close: () => database.close(),
  connect: async () => {
    const connection = await database.connect();
    const createStatement = connection.createStatement.bind(connection);

    return Object.assign(connection, {
      createStatement: async () => {
        const statement = await createStatement();

        return Object.assign(statement, {
          cancel: () => cancelStatement(statement),
        });
      },
    });
  },
});

const CancellingDriver = Layer.effect(
  AdbcDriver.AdbcDriver,
  Effect.map(AdbcDriver.AdbcDriver, (standard) =>
    AdbcDriver.AdbcDriver.of({
      open: (options) => Effect.map(standard.open(options), withCancel),
    })
  )
).pipe(Layer.provide(AdbcDriver.layer));

const SnowflakeLive = SnowflakeClient.layerWithDriver({
  account: "myorg-myaccount",
}).pipe(Layer.provide(CancellingDriver));
```

A seam `cancel` must obey the contract in [Custom drivers and tests](#custom-drivers-and-tests): do not wait for the cancelled call, and resolve only once the cancel can no longer affect a later call.

**(b) Cancel via Snowflake's SQL REST API.** `POST /api/v2/statements/{statementHandle}/cancel` ([SQL API reference](https://docs.snowflake.com/en/developer-guide/sql-api/reference)) needs a statement handle from the SQL API itself—ADBC statements do not expose one while running, and whether the endpoint accepts another client's query ID is unverified. You _can_ run `SELECT SYSTEM$CANCEL_ALL_QUERIES(<session id>)` via `POST /api/v2/statements` without consuming a native thread or extra ADBC login (though `dns.lookup` still uses libuv unless avoided). However, the SQL API only supports OAuth, key-pair JWT, PAT, and WIF ([authenticating](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating)), not passwords or browser SSO. This could be built outside this package as a custom driver layer's connection `cancel`. Unverified: warehouse requirement, latency, and SQL API session accounting.

**(c) Increase `UV_THREADPOOL_SIZE` in the process environment.** libuv sizes its pool once at startup, and Node documents that setting `process.env.UV_THREADPOOL_SIZE` inside the process is not guaranteed to work ([Node CLI](https://nodejs.org/docs/latest-v22.x/api/cli.html#uv_threadpool_sizesize)). Set it before launching Node (or via `ENV UV_THREADPOOL_SIZE=12` in a container):

```sh
UV_THREADPOOL_SIZE=12 node dist/main.js   # maxConnections 10 + 2
```

**(d) Enable `ABORT_DETACHED_QUERY`.** When `TRUE`, Snowflake aborts in-progress queries roughly 5 minutes after client heartbeats stop ([parameters](https://docs.snowflake.com/en/sql-reference/parameters#abort-detached-query)). This protects against process crashes/exits, though probably not abandoned calls while the process stays alive (inferred, unverified). Logout also cancels running queries after a couple of minutes, but deferred close logs out only after the call returns. Set it at the user or account level:

```sql
ALTER USER app SET ABORT_DETACHED_QUERY = TRUE;
```

Do not use `ALTER SESSION` (it applies to only one pooled connection). From source (`adbc-drivers/snowflake` `go/database.go`, `gosnowflake` `auth.go`; not verified live), unrecognized `databaseOptions` are forwarded as login session parameters, so this should apply per session:

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Redacted } from "effect";

const SnowflakeLive = SnowflakeClient.layer({
  account: "myorg-myaccount",
  // Sent as a session parameter at login (unverified against a live account).
  databaseOptions: { ABORT_DETACHED_QUERY: Redacted.make("TRUE") },
  password: Redacted.make("…"),
  username: "app",
});
```

**(e) Set a finite `statementTimeout`.** Works today as a reliable server-side backstop: Snowflake aborts any statement exceeding it (including queue and lock time) whether or not a cancel lands. Pick a value above your longest legitimate query.

### Recommended production settings

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Redacted } from "effect";

// Start Node with UV_THREADPOOL_SIZE=10 or more (maxConnections + 2).
const SnowflakeLive = SnowflakeClient.layer({
  account: "myorg-myaccount",
  authenticator: "auth_jwt",
  maxConnections: 8,
  privateKey: Redacted.make("…"),
  // Bounds server-side work when a cancel never lands.
  statementTimeout: "15 minutes",
  username: "app",
  // The first cancel does not wait for a login.
  warmUpControlConnection: true,
  warehouse: "APP_WH",
});
```

`cancelTimeout` stays at its 5-second default above; increase it if your statements routinely need longer to stop after a cancel (remembering each interrupted fiber can wait that long).

## Dialect

`effect/sql`'s `Statement.Dialect` is a closed union of five built-in dialects, so this client reports `snowflake` outside it:

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Effect } from "effect";

const program = Effect.gen(function* () {
  const sql = yield* SnowflakeClient.SnowflakeClient;

  return yield* sql.onDialectOrElse({
    orElse: () => sql`select now() as T`,
    snowflake: () => sql`select current_timestamp() as T`,
  });
});
```

Dialect behavior:

- `onDialectOrElse` runs `snowflake` when provided, else `orElse`, and never another database's branch.
- On `SnowflakeClient.SnowflakeClient`, `sql.onDialect` and `.returning(…)` (on `insert`, `update`, `updateValues`) are typed `never` because Snowflake has no `RETURNING` (see [No `RETURNING`](#no-returning)).
- Through the generic `SqlClient.SqlClient` tag, upstream types still allow both; at runtime `.returning(…)` throws `ReturningNotSupportedError` while compiling, and `onDialect` without a `snowflake` key throws `DialectNotSupportedError` (both become defects inside Effect). Through the generic tag, `onDialectOrElse` rejects an inline `snowflake` key at compile time, but honors one passed via a variable.

**Upstream `effect/sql` modules that branch on dialect do not work on Snowflake.** None has a `snowflake` branch, so each falls back to SQLite SQL. From reading `effect` 4.1.x's source (not run against Snowflake), these fail:

- `sql/Migrator` (quotes lowercase columns under `withoutTransform`, reads lowercase keys, and runs DDL inside a transaction) → use [`SnowflakeMigrator`](#migrations) instead.
- `sql/SqlModel` insert and update (`RETURNING`).
- SQL backends of `persistence/KeyValueStore`, `persistence/Persistence`, and `persistence/PersistedQueue` (`BLOB`, `ON CONFLICT`, `CREATE INDEX`, `datetime()`).
- `eventlog/SqlEventJournal`, `SqlEventLogServerEncrypted`, and `SqlEventLogServerUnencrypted`.
- `cluster/SqlMessageStorage` and `cluster/SqlRunnerStorage`.

Plain statements, query helpers, streams, `reserve`, `withTransaction`, `SqlResolver`, `SqlSchema`, `SnowflakeMigrator`, and `SnowflakeArrow` are supported.

### No `RETURNING`

Snowflake DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`) has no `RETURNING` or `OUTPUT` clause ([INSERT](https://docs.snowflake.com/en/sql-reference/sql/insert))—statements report affected row counts, never the rows themselves:

- On `SnowflakeClient`, `.returning(…)` on `insert`, `update`, and `updateValues` is a compile-time error (`never`).
- Through generic `SqlClient.SqlClient`, compiling `.returning(…)` throws `SnowflakeClient.ReturningNotSupportedError` (a defect inside Effect); raw `RETURNING` in SQL is a Snowflake syntax error.
- `SqlModel.makeRepository` and `makeResolvers` call `.returning("*")` on insert (defect) and emit `returning *` on update (syntax error), as read from `effect` 4.1.x source.

**Note on Snowflake Scripting `RETURN`:** [`RETURN`](https://docs.snowflake.com/en/sql-reference/snowflake-scripting/return) / `RETURN TABLE(...)` returns a value or result set from a procedure, UDF, or anonymous block—it is not a DML clause and does not automatically know which rows a DML statement modified.

**Workarounds** (not wrapped as package helpers because each requires app-chosen keys or table configuration):

**1. Generate keys in the application, write, then select back (works with this driver).** Use a transaction to read database-generated defaults atomically with the insert:

```ts
import { randomUUID } from "node:crypto";

import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Array, Effect } from "effect";

// sql.insert needs at least one row.
const createOrders = (names: Array.NonEmptyReadonlyArray<string>) =>
  Effect.gen(function* () {
    const sql = yield* SnowflakeClient.SnowflakeClient;
    const rows = Array.map(names, (NAME) => ({ ID: randomUUID(), NAME }));

    return yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`insert into ${sql("ORDERS")} ${sql.insert(rows)}`;

        // CREATED_AT has a column default.
        return yield* sql<{
          readonly ID: string;
          readonly NAME: string;
          readonly CREATED_AT: string;
        }>`select ID, NAME, CREATED_AT from ${sql("ORDERS")}
          where ${sql.in(
            "ID",
            rows.map((row) => row.ID)
          )}`;
      })
    );
  });
```

If the read fails, the transaction rolls back the insert. Snowflake's only table isolation level is `READ COMMITTED` ([transactions](https://docs.snowflake.com/en/sql-reference/transactions)). For numeric keys, use a sequence rather than `IDENTITY`/`AUTOINCREMENT` (whose values cannot be fetched beforehand)—each row below yields a distinct decimal string with no order or gap guarantees ([sequences](https://docs.snowflake.com/en/user-guide/querying-sequences); see [Type mapping](#type-mapping)):

```sql
select ORDER_SEQ.nextval as ID from table(generator(rowcount => 3))
```

For `UPDATE`, select target keys first, then update and re-select inside one transaction; for `DELETE`, read the rows before deleting.

**2. Snowflake Scripting block returning a table (one round trip; unverified with this driver).** Still requires an explicit key such as [`UUID_STRING()`](https://docs.snowflake.com/en/sql-reference/functions/uuid_string):

```sql
DECLARE
  new_id VARCHAR DEFAULT UUID_STRING();
  res RESULTSET;
BEGIN
  INSERT INTO ORDERS (ID, NAME) VALUES (:new_id, 'first');
  res := (SELECT ID, NAME, CREATED_AT FROM ORDERS WHERE ID = :new_id);
  RETURN TABLE(res);
END;
```

Unverified: whether the ADBC driver accepts [anonymous blocks](https://docs.snowflake.com/en/developer-guide/snowflake-scripting/blocks) this way, how results arrive, and whether `?` binds work inside blocks. Never splice user values with `sql.literal`/`sql.unsafe` (and wrapping in `EXECUTE IMMEDIATE $$…$$` turns `?` into literal text, not a bind).

**3. Change tracking (per table; unverified with this driver).** With [change tracking](https://docs.snowflake.com/en/sql-reference/constructs/changes) enabled, `CHANGES` queries what a statement modified by query ID:

```sql
ALTER TABLE ORDERS SET CHANGE_TRACKING = TRUE;  -- once

UPDATE ORDERS SET STATUS = 'shipped' WHERE SHIPPED_AT IS NOT NULL;

SELECT *
FROM ORDERS
  CHANGES(INFORMATION => DEFAULT)
  BEFORE(STATEMENT => LAST_QUERY_ID())
  END(STATEMENT => LAST_QUERY_ID());
```

Run `ALTER TABLE` once outside `withTransaction`. Because `LAST_QUERY_ID()` is session-scoped, run the DML and `SELECT` inside `sql.reserve` or `withTransaction`. Results include `METADATA$ACTION`, `METADATA$ISUPDATE`, and `METADATA$ROW_ID` (updates appear as a `DELETE`/`INSERT` pair with `METADATA$ISUPDATE = TRUE`; see [streams](https://docs.snowflake.com/en/user-guide/streams-intro)). Change tracking adds hidden columns, depends on Time Travel retention, and requires the query ID to be ≤ 14 days old. Because `BEFORE(STATEMENT => …)` means just before statement completion ([AT | BEFORE](https://docs.snowflake.com/en/sql-reference/constructs/at-before)), behavior under concurrent writers and inside uncommitted transactions is unverified.

**4. Why `RESULT_SCAN(LAST_QUERY_ID())` does not help.** [`RESULT_SCAN`](https://docs.snowflake.com/en/sql-reference/functions/result_scan) (and the `->>` pipe operator) returns a DML statement's result set, which is only row counts (e.g. `number of rows inserted`), not the affected rows.

## Migrations

`SnowflakeMigrator` (also exported at `@rc312/effect-snowflake/SnowflakeMigrator`) replaces Effect's generic `Migrator` for Snowflake while keeping upstream migration files and loaders unchanged: modules named `<id>_<name>` with a default export of `Effect<void, unknown, SqlClient>`, loaded via re-exported `fromFileSystem`, `fromGlob`, `fromBabelGlob`, or `fromRecord` (alongside `MigrationError`, `Migration`, `Loader`, and `MigratorOptions`). `run(options)` returns the applied `[id, name]` pairs; `layer(options)` runs migrations when built. It requires only `SqlClient.SqlClient`.

```ts
import { SnowflakeMigrator } from "@rc312/effect-snowflake";
import { Effect, Layer, Schedule } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

const loader = SnowflakeMigrator.fromRecord({
  "1_create_orders": Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;

    yield* sql`create table ORDERS (ID number(38, 0) not null, AMOUNT number(12, 2))`;
  }),
});

// When several instances start at once, all but one fail with `Locked` while
// it migrates; retry, then find nothing pending.
const MigrationsLive = Layer.effectDiscard(
  SnowflakeMigrator.run({ loader }).pipe(
    Effect.retry({
      schedule: Schedule.spaced("10 seconds"),
      times: 30,
      while: (error) =>
        error instanceof SnowflakeMigrator.MigrationError &&
        error.kind === "Locked",
    })
  )
);
```

Provide it with a client layer, for example `MigrationsLive.pipe(Layer.provide(SnowflakeLive))`.

How `SnowflakeMigrator` differs from Effect's generic `Migrator`:

- **Table naming:** `table` (default `effect_sql_migrations`) accepts `table`, `schema.table`, or `database.schema.table`; each segment must match `[A-Za-z_][A-Za-z0-9_$]*` and is upper-cased before quoting (default `EFFECT_SQL_MIGRATIONS` with `MIGRATION_ID NUMBER(38,0)`, `CREATED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()`, `NAME VARCHAR`). Invalid names fail with `MigrationError` `BadState` before sending SQL. Client `transformQueryNames`/`transformResultNames` never apply to migrator queries.
- **No enclosing transaction:** Running inside the same client's `withTransaction` fails with `BadState` before any SQL runs (because DDL would implicitly commit caller writes). Each migration executes individually and is recorded immediately after succeeding. On failure (`Failed`, with the error as `cause`), earlier migrations remain recorded and the failed one is not, **but any DDL it already ran is not rolled back**. Write idempotent migrations (`create … if not exists`) or plan manual recovery.
- **Advisory lock (`<table>_LOCK`):** Created with its single lock row. A runner claims it via conditional `UPDATE` inside a transaction and reads it back on the same connection, storing a random owner token and expiry (`lockTtl`, default 5 minutes). A background fiber attempts renewal and the runner re-checks before each migration and after the last. If held by another runner, `run` fails with `Locked` (unlike upstream returning `[]`, which could let an app boot before migrations finish). The runner attempts to release the lock on exit (success, failure, or interruption); otherwise it expires after `lockTtl`. An empty or malformed lock table fails with `BadState`.
- **Other differences:** `schemaDirectory` is ignored with a warning (no schema dump). `latestMigration({ table })` returns the newest row (`createdAt` as an exact millisecond `Date`). Duplicate IDs fail with `Duplicates` before locking. `MigrationError` messages include only migration ID and name, never SQL or native messages; import defects are attached as `cause`.

**Locking and consistency notes:**

- Locking relies on Snowflake serializing `UPDATE`s on a standard table ([Transactions: resource locking](https://docs.snowflake.com/en/sql-reference/transactions#label-txn-locking)). Creating the lock table together with its row avoids racing inserts where Snowflake does not enforce primary keys.
- Under Snowflake's default `READ_CONSISTENCY_MODE = 'SESSION'`, another session can briefly miss committed rows ([read consistency across sessions](https://docs.snowflake.com/en/sql-reference/transactions#label-read-consistency-across-sessions)), so the runner reads the latest migration inside the lock-claim transaction. Standalone `latestMigration` calls can still be briefly stale across sessions. `READ_CONSISTENCY_MODE = 'GLOBAL'` is an [account parameter](https://docs.snowflake.com/en/sql-reference/parameters#label-read-consistency-mode) with a small per-query cost; the migrator neither checks nor changes it.
- **Lock loss:** A live runner can lose the lock if it cannot renew before `lockTtl` (for example, with `maxConnections: 1`, a migration holding the only connection blocks background renewal). After expiry, another runner can claim the lock and start the same migration on a partly applied schema. Set `lockTtl` above your longest expected migration (this reduces risk but cannot guarantee exclusion after expiry).
- **In-flight migration on lock loss:** Not interrupted, since its DDL may already have partially committed. If it succeeds, it stays recorded and the runner fails with `Locked` (`"The migrations lock was lost to another migrator"`, also used on expiry). Inspect the schema before retrying. Background renewal retries after logging `"Could not extend the Snowflake migrations lock"` on transient errors, and stops after logging `"The Snowflake migrations lock was lost"` once expiry or a different owner is confirmed.

## Arrow surface

`SnowflakeArrow` skips row decoding for bulk workloads: results remain Arrow `Table`s and `RecordBatch`es, and parameters are Arrow tables (one column per `?` in placeholder order). Calls lease a pooled connection or join the active `withTransaction` of the same client, with identical tracing and sanitized `SqlError` classification. SQL text is trusted; always pass data via the parameter table.

```ts
import { SnowflakeArrow } from "@rc312/effect-snowflake";
import { tableFromArrays } from "apache-arrow";
import { Effect, Stream } from "effect";

const program = Effect.gen(function* () {
  // Collect into one Table; an empty result keeps its schema.
  const table = yield* SnowflakeArrow.query(
    "select ?::number(38, 0) as ID",
    tableFromArrays({ id: BigInt64Array.from([9_007_199_254_740_993n]) })
  );

  // Affected rows, or -1 when the driver cannot report them.
  const inserted = yield* SnowflakeArrow.execute(
    "insert into ORDERS (ID) values (?)",
    tableFromArrays({ id: BigInt64Array.from([1n]) })
  );

  const rows = yield* Stream.runFold(
    SnowflakeArrow.stream("select * from ORDERS"),
    () => 0,
    (count, batch) => count + batch.numRows
  );

  return { id: table.getChild("ID")?.get(0), inserted, rows };
});
```

- **Explicit string types:** `tableFromArrays` infers `Dictionary<Int32, Utf8>` for string arrays, and Snowflake ADBC support for dictionary-encoded binds is unverified. Build string columns with `vectorFromArray(values, new Utf8())` instead.
- **Client methods & decoding:** The same operations exist as `client.arrow.query`, `.execute`, and `.stream`. `SnowflakeArrow.stream` shares the full-download buffering and `connection.busy` rules of row streams. Use `SnowflakeTypes.decodeTable(table)` to decode a `Table` into plain row objects.

## Custom drivers and tests

`SnowflakeClient.layerWithDriver` takes a plain config and requires an `AdbcDriver` service. Use `layerConfigWithDriver` for Effect `Config` values. Provide the driver where you assemble your application layers. For example, this composes the same standard driver used by `SnowflakeClient.layer`.

```ts
import { layer as adbcLayer } from "@rc312/effect-snowflake/AdbcDriver";
import { layerWithDriver } from "@rc312/effect-snowflake/SnowflakeClient";
import { Layer } from "effect";

const SnowflakeLive = layerWithDriver({
  account: "myorg-myaccount",
}).pipe(Layer.provide(adbcLayer));
```

Use named subpath imports for tree shaking. Some bundlers retain the whole namespace when importing from the package root. The standard layer loads the manager with Node's module loader when the database opens, so deploy the manager in `node_modules` alongside the server bundle. Applications that control module loading can provide `AdbcDriver.layerFromModule(() => import("@apache-arrow/adbc-driver-manager"))`. Mark the manager as external when bundling that explicit import.

Custom implementations and tests can omit the manager entirely. `SnowflakeClient.make` and both `*WithDriver` layers use your implementation of the structural `AdbcDriver.Database`, `Connection`, and `Statement` interfaces. A custom `open` must return a sanitized `SnowflakeError` on failure.

```ts
import { AdbcDriver, SnowflakeClient } from "@rc312/effect-snowflake";
import { Effect, Layer } from "effect";

declare const database: AdbcDriver.Database;

const TestDriver = Layer.succeed(AdbcDriver.AdbcDriver, {
  open: () => Effect.succeed(database),
});

const SnowflakeTest = SnowflakeClient.layerWithDriver({
  account: "test",
}).pipe(Layer.provide(TestDriver));
```

**Optional native `cancel` seam:** `Statement` and `Connection` may implement `cancel(): Promise<void>`. When present, interruption calls `statement.cancel` first, then `connection.cancel`, bypassing the control session. Contract:

- Called while the target operation is still running, so it must not wait for that operation.
- Must resolve only once the cancel can no longer affect a later call (the connection runs nothing else until then, up to `cancelTimeout`; a pending or rejected cancel retires the connection).
- Never called after the interrupted call has already returned.
- No statement, reader, or connection on that connection is closed natively while `cancel` is still running (the interrupted caller does not wait for those closes; they run once `cancel` settles).

`AdbcDriver.layer` is the standard implementation (it provides no `cancel`).

## Verification status

- **Unit tests** run against a fake ADBC driver with real Arrow IPC data and `AdbcError`s to exercise failure paths, pooling, transactions, migrations, error sanitization, tracing, and cancellation timing.
- **Live E2E suite** ([`e2e/`](e2e)) verifies binds, type mapping, transactions, migrations (including concurrent runners), streaming, cancellation, and shutdown against Snowflake. It does not exercise libuv starvation, every error code in the classification table, or every [RETURNING workaround](#no-returning).

Run `bun run test:e2e:snowflake` from the workspace root after configuring credentials and target database/schema/warehouse via environment variables or the git-ignored package `.env.e2e` file. The runner validates the target session before creating any tables and fails fast on missing settings; use a development schema with table creation privileges (uniquely named test tables are dropped afterward). See [Live E2E checks](examples/README.md#live-e2e-checks) for supported credentials and driver setup.

## Migrating from 0.3.x

0.4.0 removes the single-connection `Snowflake` service. The client is now a pooled `effect/sql` `SqlClient`, and Arrow-level operations live under `SnowflakeArrow`.

| 0.3.x | 0.4.0 |
| --- | --- |
| `Snowflake` service tag | `SnowflakeClient.SnowflakeClient`, or `SqlClient.SqlClient` (the same client) |
| `make(options)` (scoped, standard driver) | `SnowflakeClient.layer(config)`, or `SnowflakeClient.make(config)` with `AdbcDriver.layer` and `Reactivity.layer` provided |
| `makeWithDriver(options)` | `SnowflakeClient.make(config)` (requires `Scope`, `Reactivity`, `AdbcDriver`) |
| `layer(options)`, which **required** `AdbcDriver` | `SnowflakeClient.layerWithDriver(config)`. **Same name, new meaning:** `SnowflakeClient.layer` now provides the standard driver itself |
| `layerConfig(config)`, which required `AdbcDriver` | `SnowflakeClient.layerConfigWithDriver(config)`; `SnowflakeClient.layerConfig` provides the standard driver |
| `layerFrom(acquire)` | Removed. Use `Layer.effectContext` over `SnowflakeClient.make`, or `Layer.succeed(SnowflakeClient.SnowflakeClient, client)` in tests |
| `query(sql, table)` accessor → `Table` | `SnowflakeArrow.query(sql, table)`; for rows, ``sql`…` `` |
| `execute(sql, table)` accessor → `number` | `SnowflakeArrow.execute(sql, table)` |
| `stream(sql, table)` accessor → `RecordBatch`es | `SnowflakeArrow.stream(sql, table)`; for rows, ``sql`…`.stream`` |
| `client.query` / `client.execute` / `client.stream` | `client.arrow.query` / `.execute` / `.stream` |
| `withTransaction(effect, options)` accessor and `client.withTransaction(effect, options)` | `sql.withTransaction(effect)` |
| `client.transaction((session) => …)` | `sql.withTransaction(effect)`. There is no session argument: statements and `SnowflakeArrow` calls inside find the transaction's connection |
| `onOutcome` transaction observer, types `SnowflakeTransactionOptions`, `SnowflakeTransactionOutcome` | Removed, no replacement. Connection reuse is now the pool's decision; use `sql.afterCommit` for work after a commit |
| type `SnowflakeClient` (old interface) | `SnowflakeClient.SnowflakeClient` (the Snowflake-specific SQL service) |
| type `SnowflakeSession` | `SnowflakeArrow.ArrowClient` (closest) |
| type `SnowflakeOptions` | `SnowflakeClient.SnowflakeClientConfig` (same connection fields, plus pool and statement settings; optional fields also accept `undefined`) |
| error channel `SnowflakeError` | `SqlError`. The sanitized `SnowflakeError` is now `error.reason.cause`; `Effect.catchTag("SnowflakeError", …)` becomes `Effect.catchTag("SqlError", …)` |
| `error.operation` | `error.reason.operation` (also `error.reason.cause.operation`) |
| `SnowflakeError` with `operation` and `message` only | Also optional `sqlState`, `vendorCode`, and `code` (ADBC status), each validated, and for bind/decode failures `mappingReason`, `parameterIndex`/`columnIndex`, and `valueKind`. With `exposeRawCause`, `reason.cause` is the raw native error instead |
| An application switch on SQLSTATE classes | `error.reason` is already classified (see [Classification](#classification)); `reason.cause.sqlState` is still there for finer checks |
| Cleanup failures (closing a reader, statement, connection, or database) were defects and invalidated the client | The operation's result stands; the connection is retired and the failure is logged at warning level |
| `transaction.invalidated` (refuse `COMMIT` after a recovered cleanup defect) | No longer emitted; the label is kept |
| Interruption waited, without a bound, for the native call | Interruption triggers best-effort server-side cancellation (`SYSTEM$CANCEL_ALL_QUERIES`) and returns within the client-side `cancelTimeout` deadline; set `statementTimeout` as the server-side backstop if a cancel never lands. See [Cancellation and shutdown](#cancellation-and-shutdown) |
| Closing the scope interrupted and joined in-flight work, without a bound | Shutdown is bounded (about two `cancelTimeout`s). In-flight statements and paused stream consumers see `closed` |
| A failed `COMMIT` reported through `onOutcome` as `unknown` | The caller gets an `UnknownError` (operation `transaction.commit`, not retryable; the cause keeps SQLSTATE and vendor code); the outcome is unknown and the connection is retired and closed |
| Interruption during a successful `COMMIT` could be observed as an interruption | `COMMIT` still finishes before the caller observes the interruption |
| One connection: session state (`USE`, `ALTER SESSION`, session variables, temporary tables) carried across operations | Statements may run on different pooled connections. Use `sql.reserve` or `withTransaction` for one connection, `databaseOptions` for session settings, and regular or transient tables instead of temporary ones |
| Operations on one client were serialized | Statements run concurrently on up to `maxConnections` connections |
| Spans without SQL text | Statement spans carry `db.query.text` (SQL with `?`, including text spliced with `sql.literal`/`sql.unsafe`; never bind values), as in every Effect driver; so do `SnowflakeArrow` spans (the SQL text passed to them) |
| Subpath `@rc312/effect-snowflake/adbc-driver` | Unchanged; also available as `@rc312/effect-snowflake/AdbcDriver`. New subpaths: `./SnowflakeClient`, `./SnowflakeArrow`, `./SnowflakeTypes`, `./SnowflakeMigrator` |
| `AdbcDriver` `Statement` and `Connection` seam types | Unchanged, plus an optional `cancel` |

Rows returned by ``sql`…` `` are plain objects decoded with the [type mapping](#type-mapping) (for example, `NUMBER` columns are exact strings and timestamps are ISO strings, not Arrow values).

## Runnable examples

See the [examples guide](examples/README.md) for environment setup and runnable Node.js programs covering queries, streams, transactions, Arrow, composition, and migrations:

```sh
bun run --cwd packages/effect-snowflake example:check
bun run --cwd packages/effect-snowflake example:query
bun run --cwd packages/effect-snowflake example:stream
bun run --cwd packages/effect-snowflake example:transaction
bun run --cwd packages/effect-snowflake example:arrow
bun run --cwd packages/effect-snowflake example:composition
bun run --cwd packages/effect-snowflake example:migrator
```

## Development

Run from the workspace root:

```sh
bun run --cwd packages/effect-snowflake typecheck   # builds, typechecks, and checks this README's TypeScript blocks
bun run --cwd packages/effect-snowflake test        # unit tests (fake driver) and CLI tests
bun run --cwd packages/effect-snowflake test:coverage
bun run --cwd packages/effect-snowflake test:e2e    # verifies the target first; SNOWFLAKE_E2E=0 skips
bun run lint
```
