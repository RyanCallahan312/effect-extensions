# @rc312/effect-snowflake

An [`effect/sql`](https://effect.website/docs/v4/api/effect/sql) `SqlClient` for Snowflake over Apache Arrow ADBC. It has a connection pool with validation and retirement, lossless Arrow-to-row decoding, Snowflake error classification with sanitized causes, cancellation on interruption, and a lower-level Arrow surface.

Version 0.4.0 replaces the 0.3.x single-connection `Snowflake` service. See [Migrating from 0.3.x](#migrating-from-03x).

## Install

```sh
bun add @rc312/effect-snowflake effect@^4.1.2 apache-arrow@^21.1.0
```

`effect` and `apache-arrow` are peer dependencies. Use Node.js 22.19 or newer. This is a server-only package with a native dependency: it bundles the ADBC driver manager (`@apache-arrow/adbc-driver-manager` 0.24.x), but the Snowflake ADBC driver is a shared library you install separately:

```sh
npm install -g @columnar-tech/dbc
dbc install snowflake
```

The client loads the driver named `snowflake` through ADBC's manifest search. Set `driver` to an absolute path to a driver library or manifest, or add directories with `manifestSearchPaths`. Importing the package does not load the native addon; the first connection does.

Binding a `Date` or a `Uint8Array` needs a Snowflake driver from [adbc-drivers/snowflake](https://github.com/adbc-drivers/snowflake) **go/v1.11.0 or newer**. Older drivers, including the Go driver that shipped with apache/arrow-adbc up to release 23, accept only boolean, integer, float and string binds, and reject the others with ADBC status `NotImplemented`. On those drivers, bind text and cast in SQL (see [Typed binds](#typed-binds)).

Every running native call holds a libuv thread. Start Node with `UV_THREADPOOL_SIZE` at least `maxConnections + 2`; see [Cancellation and shutdown](#cancellation-and-shutdown).

## Quick start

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

`SnowflakeClient.layer(config)` takes a plain config object instead. Both layers own the pool: it is opened when the layer is built and closed with the layer's scope. Making the client does not open a connection unless `warmUp` or `minConnections` asks for one (either way it does not wait for that login), and it does not fail because a login failed; the first statement reports that.

## Queries

`SnowflakeClient` is a `SqlClient`, so the usual `effect/sql` API applies. Interpolated values are bind parameters, never SQL text: each statement binds one Arrow row with one column per `?`.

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

`sql.in([])` (the form without a column) compiles to `IN (SELECT NULL WHERE 1=0)`. `sql.and`, `sql.or`, `sql.csv`, `sql.literal`, `sql.unsafe`, `.values`, `.raw` (the Arrow `Table`), `.unprepared` and `sql.reserve` work as in every `effect/sql` driver. ADBC has no separate prepare step, so prepared and unprepared statements run the same way.

All values of one statement become a single Arrow row, so a 1,000-row × 10-column `sql.insert` binds a 10,000-column row. The package enforces no limit, but Snowflake limits statement size and the rows of one `VALUES` clause (these limits have not been measured with this driver); chunk large inserts, or bind a multi-row Arrow table through [`SnowflakeArrow.execute`](#arrow-surface).

### Identifiers and case

`sql("name")` and the insert/update helpers quote identifiers exactly as given (`"name"`), as every Effect driver does. Snowflake treats quoted identifiers as case-sensitive and folds unquoted ones to upper case. So a table created as `create table orders (id number)` is `ORDERS` with column `ID`; `sql("orders")` does not find it, and `sql("ORDERS")` does. Result columns arrive in upper case unless the query aliases them with a quoted name.

Map names in both directions with `transformQueryNames` and `transformResultNames`:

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

With `layerConfig`, wrap function-valued fields in `Config.succeed`. `withoutTransforms()` drops both transforms. The alias of `sql.updateValues` is not transformed.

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

**A stream is not an incremental download.** The ADBC Node driver manager downloads a query's whole result in one native call before the first batch is available. A stream then decodes and emits that buffered result batch by batch: memory is proportional to the whole result, and there is no back-pressure on the download. Use `LIMIT` or narrower queries for large results.

A stream holds its connection until it ends or is closed. Closing it early (`Stream.take`, failure, interruption) quarantines the connection, which is revalidated before it is lent again. Inside a transaction, or on a `sql.reserve` connection, another statement issued while a stream on that connection is open fails at once with operation `connection.busy`. It does not wait for a stream that may never end. Consume or close the stream first; for example, ``Stream.runForEach((row) => sql`…`)`` inside `withTransaction` fails this way. A statement that was already waiting for the connection when the stream took it (started concurrently) waits for the stream to end; that wait can be interrupted, and it ends with `closed` if the client closes. A statement from a fiber that outlives its reservation or transaction fails with `closed`, even if it was already waiting for the connection when the lease ended: it never runs on a connection lent to someone else.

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

`withTransaction` turns autocommit off on one pooled connection and commits or rolls back through ADBC. Every statement, `SnowflakeArrow` call and forked fiber inside it uses that connection, one statement at a time; work outside it uses other connections. `sql.afterCommit` effects run after the commit, once the connection is back in the pool, and are discarded on rollback.

- **Nested transactions fail.** Snowflake has no savepoints. A nested `withTransaction` fails with a `SqlError` (`UnknownError`, operation `transaction.nested`) without running its effect. Catching that error leaves the outer transaction usable; not catching it rolls the outer one back.
- **Rollback.** A typed failure, defect or interruption of the body rolls back. After an acknowledged rollback the connection is reused, revalidated first if a statement failed during the transaction. A failed rollback is a defect, retires the connection, and, as `effect/sql`'s `makeWithTransaction` does, also turns the body's typed failure into a defect.
- **A failed COMMIT has an unknown outcome.** The transaction may or may not have committed, so the caller gets an `UnknownError` (operation `transaction.commit`), which is **not retryable**, whatever the native failure was: an IO error or a cancelled COMMIT would otherwise be a retryable `ConnectionError` or `StatementTimeoutError`, and a generic retry on `isRetryable` could apply the transaction twice. The cause keeps the SQLSTATE, vendor code and ADBC status (a COMMIT cut short by client shutdown has a cause with operation `closed`). The driver attempts a rollback and retires the connection either way; it is closed as soon as the transaction ends. If that rollback fails too, both errors become defects. Once COMMIT starts it finishes, and an interruption that arrives meanwhile is not observed.
- **COMMIT waits for the connection.** A stream opened inside the transaction by a forked fiber and left open holds the connection, and COMMIT waits for it to end. Closing the client ends that wait without running the COMMIT: the transaction fails with `UnknownError` (operation `transaction.commit`, cause operation `closed`), no ROLLBACK is sent, and Snowflake rolls the transaction back when the session ends. End or close streams before the body returns.
- **DDL commits implicitly.** Snowflake commits the open transaction before a DDL statement runs. Keep `CREATE`/`ALTER`/`DROP` out of `withTransaction`.
- **Interruption during a statement.** The statement is cancelled. If it stops within `cancelTimeout` the transaction is rolled back normally. Otherwise the transaction is **abandoned**: no ROLLBACK is sent (the connection is still busy), the connection is retired, and Snowflake rolls the transaction back when the session ends (when the connection is closed in the background, or when the session expires). It is abandoned the same way when the statement stopped in time but the cancel that was sent for it failed or did not complete within `cancelTimeout` (it might still land, so the session runs nothing more). Either way nothing is committed, and the result is an interruption, not a defect.
- `SqlClient.BeginTransaction` is ignored.

## Configuration

`SnowflakeClient.SnowflakeClientConfig`. Invalid pool values fail `make` with a `SqlError` (operation `options`). Named connection fields override the same keys in `databaseOptions`. Credentials are revealed only while the native database options are built.

| Field | Default | Description |
| --- | --- | --- |
| `account` | required | Account identifier, for example `myorg-myaccount`. |
| `username` | — | Login user. |
| `password` | — | `Redacted` password. |
| `database` | — | Default database; also the span attribute `db.namespace`. |
| `schema` | — | Default schema. |
| `warehouse` | — | Compute warehouse. |
| `role` | — | Role for each session. |
| `authenticator` | driver default (`auth_snowflake`) | ADBC authentication name: `auth_snowflake`, `auth_oauth`, `auth_ext_browser`, `auth_okta`, `auth_jwt`, `auth_mfa`, `auth_pat`, `auth_wif`. These differ from the Snowflake SDK names. |
| `token` | — | `Redacted` token (native `auth_token`). |
| `privateKey` | — | `Redacted` inline PKCS#8 PEM for `auth_jwt`. |
| `privateKeyPass` | — | `Redacted` passphrase of an encrypted inline key. |
| `privateKeyPath` | — | Path to a key file the native driver reads. |
| `driver` | `"snowflake"` | Driver name, or absolute path to a driver library or manifest. |
| `manifestSearchPaths` | — | Extra driver manifest directories, searched first. |
| `databaseOptions` | — | Further native options; every value `Redacted`, including connection URIs. |
| `minConnections` | `0` | Connections kept open. With `0`, connections open on demand. |
| `maxConnections` | `10` | Upper bound on pooled native connections. The control connection used for cancels is outside this bound. |
| `connectionTTL` | 45 minutes | Age after which a connection is closed and replaced. |
| `acquireTimeout` | 30 seconds | Bound on waiting for, opening and validating a lease. Expiry fails with `ConnectionError`, operation `pool.acquire`. The lease can return up to `cancelTimeout` plus one native close later (see [Connection pool](#connection-pool)). |
| `warmUp` | `false` | Open one connection in the background when the client is made; `make` does not wait for it. A failed login is logged, not fatal. |
| `cancelTimeout` | 5 seconds | Bound on waiting for an interrupted statement to stop. Must be positive; an infinite duration waits until the statement returns. |
| `warmUpControlConnection` | `false` | Open the control session used for cancels in the background when the client is made, instead of on the first interruption. Useful when logins take longer than `cancelTimeout`. A failed login is logged; the next cancel tries again. |
| `statementTimeout` | Snowflake's (two days by default) | Session `STATEMENT_TIMEOUT_IN_SECONDS`, set on every connection when it opens. Rounded up to whole seconds, at most 604800. |
| `exposeRawCause` | `false` | Put the raw native error on `SqlError` reasons instead of the sanitized `SnowflakeError`. Not applied to `driver.load` and `database.open` failures, which `AdbcDriver.open` returns already sanitized. |
| `typeMapping` | — | Per-kind result decoding hooks (`SnowflakeTypes.DecodeOptions`). |
| `spanAttributes` | — | Extra attributes on every statement, Arrow and transaction span. |
| `transformResultNames` | — | Rename result columns. |
| `transformQueryNames` | — | Rename identifiers in statements. |

Spans carry `db.system.name = "snowflake"`, `db.namespace` when `database` is set, and, as in every Effect driver, the compiled SQL with `?` placeholders as `db.query.text` (see [Tracing](#tracing): errors are sanitized, spans are not). Bind values and credentials never appear on spans.

## Connection pool

The pool is `effect/Pool` with a creation TTL, as in `@effect/sql-mssql`, plus the following.

- **Leases** are bounded by `acquireTimeout`, which covers waiting for a free connection, logging in and revalidating. On expiry the lease fails with `ConnectionError` (operation `pool.acquire`), and nothing stays checked out. The lease can return later than `acquireTimeout` by up to `cancelTimeout` (a login or revalidation cut short waits that long for its native call) plus one native close (a rejected connection is closed before the next attempt, which keeps `maxConnections` exact).
- **Login failures** do not fail `make`, and `warmUp` tolerates them. A lease whose login fails gets the classified error immediately (for example `AuthenticationError` for a rejected password), not after the timeout. The next lease tries again. A login that hangs fails the lease at `acquireTimeout` and keeps running in the background; the connection joins the pool if it succeeds.
- **Each connection** runs `ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS` when `statementTimeout` is set, then `SELECT CURRENT_SESSION()`. The session id is used for cancellation.
- **Quarantine.** A connection is quarantined after any failed native call, and when a stream is closed before its end. Before it is lent again it runs `SELECT CURRENT_TRANSACTION()`. If a transaction is open, the pool rolls it back (ADBC rollback when the driver opened it, SQL `ROLLBACK` after a SQL `BEGIN`) and checks again. A connection with no open transaction is reused; anything else retires it.
- **Retirement** is final. A connection is retired after a failed revalidation, a failed COMMIT (even when the rollback succeeded), a failed BEGIN, rollback or autocommit restore, a failed native close of a statement or reader, an interrupted statement that did not stop within `cancelTimeout`, and a cancel that was sent and did not complete within `cancelTimeout`. A retired connection finishes its current lease and is never lent again, even if a validation query on it succeeded (for example, when releasing that query's statement failed). It is closed as soon as that lease ends, including a lease cut short by `acquireTimeout` while revalidating, (a retired session may still hold an open transaction and its locks; Snowflake rolls it back at logout), and the pool replaces it.
- **One statement at a time per connection.** Statements outside a transaction each lease their own connection, so they can run concurrently up to `maxConnections`.
- **Use `withTransaction`, not SQL `BEGIN`/`COMMIT`.** The pool checks for an open transaction only on quarantined connections; checking every lease would cost a round trip per statement. A transaction opened with SQL `BEGIN` (or `ALTER SESSION SET AUTOCOMMIT = FALSE`) on a healthy connection stays open, and the next statement leased that connection runs inside it.
- **Session state does not follow you across statements.** Consecutive statements may run on different connections. `USE`, `ALTER SESSION`, session variables and temporary tables apply to one connection only. Use `sql.reserve` (one connection for a scope), `withTransaction`, `databaseOptions`, or regular or transient tables instead.

## Errors

Every failure is an `effect/sql` `SqlError`. Its `reason` is one of `effect/sql`'s reason classes, chosen from the Snowflake error. `reason.operation` is a `SnowflakeOperation` label, `reason.message` is generic (`Snowflake query failed`), and `reason.cause` is a sanitized `SnowflakeError`.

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

`SnowflakeError` carries only:

- `operation`: the `SnowflakeOperation` label;
- `message`: `Snowflake <operation> failed`;
- `sqlState`: the SQLSTATE, when the driver reported one (five characters `[0-9A-Z]`);
- `vendorCode`: the Snowflake error number, for example `2003`;
- `code`: the ADBC status name (`IO`, `InvalidArguments`, `NotImplemented`, …);
- for a bind or decode failure (operations `statement.bind`, `query.read`, `stream.read`): `mappingReason` (`InvalidParameter`, `UnsupportedParameter`, `UnsupportedArrowType` or `InvalidArrowData`), the zero-based `parameterIndex` or `columnIndex`, and `valueKind`: `Date` (invalid), `array`, `object`, `function` or `symbol` for an unsupported value, or `typed` for a `sql.param(type, value)` the type cannot hold unchanged. These are fixed names and integers; the Arrow type of a typed parameter is not included.

No native message, SQL text, bind value, account detail or native error object appears on any error, its `cause`, its `toString`, its JSON, or `util.inspect` output. Only these validated fields are read from the native error, and each is dropped unless it matches its shape. Bind and decode errors name a parameter or column position and a value kind (fields above), never the value. No native failure is ever left as an unhandled promise rejection (which would print the raw message and, by default, end the process). This guarantee covers errors and the driver's own log lines only; logging configured inside the native driver is outside it.

**Spans are not sanitized**; see [Tracing](#tracing).

`exposeRawCause: true` replaces the cause with the raw native error. Raw errors contain SQL text, bind values and account details, so use it for local debugging only.

### Tracing

Spans follow Effect's SQL drivers, and `SnowflakeArrow` calls are traced exactly like statements:

- one `client` span per statement, `.stream` or `SnowflakeArrow` call, named by upstream `Statement.spanName`: `db.namespace` (the `database` option), else a `server.address[:server.port]` you set in `spanAttributes`, else `snowflake`;
- attributes: your `spanAttributes`, `db.system.name = "snowflake"`, `db.namespace`, `effect.sql.method` (`execute`, `executeStream`, … for statements; `arrow.query`, `arrow.execute` or `arrow.stream`), and the SQL text as `db.query.text`;
- with `Statement.SpanPropagationEnabled`, native work is parented under the span and the wait for a connection is recorded as `db.client.connection.wait_time_ms`;
- `withTransaction` adds the upstream `sql.transaction` span with `BEGIN <database>`, `COMMIT <database>` and `ROLLBACK <database>` children.

`db.query.text` is the statement with `?` placeholders, or the text passed to `SnowflakeArrow`, **including anything spliced in with `sql.literal`, `sql.unsafe` or identifier helpers**, verbatim. Bind values (`?` parameters and Arrow parameter tables) never appear on a span. A failed span ends with the same sanitized `SqlError` the caller gets, so its SQL text is on the span's attributes only, never in the error. If SQL text must not reach your tracing backend, filter `db.query.text` in your exporter. (0.3.x spans carried no SQL.)

### Classification

The first decisive signal wins: a known vendor code, then the SQLSTATE (exact code, then class), then the ADBC status, then a fallback. Snowflake reuses broad SQLSTATEs, so a known vendor code overrides its SQLSTATE. A present SQLSTATE with no rule gives `UnknownError`; it never falls through to the ADBC status.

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

Retryability is `effect/sql`'s, from the reason class, with one override: a failed COMMIT is always an `UnknownError` (not retryable), whatever its signal, because it may have committed. Retrying a `ConnectionError` or `StatementTimeoutError` on a single write outside a transaction that may have run is the caller's decision, as with every Effect driver. A failed ROLLBACK is a defect, never a typed error, so its retryability does not arise, and an interrupted statement reports an interruption, not an error. Snowflake reports constraint names only in message text, which is never read, so `UniqueViolation.constraint` is always `"unknown"`. 604 is used both for a cancel and for some timeouts, and cannot be told apart without the message.

Failures the driver detects itself carry a code-less `SnowflakeError`: a closed client or ended lease (`UnknownError`, operation `closed`), a nested transaction (`transaction.nested`), a busy connection (`connection.busy`), an acquire timeout (`ConnectionError`, `pool.acquire`), invalid options (`options`).

Failures while closing a statement, reader, connection or database do not fail the operation. The operation's own result stands, the connection is retired, and the sanitized error is logged at warning level.

### Operation labels

`SnowflakeOperation` (a frozen object; `SnowflakeOperationLabel` is the union of its values):

| Label | Emitted for |
| --- | --- |
| `closed` | A call on a closed client, an ended lease, or a connection closed by shutdown. |
| `connect` | Opening a connection, including its `ALTER SESSION` and `SELECT CURRENT_SESSION()`. |
| `connection.busy` | A statement on a connection whose stream is still open. |
| `connection.close` | Closing a native connection (logged). |
| `connection.validate` | A connection that reported an invalid session id. |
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
| `transaction.commit` | COMMIT (always `UnknownError`: the outcome is unknown). |
| `transaction.nested` | A nested `withTransaction`. |
| `transaction.rollback` | ROLLBACK. |
| `transaction.invalidated` | Kept for compatibility; no longer emitted. |

## Type mapping

Results are decoded from Arrow without going through millisecond floats or float decimals. With the Snowflake driver's default `use_high_precision=true`, every `NUMBER` arrives as a decimal and decodes to an exact string.

| Snowflake type (Arrow type) | JavaScript value | Hook |
| --- | --- | --- |
| `NUMBER(p, s)` (Decimal128) | exact decimal string with the type's scale: `"1.50"`, `"-0.05"`, `"12345678901234567890"` | `decimal(unscaled, scale)` |
| `NUMBER(p, 0)` with `use_high_precision=false` (Int64) | `number` when safe, else decimal string | `int64(value)` |
| `FLOAT`; `NUMBER(p, s>0)` with `use_high_precision=false` (Float64) | `number` |  |
| `BOOLEAN` (Bool) | `boolean` |  |
| `VARCHAR` (Utf8) | `string`, exactly as stored (a leading U+FEFF is kept) |  |
| `VARIANT`, `OBJECT`, `ARRAY` (Utf8) | JSON text, not parsed |  |
| `GEOGRAPHY`, `GEOMETRY` | GeoJSON text, or `Uint8Array` with a WKB output format |  |
| `BINARY` (Binary) | `Uint8Array` (a copy) |  |
| `UUID` (FixedSizeBinary(16), `arrow.uuid`) | lowercase hyphenated string |  |
| `DATE` (Date32) | `"YYYY-MM-DD"` | `date(epochDays)` |
| `TIME(s)` (Time32/Time64) | `"HH:MM:SS"` plus 0, 3, 6 or 9 fraction digits | `time(nanosecondOfDay)` |
| `TIMESTAMP_NTZ(s)` (Timestamp) | `"YYYY-MM-DDTHH:MM:SS"` plus fraction digits | `timestamp(epochNanoseconds, null)` |
| `TIMESTAMP_LTZ(s)`, `TIMESTAMP_TZ(s)` (Timestamp with zone) | the UTC instant, `"YYYY-MM-DDTHH:MM:SS…Z"` | `timestamp(epochNanoseconds, zone)` |
| `NULL` of any type | `null` |  |
| Struct, List, Map (structured types, if the driver sends them as Arrow) | plain object, array, array of `[key, value]` |  |
| Dictionary-encoded columns | the decoded value |  |
| Interval, Union | rejected: `SqlError` with operation `query.read` (`stream.read` in streams) |  |

Fraction digits follow the Arrow unit the driver picks from the column scale (`(scale + 2) / 3`: seconds, milliseconds, microseconds, nanoseconds) and are never trimmed. Years outside 0000–9999 use the signed six-digit ISO form. `TIMESTAMP_TZ` keeps the instant but not the original offset: the driver normalizes it to UTC before decoding. With the driver's default nanosecond timestamps, values outside the years 1677–2262 overflow inside the driver; set the driver option `max_timestamp_precision` to `microseconds` if you store them.

When a result has duplicate column names, the last column wins in row objects; `.values` keeps every column by position.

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

The same table is exported as data (`SnowflakeTypes.resultMapping`), along with the decoders (`decodeTable`, `decodeBatch`, `makeDecoder`) for Arrow results.

### Binds

| JavaScript value | Bound as |
| --- | --- |
| `string` | Utf8 |
| `number`, safe integer | Int64 |
| other `number` (fraction, ≥ 2^53, `NaN`, ±`Infinity`, `-0`) | Float64 |
| `bigint` within int64 | Int64 |
| `bigint` outside int64 | Utf8 decimal text; Snowflake casts it |
| `boolean` | Bool |
| `Date` (valid) | Timestamp(ms, UTC); needs driver go/v1.11.0+ |
| `null`, `undefined` | a null Utf8 value |
| `Uint8Array`, `Int8Array` | Binary (bytes copied); needs driver go/v1.11.0+ |
| `sql.param(type, value)` | that Arrow type |
| anything else (objects, arrays, symbols, functions) | rejected: `SqlError` with operation `statement.bind`, before any native call |

Other Effect drivers turn unknown objects into strings. This one rejects them, because stringifying could bind `[object Object]`, and the error must not echo the value. Cast in SQL when the bound type is not the column type: ``sql`select ${id}::number(38, 0)` ``.

### Typed binds

`SnowflakeClient` adds `param(type, value)` for an explicit Arrow type. Use it for nanosecond timestamps (Arrow's timestamp builders take milliseconds), or on drivers that predate Date and binary binds:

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

Arrow's builders convert instead of failing (an `Int32` given `2 ** 40` stores `0`; given `"12"` stores `12`; a `Utf8` given `5` stores `"5"`; a `FixedSizeBinary(2)` pads or cuts), so `param` reads every value back after building it and fails with `InvalidParameter` (operation `statement.bind`, no value in the error) unless it is stored unchanged. Give integers within the type's range (`bigint` for 64-bit types), numbers rather than strings for numeric types, strings for text, booleans for `Bool`, `Uint8Array`s of the exact width for binary, and epoch milliseconds or a `Date` for dates and timestamps (a `DateDay` value must fall on midnight UTC). A timestamp parameter is stored as the exact count of its unit: whole milliseconds always convert exactly (`param(new TimestampNanosecond(), 1_700_000_000_001)` stores `1700000000001000000n`; Arrow's own builder would store a value 64 ns off), a timestamp in seconds needs whole seconds, and a fraction of a millisecond is accepted only while the count stays below 2^53 units. Inside lists and structs Arrow's builder does the conversion, so microsecond and nanosecond timestamps there are accepted only below 2^53 units (about 104 days after 1970 in nanoseconds); bind such values top-level or as an Arrow table instead. `Float16`/`Float32` values may round, but not overflow. Lists and structs are checked item by item; `Map` and `Union` values cannot be checked and are rejected.

## Cancellation and shutdown

**The ADBC Node driver manager cannot cancel a statement.** Its JavaScript binding (`@apache-arrow/adbc-driver-manager` 0.24.0 and 0.25.0, and arrow-adbc `main` at the time of writing, November 2026) has no cancel method on any object. Closing a connection or statement while a call runs does not interrupt the call: it runs to completion, and its native handles are freed afterwards. The Snowflake ADBC driver itself implements `AdbcStatementCancel` and `AdbcConnectionCancel`, but nothing in Node can call them.

### What the client does instead

When a fiber running a statement is interrupted:

1. The connection is quarantined.
2. Snowflake is asked to cancel the statement with `SELECT SYSTEM$CANCEL_ALL_QUERIES(<session id>)`, sent from a separate **control session**. The session id is read with `SELECT CURRENT_SESSION()` when each connection opens. The control session logs in through the same database options as the pool, so it is the same user. It is opened on the first cancel (or when the client is made, with `warmUpControlConnection`), belongs to the client, is outside `maxConnections`, and runs one cancel at a time. Its login is not cut short by `cancelTimeout`: a slow login still completes and serves later cancels. A failed cancel is logged at warning level (operation `statement.cancel`) and never reaches the caller. Nothing is cancelled while a connection is still logging in (it has no session id yet).
3. The interrupted fiber waits at most `cancelTimeout` for the native call to return.
4. **Returned in time:** the connection stays quarantined and is revalidated before reuse; an open transaction is rolled back. **Not in time:** the fiber is released anyway, the connection is retired, and its native close is deferred until the call returns.
5. **Inside `withTransaction`:** if the statement returned in time and no cancel sent for it can still land, the transaction is rolled back normally. Otherwise it is abandoned: no ROLLBACK is sent, the connection is retired, and Snowflake rolls the transaction back when the session ends (see [Transactions](#transactions)).

`SYSTEM$CANCEL_ALL_QUERIES` cancels whatever the session is running when it executes, so a cancel must never meet the next statement on that session. No cancel is sent once the interrupted call has returned (checked at the moment it would be sent; a request still waiting for the control session's login stops as soon as the call returns). Until no cancel for a session can still reach the server, that connection starts no native call and the pool lends it to nobody. A cancel that was already sent is waited for (at most `cancelTimeout`); one sent and not completed in time, or that failed, might still land later, so the connection is retired instead of reused.

### Shutdown

**Shutdown** (closing the layer's scope) is bounded by about two `cancelTimeout`s plus the native close calls, whatever leases are outstanding. The order below holds even when `SnowflakeClient.make` runs in a scope that closes its finalizers in parallel: the client keeps its own sequential scope.

1. New statements fail with operation `closed`.
2. Every connection closes concurrently, without waiting for its holder. A statement in flight fails with `closed` and is cancelled; open streams are released, and a consumer still holding one sees `closed` on its next pull. A connection whose call does not return within `cancelTimeout` is closed in the background once it does.
3. The pool shuts down, outstanding cancel requests finish, the control session closes, and the database closes.

Fibers holding connections are not interrupted; their next call fails with `closed`. A COMMIT whose wait is ended by shutdown is reported as a failed COMMIT (`UnknownError`, operation `transaction.commit`), so its outcome is unknown. Native `connection.close()` sends a logout request and may block the JavaScript main thread for that round trip.

### Known issues

- **A call that never returns in time keeps its resources until it does:** one libuv thread, the native statement and connection handles, the Snowflake session, the downloaded result's memory, and **Node's event loop**, so the process does not exit on its own (`process.exit()` still works). The server-side statement keeps running and using warehouse credits, unless the cancel landed. While abandoned connections are still open, the number of native connections can exceed `maxConnections` by that many.
- **Thread-pool starvation.** Every running native call (connect, execute, read, commit, rollback) holds a libuv threadpool thread. The pool has 4 threads by default and is shared with `fs`, `dns.lookup`, async `crypto` and `zlib`. With `maxConnections` long statements running, the cancel itself (it runs on the control session, also through native calls) and every file or DNS operation queue behind the statements the cancel is meant to stop. Set `UV_THREADPOOL_SIZE` to at least `maxConnections + 2` in the environment **before Node starts** (see [Ways to improve it](#ways-to-improve-it)). The client logs one warning when the setting is smaller. It reads the value through Effect's `Config`, so a `ConfigProvider` that does not read the environment makes it assume 4.
- **The first cancel pays a login.** Without `warmUpControlConnection`, the control session logs in at the first interruption, inside that cancel's `cancelTimeout`. A login slower than that sends no cancel for that interruption (logged), so the call is probably abandoned; the login still completes and serves later cancels. A control login that never completes is never retried: every later cancel waits on it and sends nothing. With interactive authenticators (`auth_ext_browser`, `auth_okta`, `auth_mfa`) that login may prompt the user at the moment of the first interruption; `warmUpControlConnection` moves it to client start.
- **One extra Snowflake session per client**, outside `maxConnections`, for as long as the client is open after the first cancel (or from the start, with `warmUpControlConnection`).
- **Cancels run one at a time.** Concurrent interruptions queue for the control session. Each request is bounded by its own `cancelTimeout`, counted from when it was made, so a request that waited behind others can time out before it is sent (logged); its statement is then cancelled only if it stops by itself in time, and otherwise its connection is retired.
- **The cancel's scope is the whole session, not one statement.** `SYSTEM$CANCEL_ALL_QUERIES` cancels everything the session is running. That is the interrupted statement only because a pooled session runs one native call at a time, and because of the latch described above: nothing is sent after the call returned, and the session runs nothing else until a sent cancel has completed. This relies on a cancel affecting only statements running when it executes, which has not been verified against a live account.
- **`statementTimeout` is unset by default.** Then Snowflake's `STATEMENT_TIMEOUT_IN_SECONDS` applies, which is 172800 seconds (two days) unless your account, user or warehouse sets less ([parameters](https://docs.snowflake.com/en/sql-reference/parameters#statement-timeout-in-seconds)). When a cancel never lands (it failed, was starved, or the process exited first), that timeout is the only bound on server-side work: by default (`ABORT_DETACHED_QUERY = FALSE`) a statement keeps running when its client goes away. **Set `statementTimeout`.**
- **A lease can outlast `acquireTimeout`** by up to `cancelTimeout` (an interrupted login or revalidation waits that long for its native call) plus one native close (see [Connection pool](#connection-pool)).
- **A native `close()` that never returns is unbounded.** Closes are never cancelled, only waited for: the caller releasing a retired connection, and shutdown for idle connections, wait for them.
- **Interrupting a stream after its first batch cancels nothing server-side.** The whole result is downloaded inside `executeQuery`, before the first batch is available (see [Streams](#streams)). Interrupting during that download is a normal cancel; whether it stops a download whose query has already finished on the server has not been verified (expected: it does not). Once `executeQuery` returned, the server query is done, and closing the stream only releases the buffered result.
- **Real Snowflake behaviour is unverified.** None of this has run against a live account (see [Verification status](#verification-status)): that a second session of the same user may cancel the first without extra grants (Snowflake documents that "a user can cancel their own running SQL operations", [SYSTEM$CANCEL_ALL_QUERIES](https://docs.snowflake.com/en/sql-reference/functions/system_cancel_all_queries)); how quickly the blocked native call then returns; that it fails with error 000604 / SQLSTATE 57014 (classified as `StatementTimeoutError`; under interruption the caller never sees it); and that Snowflake rolls back an abandoned transaction at logout.

### Ways to improve it

None of the following is implemented. They are options, with what each would take.

**(a) Native cancel in the ADBC Node binding (upstream).** The Snowflake ADBC driver's `AdbcStatementCancel` cancels the running call's context, and its Go client then asks the server to abort the query (read from source; not run). Reaching it from Node needs a `cancel()` method in arrow-adbc's JavaScript binding, which today has none. Two locks stand in the way. The Rust driver manager's cancel waited for the operation it should interrupt ([apache/arrow-adbc#4817](https://github.com/apache/arrow-adbc/issues/4817)); that was fixed by [#4858](https://github.com/apache/arrow-adbc/pull/4858) in ADBC release 25. The Node binding also holds its own statement lock for the whole `executeQuery`, so a binding-level cancel would have to bypass that lock as well. This package bundles driver manager 0.24.x and would need to move to a release with both changes.

The `AdbcDriver` seam already prefers a driver-supplied `cancel` (the statement's, then the connection's) over the control session, so such a binding would drop in through a custom driver layer. In this sketch `cancelStatement` stands for the missing binding method; nothing like it exists today:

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

A seam `cancel` must follow the contract in [Custom drivers and tests](#custom-drivers-and-tests): it must not wait for the call it cancels, and it must resolve only once the cancel can no longer affect a later call.

**(b) Cancel through Snowflake's SQL REST API.** `POST /api/v2/statements/{statementHandle}/cancel` cancels a statement ([SQL API reference](https://docs.snowflake.com/en/developer-guide/sql-api/reference)), but the handle comes from the SQL API's own response to submitting that statement. Statements run through ADBC have no such handle here: the Node binding cannot read the driver's last query id, and the driver records it only after the statement returns. Whether that endpoint accepts the query id of a statement submitted by another client is unverified. What the API can do is run `SELECT SYSTEM$CANCEL_ALL_QUERIES(<session id>)` as an ordinary statement (`POST /api/v2/statements`), with the same privilege rule as today. Compared with the control session, this needs no native call and no extra ADBC login, so it does not wait for a native thread. It still resolves the host with `dns.lookup`, which uses the libuv threadpool, unless the lookup is avoided. The SQL API accepts only OAuth, key-pair JWT, programmatic access token and workload identity federation authentication ([authenticating](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating)), not passwords or browser SSO, so it could only serve some configurations. It could be built today, outside this package, as a connection seam `cancel` in a custom driver layer like the one above (the layer would also have to learn each connection's session id). Unverified: whether the cancel statement needs a warehouse there, its latency, and how SQL API sessions count.

**(c) A larger libuv thread pool (your side).** libuv sizes its pool once, when it is first used, which for Node is usually during start-up, before any user code runs. Node documents that assigning `process.env.UV_THREADPOOL_SIZE` from inside the process "is not guaranteed to work" ([Node CLI](https://nodejs.org/docs/latest-v22.x/api/cli.html#uv_threadpool_sizesize)). A library therefore cannot fix it, and a `node --import` preload that assigns it is not a reliable substitute. Set it in the environment of the process:

```sh
UV_THREADPOOL_SIZE=12 node dist/main.js   # maxConnections 10 + 2
```

In a container image, `ENV UV_THREADPOOL_SIZE=12` does the same.

**(d) `ABORT_DETACHED_QUERY`.** With `TRUE`, Snowflake aborts in-progress queries "approximately 5 minutes after client heartbeats are no longer received" ([parameters](https://docs.snowflake.com/en/sql-reference/parameters#abort-detached-query)). That covers a process that exits or dies while a statement runs and no cancel landed. It probably does not cover an abandoned call while the process is alive: the native call is still waiting on the server, so the client has not gone away (inferred, unverified). Logging out also cancels a session's running queries after a couple of minutes (same page), but the deferred close logs out only after the call has returned. The parameter can be set for the user or the account:

```sql
ALTER USER app SET ABORT_DETACHED_QUERY = TRUE;
```

`ALTER SESSION` does not help here, because session settings apply to one pooled connection only (see [Connection pool](#connection-pool)). The Snowflake ADBC driver passes database options it does not recognise to its Go client as session parameters for the login (adbc-drivers/snowflake `go/database.go`, gosnowflake `auth.go`; read from source, not verified live), so `databaseOptions` should set it for every session of the client:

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

**(e) A finite `statementTimeout`.** This is the backstop that works today: Snowflake cancels any statement that runs longer, including queue and lock time, whether or not a cancel landed. Choose a value above your longest legitimate statement. It is shown in the settings below.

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

`cancelTimeout` keeps its 5-second default here. Raise it if statements usually need longer to stop after a cancel; each interrupted fiber can wait that long.

## Dialect

`effect/sql`'s `Statement.Dialect` is a closed union of its own five dialects, so the client reports dialect `snowflake` outside it:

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

- `onDialectOrElse` runs the `snowflake` branch when given, otherwise `orElse`, and never another database's branch.
- On `SnowflakeClient`, `sql.onDialect` (which only names the five upstream dialects) is typed `never`, and `.returning(…)` on `sql.insert`, `sql.update` and `sql.updateValues` is typed `never`: Snowflake has no `RETURNING` (see [No `RETURNING`](#no-returning)).
- Through the generic `SqlClient.SqlClient` tag the upstream types apply, so both still typecheck. At runtime `.returning(…)` throws `ReturningNotSupportedError` while the statement compiles, and `onDialect` without a `snowflake` key throws `DialectNotSupportedError`. Inside an Effect both are defects. Through the generic type, `onDialectOrElse` cannot take an inline `snowflake` key, but honours one passed from a variable.

**`effect/sql` modules that branch on dialect do not work on Snowflake.** None of them has a `snowflake` branch, so each falls back to SQLite-flavoured SQL. From reading `effect` 4.1.2's source (not by running them), these fail on Snowflake:

- `sql/Migrator`: quotes lower-case column names under `withoutTransform` and reads lower-case result keys; its DDL also commits inside the migration transaction. Use [`SnowflakeMigrator`](#migrations) instead; it loads the same migration files.
- `sql/SqlModel` insert and update (`RETURNING`).
- The SQL backends of `persistence/KeyValueStore`, `persistence/Persistence` and `persistence/PersistedQueue` (`BLOB`, `ON CONFLICT`, `CREATE INDEX`, `datetime()`).
- `eventlog/SqlEventJournal`, `SqlEventLogServerEncrypted` and `SqlEventLogServerUnencrypted`.
- `cluster/SqlMessageStorage` and `cluster/SqlRunnerStorage`.

Plain statements, the helpers above, streams, `reserve`, `withTransaction`, `SqlResolver`, `SqlSchema` and `SnowflakeArrow` are what this driver supports.

### No `RETURNING`

Snowflake's DML statements (`INSERT`, `UPDATE`, `DELETE`, `MERGE`) have no `RETURNING` or `OUTPUT` clause ([INSERT](https://docs.snowflake.com/en/sql-reference/sql/insert)): a statement reports how many rows it changed, never the rows. So:

- On `SnowflakeClient`, `.returning(…)` on `sql.insert`, `sql.update` and `sql.updateValues` is a type error (the member is typed `never`).
- Through the generic `SqlClient.SqlClient` type it typechecks, and compiling the statement throws `ReturningNotSupportedError` (exported as `SnowflakeClient.ReturningNotSupportedError`); inside an Effect that is a defect. A `returning` written into the SQL text is a Snowflake syntax error.
- In `effect/sql`, `SqlModel.makeRepository` and `makeResolvers` call `.returning("*")` for inserts, which is that defect, and write `returning *` into their update statement, which Snowflake rejects (read from `effect` 4.1.2's source, not run). The other modules listed above that put `RETURNING` in their SQL fail the same way.

**Snowflake Scripting's `RETURN` is something else.** [`RETURN`](https://docs.snowflake.com/en/sql-reference/snowflake-scripting/return) returns a value, or a table with `RETURN TABLE(...)`, from a stored procedure, a Snowflake Scripting UDF or an anonymous block. It is a statement inside a block, not a clause of a DML statement, and the block returns whatever it selects; nothing tells it which rows a statement changed.

**Workarounds.** None of these is a helper in this package, because none is a general, exact replacement: each needs keys that the application chooses, or setup on the table, and none returns exactly the rows one statement wrote, from any table, in that statement.

**1. Choose the keys before writing, then select by them (works with this driver).** Generate the keys in the application, insert, and read the rows back by those keys. Use it to read values the database filled in, such as column defaults:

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

The transaction makes the insert and the read one unit: if the read fails, the insert is rolled back. READ COMMITTED is Snowflake's only isolation level for tables ([transactions](https://docs.snowflake.com/en/sql-reference/transactions)), so the `SELECT` returns the rows as they are when it runs. For numeric keys, use a sequence instead of an `IDENTITY`/`AUTOINCREMENT` column, whose generated values cannot be learned this way. Fetch values first; each row of the following gets a distinct value, with no guarantee of order or of no gaps ([sequences](https://docs.snowflake.com/en/user-guide/querying-sequences)). They arrive as decimal strings (see [Type mapping](#type-mapping)):

```sql
select ORDER_SEQ.nextval as ID from table(generator(rowcount => 3))
```

For an `UPDATE`, select the keys of the rows to change first, then update and read back by those keys inside the same transaction; for a `DELETE`, read the rows before deleting them.

**2. A Snowflake Scripting block that writes and returns a table (one round trip; unverified with this driver).** The block still needs a way to identify the rows, here a key generated in the block with [`UUID_STRING()`](https://docs.snowflake.com/en/sql-reference/functions/uuid_string):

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

Sent as an ordinary ``sql`…` `` statement, the returned table should arrive as the statement's rows. Not verified: that the ADBC driver accepts an [anonymous block](https://docs.snowflake.com/en/developer-guide/snowflake-scripting/blocks) sent this way, how its result arrives, and whether `?` binds work inside a block. Application values need binds: do not splice them in with `sql.literal` or `sql.unsafe`. Wrapping the block in `EXECUTE IMMEDIATE $$…$$` puts any `?` inside a string literal, where it is not a bind.

**3. Change tracking (per table; unverified with this driver).** With [change tracking](https://docs.snowflake.com/en/sql-reference/constructs/changes) on a table, a `CHANGES` query reads what a statement changed, given that statement's query id:

```sql
ALTER TABLE ORDERS SET CHANGE_TRACKING = TRUE;  -- once

UPDATE ORDERS SET STATUS = 'shipped' WHERE SHIPPED_AT IS NOT NULL;

SELECT *
FROM ORDERS
  CHANGES(INFORMATION => DEFAULT)
  BEFORE(STATEMENT => LAST_QUERY_ID())
  END(STATEMENT => LAST_QUERY_ID());
```

The `ALTER TABLE` is DDL: run it once, outside `withTransaction`. `LAST_QUERY_ID()` reads the session's previous statement, so both statements must run on one session: inside `sql.reserve` or `withTransaction` (consecutive statements otherwise may use different pooled connections). The result has the table's columns plus `METADATA$ACTION`, `METADATA$ISUPDATE` and `METADATA$ROW_ID`; an updated row appears as a `DELETE` and an `INSERT` pair with `METADATA$ISUPDATE` true ([streams](https://docs.snowflake.com/en/user-guide/streams-intro)). Change tracking adds hidden columns to the table, the query fails once the data is older than the table's Time Travel retention, and the query id must be at most 14 days old. Snowflake documents that `BEFORE(STATEMENT => …)` means just before the statement completed, so changes other sessions committed while it ran are included in that point ([AT | BEFORE](https://docs.snowflake.com/en/sql-reference/constructs/at-before)). Whether the interval above then holds exactly that statement's changes under concurrent writers, and whether it sees a transaction's uncommitted changes, is unverified.

**4. `RESULT_SCAN(LAST_QUERY_ID())` does not help.** [`RESULT_SCAN`](https://docs.snowflake.com/en/sql-reference/functions/result_scan) returns a previous statement's result set. For DML that result is the row counts (for example a `number of rows inserted` column), not the rows. The same holds for the `->>` pipe operator.

## Migrations

`SnowflakeMigrator` (also `@rc312/effect-snowflake/SnowflakeMigrator`) runs `effect/sql` migrations on Snowflake, in place of Effect's generic `Migrator`. Migration files and loaders are upstream's, unchanged: modules named `<id>_<name>` whose default export is an `Effect<void, unknown, SqlClient>`, loaded with `fromFileSystem`, `fromGlob`, `fromBabelGlob` or `fromRecord` (re-exported, with `MigrationError`, `Migration`, `Loader` and `MigratorOptions`). `run(options)` returns the `[id, name]` pairs it applied; `layer(options)` runs when it is built. It requires only `SqlClient.SqlClient`.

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

Provide it with a client layer, e.g. `MigrationsLive.pipe(Layer.provide(SnowflakeLive))`.

How it differs from Effect's `Migrator`:

- **Table names fold like unquoted identifiers.** `table` (default `effect_sql_migrations`) may be `table`, `schema.table` or `database.schema.table`; each part must match `[A-Za-z_][A-Za-z0-9_$]*` and is upper-cased, then quoted. The default is `EFFECT_SQL_MIGRATIONS`, with columns `MIGRATION_ID NUMBER(38,0)`, `CREATED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()` and `NAME VARCHAR`. Anything else fails with `MigrationError` `BadState` before any SQL is sent. The client's `transformQueryNames`/`transformResultNames` never apply to the migrator's own statements.
- **No enclosing transaction.** Snowflake DDL commits implicitly, so each migration runs on its own and is recorded right after it succeeds. When one fails (`Failed`, with its error as `cause`), the earlier ones stay recorded and it is not, but **whatever DDL it already ran is not rolled back**. Write migrations that can be re-run (`create … if not exists`) or fix up by hand.
- **An advisory lock** in a second table, `<table>_LOCK`, with one row. A run claims it with a `MERGE` inside a transaction and reads it back on the same connection; the row carries a random owner token and an expiry (`lockTtl`, default 5 minutes) that is extended in the background and re-checked before each migration and after the last. A run that finds it held fails with `Locked`; upstream returns `[]` instead, which here would let an application start before another instance finished migrating. The lock is released however the run ends (success, failure, interruption); a crashed runner's lock expires after `lockTtl`.
- `schemaDirectory` is ignored (no schema dump; a warning is logged). `latestMigration({ table })` reads the newest row, `createdAt` as an exact millisecond `Date`.
- Duplicate ids fail with `Duplicates` before the lock is taken. `MigrationError` messages carry the migration id and name, never SQL text or native messages; a defect while importing is the error's `cause`.

**Unverified against a live account.** The lock relies on Snowflake's documented behaviour that UPDATE, DELETE and MERGE statements on a standard table hold a table lock until their transaction ends ([Transactions: resource locking](https://docs.snowflake.com/en/sql-reference/transactions#label-txn-locking)), and on a blocked `MERGE` seeing the row the previous holder committed. If that second assumption failed, two runners could both claim the lock; the re-check before each migration would then stop one of them, but possibly only after both had started the same migration. Under the default `READ_CONSISTENCY_MODE = 'SESSION'` another session may briefly not see a committed row ([read consistency across sessions](https://docs.snowflake.com/en/sql-reference/transactions#label-read-consistency-across-sessions)), so the latest recorded migration is read in the lock's transaction, on the session that claimed it, and the migrator needs no change to that setting. `READ_CONSISTENCY_MODE = 'GLOBAL'` would also close the window for `latestMigration`, and probably the blocked-`MERGE` assumption above (unverified), but it is an account parameter ([READ_CONSISTENCY_MODE](https://docs.snowflake.com/en/sql-reference/parameters#label-read-consistency-mode)): only ACCOUNTADMIN can set it, it cannot be set per session or user, and it adds a small delay (usually milliseconds, per the docs) to every query in the account. Whether to set it is an account decision; the migrator neither checks nor changes it.

A runner paused longer than `lockTtl` can lose the lock while a migration is running; with `maxConnections: 1` a migration that holds the only connection also starves the background extension, so a migration longer than `lockTtl` loses it. The migration that is running is **not** interrupted: its DDL has already committed in part, and cancelling it would leave it half-applied and unrecorded. It runs to completion and is recorded, and the run then fails with `Locked` and the message "The migrations lock was lost to another migrator" (also used when the lock simply expired; checked before each migration and after the last), so a lost lock never reports success. The background extension only logs: "Could not extend the Snowflake migrations lock" when the check itself failed (the lock may still be held), "The Snowflake migrations lock was lost" when it expired or another runner owns it. If another runner took the lock over while the migration ran, it may have started the same migration on a partly applied schema; check the schema after that message (a run refused at the start fails with "Another migrator holds the migrations lock" instead), and set `lockTtl` above your longest migration. The live suite (`e2e/migrator.test.ts`) exercises two concurrent runners; it has not been run yet.

## Arrow surface

`SnowflakeArrow` skips row decoding: results stay Arrow `Table`s and `RecordBatch`es, and parameters are Arrow tables (one column per `?`, in placeholder order). Calls lease a pooled connection, or join the active `withTransaction` of the same client. They fail with the same classified, sanitized `SqlError`s. SQL text is trusted; values belong in the parameter table.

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

Build parameter columns with explicit types: `tableFromArrays` infers `Dictionary<Int32, Utf8>` for a string array, and whether the Snowflake driver binds dictionary columns has not been verified. Use `vectorFromArray(values, new Utf8())` instead.

The same operations are on the client as `client.arrow.query`, `.execute` and `.stream`. `SnowflakeArrow.stream` has the same buffering and `connection.busy` rules as row streams. `SnowflakeTypes.decodeTable(table)` decodes a `Table` with the row mapping above.

## Custom drivers and tests

`SnowflakeClient.make`, `layerWithDriver` and `layerConfigWithDriver` take the native layer from the `AdbcDriver` service instead of the standard driver manager. Use them to load ADBC some other way, or to test against a fake driver. The service opens a `Database`, whose connections and statements are small structural types (`AdbcDriver.Database`, `Connection`, `Statement`). `open` must fail with a sanitized `SnowflakeError`.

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

`Statement` and `Connection` may also implement an optional `cancel(): Promise<void>`. When present, an interrupted call is cancelled through it (the statement's first, then the connection's) instead of from the control session. It is called while the call it cancels is still running, so it must not wait for that call, and it must resolve only once the cancel can no longer affect a later call: the connection runs nothing else until then (at most `cancelTimeout`; a cancel still pending after that, or one that rejected, retires the connection). It is not called once the interrupted call has returned. No statement, reader or connection of that connection is closed natively while a `cancel` is still running (the interrupted caller does not wait for it; the closes run once it settles). The standard driver provides none. `AdbcDriver.layer` is the standard implementation.

## Verification status

Everything in this package is unit-tested against a fake ADBC driver (real Arrow data and real `AdbcError` values; scripted native calls, failures and delays). The live integration suite in [`e2e/`](e2e) runs against a real account, but **the authors of 0.4.0 have not run it**: no Snowflake account or Snowflake ADBC library was available. Until it has been run, these behaviours are verified only against the fake driver, against driver and Snowflake documentation, or against source code:

- Type mapping through a real driver: decimal, time and timestamp units per scale; that field metadata (UUID detection) survives the driver manager's IPC hand-off; duplicate column names; multi-batch results.
- Date and binary binds (driver version dependent), out-of-range `bigint` text binds, empty `sql.in([])`, and `sql.updateValues` binds inside `VALUES … AS alias(columns)`.
- Every vendor code and SQLSTATE in the classification table, as surfaced through the ADBC binding.
- That `SELECT CURRENT_SESSION()` and `SELECT CURRENT_TRANSACTION()` return text through Arrow, and that the session id is stable for a connection's lifetime.
- That `SYSTEM$CANCEL_ALL_QUERIES` from a second session of the same user cancels the statement without extra privileges; how quickly the blocked call then returns; that it fails with 604 / 57014; and that it affects only statements running when it executes, so that a cancel that has completed cannot hit a statement started after it.
- That Snowflake rolls back an abandoned transaction when the session is logged out.
- Whether ADBC `rollback()` rejects while autocommit is on (the pool avoids relying on it).
- Real thread pool starvation and `connection.close()` latency.
- Multi-row Arrow parameter tables in `SnowflakeArrow.execute`.
- `SnowflakeMigrator`'s advisory lock: that a `MERGE` blocked on the lock table sees the row the previous holder committed, that two runners racing on `CREATE TABLE IF NOT EXISTS` both succeed, and the `DATEADD` bind and `TO_VARCHAR` timestamp format it uses (see [Migrations](#migrations)).
- The workarounds in [No `RETURNING`](#no-returning) other than application-chosen keys, and every option under [Ways to improve it](#ways-to-improve-it).

Run the live suite with:

```sh
cp packages/effect-snowflake/examples/.env.example packages/effect-snowflake/.env
# fill in the account, user, database, schema, warehouse and one credential
bun run --cwd packages/effect-snowflake test:e2e
```

The suite runs when `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USERNAME`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_WAREHOUSE` and one of `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_PRIVATE_KEY`, `SNOWFLAKE_PRIVATE_KEY_PATH` or `SNOWFLAKE_TOKEN` are set. Without them every live test reports as skipped, with the missing names. `SNOWFLAKE_E2E=0` skips it anyway; `SNOWFLAKE_E2E=1` makes missing settings fail it. It needs permission to create transient tables in the schema, creates only uniquely named transient tables, and drops them. An X-Small warehouse is enough. One test logs in as a non-existent user to check how a rejected login is classified; it cannot lock a real user. See the [examples guide](examples/README.md) for setup details.

## Migrating from 0.3.x

0.4.0 removes the single-connection `Snowflake` service. The client is now an `effect/sql` `SqlClient` over a pool, and the Arrow-level operations moved to `SnowflakeArrow`.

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
| type `SnowflakeClient` (old interface) | `SnowflakeClient.SnowflakeClient` (a `SqlClient`) |
| type `SnowflakeSession` | `SnowflakeArrow.ArrowClient` (closest) |
| type `SnowflakeOptions` | `SnowflakeClient.SnowflakeClientConfig` (same connection fields, plus pool and statement settings; optional fields also accept `undefined`) |
| error channel `SnowflakeError` | `SqlError`. The sanitized `SnowflakeError` is now `error.reason.cause`; `Effect.catchTag("SnowflakeError", …)` becomes `Effect.catchTag("SqlError", …)` |
| `error.operation` | `error.reason.operation` (also `error.reason.cause.operation`) |
| `SnowflakeError` with `operation` and `message` only | Also optional `sqlState`, `vendorCode` and `code` (ADBC status), each validated, and for bind and decode failures `mappingReason`, `parameterIndex`/`columnIndex` and `valueKind`. With `exposeRawCause`, `reason.cause` is the raw native error instead |
| An application switch on SQLSTATE classes | `error.reason` is already classified (see [Classification](#classification)); `reason.cause.sqlState` is still there for finer checks |
| Cleanup failures (closing a reader, statement, connection or database) were defects and invalidated the client | The operation's result stands; the connection is retired and the failure is logged at warning level |
| `transaction.invalidated` (refuse COMMIT after a recovered cleanup defect) | No longer emitted; the label is kept |
| Interruption waited, without a bound, for the native call | The statement is cancelled server-side, and interruption returns within `cancelTimeout`; see [Cancellation and shutdown](#cancellation-and-shutdown) |
| Closing the scope interrupted and joined in-flight work, without a bound | Shutdown is bounded (about two `cancelTimeout`s). In-flight statements and paused stream consumers see `closed` |
| A failed COMMIT reported through `onOutcome` as `unknown` | The caller gets an `UnknownError` (operation `transaction.commit`, not retryable; the cause keeps SQLSTATE and vendor code); the outcome is unknown and the connection is retired and closed |
| Interruption during a successful COMMIT could be observed as an interruption | COMMIT finishes, and `withTransaction` returns its result |
| One connection: session state (`USE`, `ALTER SESSION`, session variables, temporary tables) carried across operations | Statements may run on different pooled connections. Use `sql.reserve` or `withTransaction` for one connection, `databaseOptions` for session settings, and regular or transient tables instead of temporary ones |
| Operations on one client were serialized | Statements run concurrently on up to `maxConnections` connections |
| Spans without SQL text | Statement spans carry `db.query.text` (SQL with `?`, including text spliced with `sql.literal`/`sql.unsafe`; never bind values), as in every Effect driver; so do `SnowflakeArrow` spans (the SQL text passed to them) |
| Subpath `@rc312/effect-snowflake/adbc-driver` | Unchanged; also available as `@rc312/effect-snowflake/AdbcDriver`. New subpaths: `./SnowflakeClient`, `./SnowflakeArrow`, `./SnowflakeTypes`, `./SnowflakeMigrator` |
| `AdbcDriver` `Statement` and `Connection` seam types | Unchanged, plus an optional `cancel` |

Rows from ``sql`…` `` are plain objects decoded with the [type mapping](#type-mapping). For example, `NUMBER` columns are exact strings and timestamps are ISO strings, not Arrow values.

## Runnable examples

The [examples guide](examples/README.md) covers environment setup and runnable programs for queries, streams, transactions, the Arrow surface, composition, and migrations:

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

From the workspace root:

```sh
bun run --cwd packages/effect-snowflake typecheck   # also typechecks this README's TypeScript blocks
bun run --cwd packages/effect-snowflake test        # unit tests (fake driver) and CLI tests
bun run --cwd packages/effect-snowflake test:coverage
bun run --cwd packages/effect-snowflake test:e2e    # live suite; skipped without credentials
bun run lint
```
