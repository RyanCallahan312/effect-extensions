# @rc312/effect-snowflake

## 0.5.2

### Patch Changes

- 5586e25: Raise the minimum supported Effect version to 4.2.1 and update the Effect Node platform and Vitest integrations to 4.2.1.

## 0.5.1

### Patch Changes

- 81894ec: Raise the minimum supported Effect version to 4.2.0 and update the Effect Node platform and Vitest integrations to 4.2.0.

## 0.5.0

### Minor Changes

- 185154b: Make the Node ADBC driver manager an optional peer. Applications using the standard Snowflake layers should add `@apache-arrow/adbc-driver-manager@~0.24.0` as a runtime dependency. Applications providing their own `AdbcDriver` can omit the native manager. Use `AdbcDriver.layerFromModule` to compose an application-supplied ADBC module loader.

## 0.4.1

### Patch Changes

- Require Apache Arrow 21.2.0 or newer within Arrow 21. The driver imports Arrow's `BinaryView` at startup and uses type predicates introduced in 21.2.0. If you stay on `@rc312/effect-snowflake@0.4.0`, pin Arrow to 21.2.0 to avoid the import error.

## 0.4.0

### Minor Changes

- 8b9766b: Make the client an `effect/sql` `SqlClient` for Snowflake, modelled on Effect's own SQL drivers. This replaces the 0.3.x single-connection `Snowflake` service; see the migration table below.

  **New surface.** `SnowflakeClient.layer` / `layerConfig` provide `SqlClient.SqlClient` and `SnowflakeClient.SnowflakeClient` (the same client) over a connection pool with the standard ADBC driver; `layerWithDriver` / `layerConfigWithDriver` and `make` take an `AdbcDriver` instead. Statements use ``sql`…` `` with bind parameters, `sql.in`, multi-row `sql.insert`, `sql.update`, `sql.updateValues`, `.stream`, `reserve` and `withTransaction`. `SnowflakeArrow` keeps Arrow `Table` queries, row-count execution and `RecordBatch` streams, on pooled connections and inside `withTransaction`. `SnowflakeTypes` documents and implements the result and bind type mapping. New subpath exports: `./SnowflakeClient`, `./SnowflakeArrow`, `./SnowflakeTypes`, `./SnowflakeMigrator`, `./AdbcDriver`.

  **Pool.** Leases are bounded by `acquireTimeout` (30 seconds). An optional `warmUp` opens one connection in the background and tolerates a failed login. A connection is quarantined after any failure or abandoned stream and revalidated with `SELECT CURRENT_TRANSACTION()` (rolling back an open transaction) before reuse. It is retired after a failed COMMIT, even when the rollback succeeded, and a retired connection is closed as soon as its lease ends.

  **Errors.** Every failure is a `SqlError` whose reason is classified from the Snowflake vendor code, then the SQLSTATE, then the ADBC status. `reason.cause` is a sanitized `SnowflakeError`, now carrying optional `sqlState`, `vendorCode` and `code` (ADBC status), and, for a bind or decode failure, `mappingReason`, `parameterIndex` or `columnIndex`, and `valueKind` (fixed names and integers only). No native message, SQL text or bind value appears on any error unless `exposeRawCause` is set. A failed COMMIT is always a non-retryable `UnknownError`, because it may have committed. Statement and `SnowflakeArrow` spans carry the SQL text (`db.query.text`), as in every Effect driver, including anything spliced in with `sql.literal` or `sql.unsafe`; bind values never appear on spans, and errors stay sanitized.

  **Types.** Rows are decoded losslessly from Arrow: `NUMBER` as exact decimal strings, 64-bit integers as numbers only when safe, dates, times and timestamps as exact ISO strings, binary as `Uint8Array`. `typeMapping` overrides decoding per kind, and `client.param(type, value)` binds a value with an explicit Arrow type; a value Arrow would wrap, truncate or convert fails instead of binding something else, and a timestamp parameter is stored as the exact count of its unit (Arrow's own builder can be tens of nanoseconds off). Finite fractional `number`s and finite integer `number`s outside signed 64-bit range bind as `Utf8` numeric text with `CAST(? AS DOUBLE)` in compiled SQL to avoid the Go driver's 32-bit float formatting. Text is decoded exactly as stored, including a leading U+FEFF.

  **Cancellation and shutdown.** The ADBC Node driver manager cannot cancel a statement. Interrupting a statement now asks Snowflake to cancel it (`SYSTEM$CANCEL_ALL_QUERIES` from a separate control session, opened on first use or, with `warmUpControlConnection`, when the client is made) and returns within `cancelTimeout` (5 seconds). No cancel is sent once the statement has returned, and a connection is not reused while a cancel for its session could still arrive. A connection whose call does not return in time is retired and closed once the call returns. Closing the client is bounded by about two `cancelTimeout`s, closes the native database only after every pooled and control connection has closed (including late logins or draining calls), and ends a COMMIT still waiting behind an open stream (reported as a failed COMMIT). `statementTimeout` sets the session `STATEMENT_TIMEOUT_IN_SECONDS`, the only bound on server-side work when a cancel never lands. Run Node with `UV_THREADPOOL_SIZE` at least `maxConnections + 2`.

  **Dialect.** The client reports dialect `snowflake`. `onDialectOrElse` takes a `snowflake` branch; `onDialect` and `.returning()` are type errors on `SnowflakeClient`, and runtime errors through the generic `SqlClient` tag. Effect's dialect-branching SQL modules (Migrator, SqlModel insert/update, the persistence, event log and cluster SQL backends) do not work on Snowflake.

  **Verification.** Unit tests use a fake ADBC driver, and credential-free subprocess tests exercise the compiled examples and E2E launcher. To run the live suite against a configured Snowflake target, use `bun run test:e2e:snowflake` from the repository root. See the README for verification coverage and known limits.

  **Breaking changes.** Every 0.3.x export except `AdbcDriver`, `SnowflakeError` and `SnowflakeOperation` is removed or changed. `layer` and `layerConfig` keep their names with a new meaning. The error channel is `SqlError`. The `onOutcome` transaction observer is gone. Cleanup failures no longer become defects. Shutdown no longer waits without bound. Statements run on several pooled connections, so session state and temporary tables do not carry across statements.

  **Migration**

  | 0.3.x | New API |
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
  | `SnowflakeError` with `operation` and `message` only | Also optional `sqlState`, `vendorCode` and `code` (ADBC status), each validated, and for bind and decode failures `mappingReason`, `parameterIndex`/`columnIndex` and `valueKind`. With `exposeRawCause`, `reason.cause` is the raw native error instead |
  | An application switch on SQLSTATE classes | `error.reason` is already classified (see [Classification](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/effect-snowflake/README.md#classification)); `reason.cause.sqlState` is still there for finer checks |
  | Cleanup failures (closing a reader, statement, connection or database) were defects and invalidated the client | The operation's result stands; the connection is retired and the failure is logged at warning level |
  | `transaction.invalidated` (refuse COMMIT after a recovered cleanup defect) | No longer emitted; the label is kept |
  | Interruption waited, without a bound, for the native call | Server-side cancellation is requested via `SYSTEM$CANCEL_ALL_QUERIES`, and interruption returns within `cancelTimeout` (with `statementTimeout` as the server-side bound if a cancel does not land); see [Cancellation and shutdown](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/effect-snowflake/README.md#cancellation-and-shutdown) |
  | Closing the scope interrupted and joined in-flight work, without a bound | Shutdown is bounded (about two `cancelTimeout`s). In-flight statements and paused stream consumers see `closed` |
  | A failed COMMIT reported through `onOutcome` as `unknown` | The caller gets an `UnknownError` (operation `transaction.commit`, not retryable; the cause keeps SQLSTATE and vendor code); the outcome is unknown and the connection is retired and closed |
  | Interruption during a successful COMMIT could be observed as an interruption | Fiber interruption waits for COMMIT and connection cleanup to finish; the caller can still observe interruption even though the transaction committed |
  | One connection: session state (`USE`, `ALTER SESSION`, session variables, temporary tables) carried across operations | Statements may run on different pooled connections. Use `sql.reserve` or `withTransaction` for one connection, `databaseOptions` for session settings, and regular or transient tables instead of temporary ones |
  | Operations on one client were serialized | Statements run concurrently on up to `maxConnections` connections |
  | Spans without SQL text | Statement spans carry `db.query.text` (SQL with `?`, including text spliced with `sql.literal`/`sql.unsafe`; never bind values), as in every Effect driver; so do `SnowflakeArrow` spans (the SQL text passed to them) |
  | Subpath `@rc312/effect-snowflake/adbc-driver` | Unchanged; also available as `@rc312/effect-snowflake/AdbcDriver`. New subpaths: `./SnowflakeClient`, `./SnowflakeArrow`, `./SnowflakeTypes`, `./SnowflakeMigrator` |
  | `AdbcDriver` `Statement` and `Connection` seam types | Unchanged, plus an optional `cancel` |

  Rows from ``sql`…` `` are plain objects decoded with the type mapping: `NUMBER` columns are exact strings and timestamps are ISO strings, not Arrow values.

  **Migrations.** New `SnowflakeMigrator` module (subpath `./SnowflakeMigrator`) with `run`, `layer` and `latestMigration`, replacing Effect's generic `Migrator`, which does not work on Snowflake. It reuses upstream's loaders (`fromFileSystem`, `fromGlob`, `fromBabelGlob`, `fromRecord`), models and `MigrationError`, so existing migration files load unchanged. The migrations table name folds like an unquoted identifier (default `EFFECT_SQL_MIGRATIONS`). The runner rejects an enclosing transaction before issuing DDL. Each migration runs on its own and is recorded as soon as it succeeds; a failed migration's own DDL is not rolled back. A runner claims the advisory lock in `<table>_LOCK` with a conditional update and attempts to renew it in the background. A run that finds it held fails with `MigrationError` `Locked` instead of returning `[]`. If renewal cannot get a connection before expiry, another runner may start the same migration. A migration running when the lock is lost is not interrupted: it finishes and is recorded, and the run then fails with `Locked`. Schema dumps are not supported.

## 0.3.1

### Patch Changes

- 56e4c81: Raise the minimum supported Effect version to 4.1.7 and update Effect's Vitest integration to 4.1.7.

## 0.3.0

### Minor Changes

- Export `SnowflakeOperation` for the built-in error labels. Existing values and custom driver labels are still supported.

  Add an optional `onOutcome` observer to `transaction` and `withTransaction`. It reports the driver's acknowledgments, ambiguous outcomes, and whether the connection can be reused after finalization. A caller can observe a confirmed commit even if its transaction Effect was interrupted.

  Interrupted queries finish the current Arrow read, then close the reader without reading more batches.

## 0.2.0

### Minor Changes

- Upgrade Effect support to 4.1.2 and require Node.js 22.19 or newer to match Effect's runtime requirements.

  Effect 4.1 promotes typed failures to defects when combined with cleanup defects. Snowflake transaction failures retain both the original error and the cleanup error in the combined Cause.

## 0.1.0

### Minor Changes

- fc1d925: Add an Effect 4 Snowflake client using Apache Arrow ADBC, with scoped resources, Arrow parameter binding, batch streaming, serialized operations, and transactions.
