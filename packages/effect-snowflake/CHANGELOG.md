# @rc312/effect-snowflake

## Unreleased

### Minor Changes

- Replace the single-connection `Snowflake` service with an `effect/sql` `SqlClient` driver (`SnowflakeClient`, `SnowflakeArrow`, `SnowflakeTypes`, `SnowflakeMigrator`, and `AdbcDriver`, with corresponding subpath exports).
  - **Breaking changes:** Remove or replace all 0.3.x exports other than `AdbcDriver`, `SnowflakeError`, and `SnowflakeOperation`; `SnowflakeClient.layer` / `layerConfig` now provide the standard ADBC driver (use `layerWithDriver` / `layerConfigWithDriver` for a custom driver); switch the error channel to `SqlError` (with sanitized `SnowflakeError` on `reason.cause` unless `exposeRawCause` is set); remove `onOutcome`; run statements concurrently across pooled connections; and log cleanup failures instead of turning them into defects.
  - **Pool, cancellation, and transactions:** Add bounded connection leasing (`acquireTimeout`), quarantine and revalidation via `SELECT CURRENT_TRANSACTION()`, best-effort server-side cancellation requests on interruption via `SYSTEM$CANCEL_ALL_QUERIES` with an interruption wait bounded by `cancelTimeout` (and `statementTimeout` as the server-side bound if a cancel does not land), bounded client shutdown that closes the native database only after all connections close, and `withTransaction` with non-retryable `UnknownError` on failed `COMMIT` (fiber interruption during `COMMIT` waits for finalization and can still observe interruption after commit).
  - **Types and SQL compilation:** Decode Arrow results losslessly with configurable `typeMapping`, support explicit typed binds via `client.param(type, value)`, bind finite fractional and out-of-int64 `number` values as `Utf8` numeric text with `CAST(? AS DOUBLE)` in compiled SQL, report the `snowflake` dialect, reject `.returning()`, and align statement and `SnowflakeArrow` spans with Effect SQL drivers.
  - **Migrations:** Add `SnowflakeMigrator` (`./SnowflakeMigrator`) with `run`, `layer`, and `latestMigration`, per-migration recording outside enclosing transactions, and an advisory lock table (`<table>_LOCK`) with background renewal and `MigrationError` `Locked` reporting.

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
