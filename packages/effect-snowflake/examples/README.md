# Snowflake ADBC examples

These are Node.js programs that import the built `@rc312/effect-snowflake` public API. They use the same configuration and scenario functions as the [live E2E suite](../e2e/snowflake.test.ts).

## Setup

From the repository root, install dependencies and the native Snowflake driver:

```sh
bun install
npm install -g @columnar-tech/dbc
dbc install snowflake
cp packages/effect-snowflake/examples/.env.example packages/effect-snowflake/.env
```

Edit `packages/effect-snowflake/.env` for a development account, warehouse, database, and schema. The template uses JWT authentication and a private-key file path. For inline keys, remove `SNOWFLAKE_PRIVATE_KEY_PATH` and set `SNOWFLAKE_PRIVATE_KEY` to a PKCS#8 PEM. `SNOWFLAKE_PRIVATE_KEY_PASS` supplies an encrypted inline key's passphrase. For password authentication, set `SNOWFLAKE_AUTHENTICATOR=auth_snowflake` and `SNOWFLAKE_PASSWORD`; for OAuth use `auth_oauth` and `SNOWFLAKE_TOKEN`.

The examples need Node.js 22.19+ and Bun for workspace build scripts. The Node entrypoints load the package-local `.env` using `--env-file-if-exists`; exported environment variables take precedence. Real `.env` files are ignored by Git. Do not commit credentials. Secrets are loaded through `Config.Redacted`, and the configuration check never prints their values.

If manifest discovery is unavailable, set `SNOWFLAKE_ADBC_DRIVER` to the absolute path of an installed driver library or manifest. The shared configuration sets native login and network timeouts to 30 seconds and request retries to 60 seconds. These bound individual native operations; they are not an overall scenario deadline.

## Run

All commands below run from the repository root and build the library and examples before starting Node:

```sh
# Check environment configuration without loading the native addon or connecting.
bun run --cwd packages/effect-snowflake example:check

# Bind a boolean, an unsafe int64, text, and a null through `sql`...``; decode one row.
bun run --cwd packages/effect-snowflake example:query

# Count a row stream, stop another after ten rows, and reuse the pool.
bun run --cwd packages/effect-snowflake example:stream

# Commit a multi-row `sql.insert`, roll another back, and drop the table.
bun run --cwd packages/effect-snowflake example:transaction

# Read Arrow tables directly with `SnowflakeArrow`.
bun run --cwd packages/effect-snowflake example:arrow

# Compose a reusable workflow with decoding and `sql.withTransaction` using flow.
bun run --cwd packages/effect-snowflake example:composition
```

The examples use `SnowflakeClient.layer`, which provides both `SqlClient` and `SnowflakeClient` over a connection pool. Interpolated values are bind parameters (one Arrow row, one column per `?`); the query example casts the int64 result to VARCHAR before decoding, preserving `9007199254740993`.

The streaming example counts 1,000 generated rows, then takes ten rows from a 100,000-row result. Closing that stream early returns its connection, which is revalidated before it is lent again.

The transaction example creates the transient table `EFFECT_SNOWFLAKE_EXAMPLE` before either transaction, because Snowflake DDL implicitly commits. It is not a temporary table: temporary tables belong to one session, and pooled statements can run on different connections. It commits IDs 1 and 2, shows that a nested `withTransaction` fails with `transaction.nested` without running (Snowflake has no savepoints) while the outer transaction still commits, rolls back ID 3 with a typed failure, reads back IDs 1 and 2, and drops the table in a finalizer. It requires permission to create tables in the configured schema. Warehouse queries can incur Snowflake usage charges.

`run.ts` builds the client Layer once from the environment and keeps the pool alive for the whole program, prints only the result, and exits unsuccessfully if acquisition, execution, decoding, or cleanup fails. ADBC JS has no native cancellation API; interruption waits for in-flight native work to settle before releasing its resources.

## Live E2E checks

Set `SNOWFLAKE_E2E=1` in the package-local `.env` or exported environment, then run:

```sh
bun run --cwd packages/effect-snowflake test:e2e
```

The suite checks the actual native Snowflake path for parameter precision, full and early stream consumption, pool reuse, committed and rolled-back data, Arrow binds and empty-result schema, and retained-client rejection after scope closure. Every case builds its own client. The example table is dropped explicitly.

Without `SNOWFLAKE_E2E=1`, the suite reports its live cases as skipped. When enabled, missing configuration, missing drivers, authentication failures, and incorrect results fail the suite. Tests have a two-minute harness timeout, but the adapter still must await a non-cancellable native operation during cleanup; a hung native driver can outlast the harness timeout. These checks are separate from the ordinary credential-free unit tests.

## Test and inspect coverage

```sh
bun run --cwd packages/effect-snowflake typecheck
bun run --cwd packages/effect-snowflake test:cli
bun run --cwd packages/effect-snowflake test:coverage
```

The ordinary test command also runs compiled Node entrypoints as subprocesses, checking configuration validation, sanitized native errors, exit codes, and E2E opt-in behavior without credentials.

Coverage enforces at least 95% lines, statements, and functions, and 90% branches for the library sources. The coverage command writes a terminal summary, `coverage/coverage-summary.json`, and `coverage/index.html`. Unit tests use real Arrow IPC and controlled native-resource implementations with deterministic Promise and Effect gates. They cover the statement compiler, asynchronous driver failures, pool quarantine and retirement, delayed native acquisition and reads, reader teardown, transactions, configuration, error sanitization, and tracing redaction.
