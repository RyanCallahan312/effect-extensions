# Snowflake ADBC examples

Runnable Node.js programs against the built `@rc312/effect-snowflake` public API. Each script is a thin entrypoint over a shared scenario in [`scenarios.ts`](scenarios.ts)—the same scenarios are exercised by unit tests (against a fake ADBC driver) and by the [live E2E suite](../e2e) (against Snowflake).

## Setup

Requires **Node.js 22.19+** (to run the examples) and **Bun** (for workspace build scripts). From the repository root, install dependencies, install the Snowflake ADBC driver, and create a local env file:

```sh
bun install
npm install -g @columnar-tech/dbc
dbc install snowflake
cp packages/effect-snowflake/examples/.env.example packages/effect-snowflake/.env
```

Edit `packages/effect-snowflake/.env` to point at a **development** account, warehouse, database, and schema. Choose an authentication method:

| `SNOWFLAKE_AUTHENTICATOR` | Required settings |
| --- | --- |
| `auth_jwt` (default in `.env.example`) | `SNOWFLAKE_PRIVATE_KEY_PATH` (key file), or remove it and set inline PKCS#8 PEM in `SNOWFLAKE_PRIVATE_KEY` (+ `SNOWFLAKE_PRIVATE_KEY_PASS` if encrypted) |
| `auth_snowflake` | `SNOWFLAKE_PASSWORD` |
| `auth_oauth` | `SNOWFLAKE_TOKEN` |
| `auth_pat` | `SNOWFLAKE_TOKEN` |
| `auth_oauth_authorization_code` | `SNOWFLAKE_ROLE` (uses [browser OAuth with credential caching](#cached-oauth-for-local-testing); no token needed) |
| `auth_ext_browser` | Interactive browser sign-in |

Environment and security details:

- **Precedence & secrets:** Entrypoints load `packages/effect-snowflake/.env` via Node's `--env-file-if-exists`; exported shell variables override `.env`. Real `.env` files are git-ignored—never commit credentials. Secrets are read via `Config.Redacted` and are never printed by `example:check`.
- **Custom driver path:** If ADBC manifest discovery is unavailable, set `SNOWFLAKE_ADBC_DRIVER` to the absolute path of the installed driver library or manifest.
- **Timeouts:** The shared config (`options.ts`) sets native client and login timeouts to 30 seconds and request retries to 60 seconds. These bound individual native calls, not an entire scenario.

## Run

Run from the repository root. Each command builds the library and examples before starting Node:

```sh
# Validate environment config without loading the native addon or connecting.
bun run --cwd packages/effect-snowflake example:check

# Bind a boolean, unsafe int64, text, and null via tagged-template sql; decode one row.
bun run --cwd packages/effect-snowflake example:query

# Count a row stream, stop another after 10 rows, and reuse the pool.
bun run --cwd packages/effect-snowflake example:stream

# Commit a multi-row `sql.insert`, roll another back, and drop the table.
bun run --cwd packages/effect-snowflake example:transaction

# Read Arrow tables directly with `SnowflakeArrow`.
bun run --cwd packages/effect-snowflake example:arrow

# Compose a reusable decoding + `sql.withTransaction` workflow using `flow`.
bun run --cwd packages/effect-snowflake example:composition

# Apply two migrations with `SnowflakeMigrator`, re-run (nothing pending), and drop tables.
bun run --cwd packages/effect-snowflake example:migrator
```

> **Permissions & billing:** `example:transaction` and `example:migrator` require permission to create and drop tables in your configured schema. All live queries run on your Snowflake warehouse and can incur usage charges.

What the examples demonstrate:

- **Client & binds (`example:query`):** All examples use `SnowflakeClient.layer`, providing both `SqlClient` and `SnowflakeClient` over a pool. Interpolated values bind as parameters (one Arrow row, one column per `?`); `example:query` casts the int64 result to `VARCHAR` before decoding so `9007199254740993` is preserved losslessly.
- **Streams (`example:stream`):** Counts 1,000 generated rows, then takes 10 rows from a 100,000-row query. Closing the second stream early returns its connection to the pool, where it is quarantined and revalidated before reuse.
- **Transactions & cleanup (`example:transaction`):** Creates a uniquely named transient table (`EFFECT_SNOWFLAKE_EXAMPLE_<12 random hex digits>`) _before_ either transaction because Snowflake DDL commits implicitly. It uses `create transient table` without `or replace` (so a collision fails rather than overwriting an existing table), avoids `temporary` tables (which are session-scoped and don't span pooled connections), commits IDs `1` and `2`, demonstrates a nested `withTransaction` failing with `transaction.nested` (Snowflake has no savepoints) while the outer transaction still commits, rolls back ID `3` via a typed failure, reads back `1` and `2`, and drops only the table it created in a finalizer.
- **Shared runner (`run.ts` / `main.ts`):** Builds the client `Layer` once from the environment, keeps the pool alive until all finalizers finish, prints only the result, and exits non-zero on failure. On POSIX, Ctrl+C (`SIGINT`/`SIGTERM`) interrupts the Effect and waits for cleanup—including table drops—before exiting. Failures print as sanitized `SqlError`s (operation, SQLSTATE, vendor code; never native messages or SQL text).

## Live E2E checks

Live E2E tests use a separate, git-ignored `.env.e2e` file so they never accidentally reuse the examples' `.env`. Copy the template and configure a development target:

```sh
cp packages/effect-snowflake/examples/.env.example packages/effect-snowflake/.env.e2e
UV_THREADPOOL_SIZE=12 bun run test:e2e:snowflake
```

Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USERNAME`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, and `SNOWFLAKE_WAREHOUSE` (plus `SNOWFLAKE_ROLE` if the user's default role is not the test role). Exported environment variables override `.env.e2e`, so CI can inject settings without creating a file.

| `SNOWFLAKE_AUTHENTICATOR` | Credential |
| --- | --- |
| `auth_jwt` (default) | `SNOWFLAKE_PRIVATE_KEY_PATH` or `SNOWFLAKE_PRIVATE_KEY`; `SNOWFLAKE_PRIVATE_KEY_PASS` for an encrypted inline key |
| `auth_oauth_authorization_code` | [ADBC browser OAuth](#cached-oauth-for-local-testing); requires `SNOWFLAKE_ROLE`, no token |
| `auth_oauth` | `SNOWFLAKE_TOKEN` |
| `auth_pat` | `SNOWFLAKE_TOKEN` |
| `auth_snowflake` or `auth_mfa` | `SNOWFLAKE_PASSWORD` |
| `auth_ext_browser` | Interactive sign-in; use a noninteractive method in CI |

Safety and gating:

- **Preflight check:** Requires the Snowflake ADBC driver (see [Setup](#setup)) or `SNOWFLAKE_ADBC_DRIVER`. The runner fails before creating any tables if required settings are missing or if the live session's database, schema, and warehouse do not match the configured target.
- **Opt-in only:** Set `SNOWFLAKE_E2E=0` to skip the suite explicitly. Ordinary `bun run test` never connects to Snowflake.
- **Suite scope & cost:** [`e2e/`](../e2e) runs all example scenarios plus type mapping, binds and statement helpers, identifier case rules, error classification, transactions, migrations, streams, cancellation, shutdown, and `SnowflakeArrow`. Test files run sequentially, every table is uniquely named and dropped afterward (transient except migrator bookkeeping tables), the largest query generates 200,000 rows, cancellation tests observe the marked statement in query history from an independent session before interrupting, and one test logs in as a nonexistent user to verify rejected-login classification without locking any real account. An X-Small warehouse is sufficient; warehouse usage is billed.
- **Cleanup on abort:** Each `liveTest` returns a scoped Effect on the real clock that owns its table cleanup. The worker interrupts the active Effect on abort or shutdown signal, and the launcher waits for cleanup before exiting. Use `liveClient()` once per file for a shared pool, or twice when testing independent sessions.

### Cached OAuth for local testing

Requires Snowflake ADBC driver **1.16.0** (verified URI compatibility). In `.env.e2e`, set `SNOWFLAKE_ACCOUNT` (`org-account`), `SNOWFLAKE_USERNAME`, your target role, and browser OAuth:

```dotenv
SNOWFLAKE_AUTHENTICATOR=auth_oauth_authorization_code
SNOWFLAKE_ROLE=EXAMPLE_ROLE
```

Run `bun run test:e2e:snowflake` and complete the browser sign-in if prompted. ADBC uses Snowflake's [built-in local application integration](https://docs.snowflake.com/en/user-guide/oauth-local-applications) and its Go driver's credential cache (not the Snowflake CLI or CoCo cache), so no Python or token in `.env.e2e` is required. Subsequent runs reuse the cache until renewal requires another sign-in. For CI, use a noninteractive credential such as key-pair (`auth_jwt`).

## Test and inspect coverage

These credential-free commands run from the repository root without connecting to Snowflake:

```sh
bun run --cwd packages/effect-snowflake typecheck
bun run --cwd packages/effect-snowflake test:cli
bun run --cwd packages/effect-snowflake test:coverage
```

- `test:cli` executes the compiled Node entrypoints as subprocesses to verify config validation, sanitized native errors, exit codes, and E2E opt-in behavior without credentials.
- `test:coverage` enforces at least **95%** lines, statements, and functions and **90%** branches on library sources, writing a terminal summary, `coverage/coverage-summary.json`, and `coverage/index.html`.
- Unit tests use real Arrow IPC data and controlled fake native resources with deterministic Promise/Effect gates to cover the compiler, async driver failures, pool quarantine/retirement, delayed acquisition/reads, reader teardown, transactions, configuration, error sanitization, and tracing redaction.
