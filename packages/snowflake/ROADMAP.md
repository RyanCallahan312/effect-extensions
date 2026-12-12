# Snowflake driver roadmap

Make `@rc312/snowflake` a dependable Snowflake driver for Effect and plain JavaScript. Aim for Effect integration comparable to `@effect/sql-pg`, Snowflake behavior comparable to the official Node.js driver, and advantages we can demonstrate in exact type handling, Arrow streaming, or runtime portability.

Checked items have account-free evidence in Fakesnow, protocol replay, or packed consumers. The current implementation scope uses emulation. The warehouse-only checks are recorded below for a future account. Passing replay or Fakesnow does not establish production compatibility.

## Reference drivers

| Reference | What to compare |
| --- | --- |
| `@effect/sql-pg` | `SqlClient`, scoped layers, configuration, transactions, reservations, interruption, and migrations. [PgClient source](https://github.com/Effect-TS/effect/blob/main/packages/sql/pg/src/PgClient.ts) · [PgMigrator source](https://github.com/Effect-TS/effect/blob/main/packages/sql/pg/src/PgMigrator.ts) |
| `snowflake-sdk` | Snowflake login and renewal, query IDs, async execution, cancellation, result conversion, staged transfers, and deployment options. Pin a supported production SDK release for release comparisons. Track the Universal Core preview separately. [Official Node driver](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver) · [Execution](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-execute) |
| `pg` and `postgres.js` | Promise API ergonomics, typed results, pool statistics, custom type conversion, streaming, and cleanup. [Node-postgres pool](https://node-postgres.com/apis/pool) · [Postgres.js](https://github.com/porsager/postgres) |
| Drizzle | Adapter integration for bound SQL, positional mapping, pinned transactions, type conversion, and schema tooling. Snowflake SQL generation needs its own dialect. [Effect adapter](https://orm.drizzle.team/docs/connect-effect-postgres) · [JavaScript adapters](https://orm.drizzle.team/docs/get-started-postgresql) · [Kit dialects](https://orm.drizzle.team/docs/drizzle-config-file#dialect) |
| Snowflake ADBC | Arrow throughput, memory, binary ownership, and bulk data movement on equivalent workloads. [Snowflake ADBC](https://adbc-drivers.org/drivers/snowflake/v1.11.0.html) |

Map database-specific features to user workflows. For example, cover bulk ingestion with Snowflake stages and `COPY INTO`. Evaluate Snowflake change capture separately if a consumer needs it. Snowflake transaction tests should reflect its DDL commit behavior and supported transaction scope. [Snowflake transactions](https://docs.snowflake.com/en/sql-reference/transactions)

## Starting point

- [x] Public SQL API client with Effect and Promise entry points, parameterized queries, row streams, positional output, and raw result batches. [Client chooser](./README.md#choose-a-client)
- [x] Experimental connector with scoped sessions, pooling, interactive transactions, session retirement, result metadata, and decoded or raw Arrow streaming. [Connector overview](./README.md#experimental-connector-sessions)
- [x] Async submission, query status and stored results, and explicit cancellation by connector query ID. The SQL API supports detached statement handles and caller-supplied request IDs for recovery. [Connector jobs](./README.md#submit-a-query-and-read-its-result-later) · [SQL API recovery](./README.md#recovering-a-submission)
- [x] Exact integer and decimal defaults, temporal and structured value support, scalar and array-bound inserts, and documented binary ownership. [Results](./README.md#results-and-cancellation) · [Array binds](./README.md#connector-array-binds)
- [x] Fakesnow, HTTP protocol fixtures, official-client reference harnesses, packed runtime smoke tests, and paired ADBC benchmarks. The verified scope is local. [Verification](./README.md#verification) · [Benchmarks](./README.md#comparing-client-performance-locally)

## P0 · Usable preview and live confidence

### Install and support

- [x] Include the new package in a review diff and wire its packed-package check into the root release command. Verify a clean source copy with no build output can build and pack, and the archive installs in an independent project. [Release command](../../package.json) · [Archive installation](./scripts/check-packed.mjs)
- [x] Publish a support matrix with package versions, minimum Node and Effect versions, smoke-tested Bun and Deno versions, ESM and CommonJS behavior, and the scope of browser support. Verify the archive has Effect as its only runtime peer. [Support matrix](./SUPPORT.md#runtime-matrix) · [Packed verification](./scripts/check-packed.mjs)
- [x] Keep the two entry-point paths easy to find. Provide a small end-to-end example for an independent bound query and another for a pooled transaction, with the same workflow shown in Effect and JavaScript. Include credential requirements, cleanup, and when a pool checkout is needed. [Account-free examples](./README.md#run-the-account-free-examples)
- [x] Check all entry-point imports, public declarations and examples against the packed artifact. Exercise a caller-supplied Effect `HttpClient` and a plain JavaScript consumer that imports only the Promise API. [Packed verification](./scripts/check-packed.mjs)
- [x] Add a support checklist for login errors, warehouse and role selection, worker shutdown, stalled pool acquisition, and finding a query in Snowflake history. Include what information an issue report can share safely. [Troubleshooting](./SUPPORT.md#troubleshooting-checklist)

### Warehouse verification

The account-dependent steps in this section are outside the current emulation scope. The [credential-free runner](./e2e/run-fakesnow.py) covers reads and writes, async handoff, stored results, renewal, and cancellation across Fakesnow and protocol fixtures.

- [ ] Run the existing opt-in suite with a dedicated test role, warehouse, and disposable schema. Record the package revision, account region and cloud, enabled cases, and outcome. Extend the harness where necessary before calling a credential path supported. [Existing live suite](./README.md#live-verification-and-benchmarks)
- [ ] Verify PAT, OAuth, and automatic or supplied key-pair JWT on each transport that advertises the mode. Cover expired credentials, provider rotation, concurrent renewal, and a login that fails partway through acquisition.
- [ ] Pair core reads and writes with the official Node driver or another official reference on the same account. Compare schema, ordered rows, SQL NULLs, large numbers, temporal precision, and DML counts. Verify rollback and committed state from an independent session.
- [ ] Exercise async handoff and stored results from a second process. Check cancellation in query history for both a SQL API handle and a connector query ID. Cover the completed-before-cancel race and authorization failures on reconnect.
- [ ] Fetch real external Arrow and JSON chunks. Verify row order and exact values across boundaries. Exercise a stalled download, caller interruption, and an expired storage URL where reproducible.
- [x] Keep mocked transport tests and Fakesnow runnable without credentials and make optional reference skips visible in the report. [Emulator runner](./e2e/run-fakesnow.py)
- [ ] Add a manually triggered or scheduled live CI job when a dedicated test account exists. Report skipped credential cases.

**Exit criteria**  
A reviewer can install the packed driver, run the account-free example, and select a client from the support matrix. A production support claim for a transport requires its live cases to pass. Keep connector sessions labeled experimental until the relevant live and P1 stability criteria are met.

## P1 · Effect parity and production operations

### Public APIs and Effect integration

- [x] Define a contract for each public operation in both APIs. Specify binding inputs, row shape, metadata, timeout, interruption, and resource ownership. Preserve current imports and name the intentional differences between SQL API statement handles and connector query IDs. [API contracts](./API.md)
- [x] Test the `SqlClient` contract through tagged queries, escaped identifiers, positional execution, streaming, name transforms, `SqlSchema`, reactivity, reservations, and transactions. Check packed consumers on Effect 4.1.7 and 4.2.1. [Effect SQL tests](./test/session-sql.test.ts)
- [x] Audit transaction-scoped `SqlClient` and direct connector calls together. Replay inherited scope, concurrent callers, `afterCommit`, exceptions during commit or rollback, callback escape after release, and shutdown with active work. [Scope tests](./test/session-sql-transaction.test.ts) · [Failure tests](./test/session-transaction-failures.test.ts) · [Pool tests](./test/session-pool.test.ts)
- [x] Provide a small safe construction API for quoted identifier paths and bound JSON. Test quoted case, database/schema/table paths, alias collisions, and safe binds for structured JSON. [Construction](./API.md#construct-and-reuse-parameterized-sql) · [Tests](./test/sql.test.ts)
- [x] Adapt the ADBC package's Snowflake migrator at its generic `SqlClient` boundary. Replay ordered application, duplicate IDs, two competing runners, interrupted locks, and recovery from partial DDL. [Migration replay](./test/migrator.test.ts)
- [x] Document migration from the older ADBC package. Replay an application switch that preserves existing SQL, migration tracking, and exact values. Call out changed credential setup, Arrow ownership, and type conversions with examples. [Migration guide](./MIGRATION.md)
- [x] Freeze a versioned public API snapshot and run consumer type tests for tagged Effect SQL and Promise methods. Treat result generics as static types and demonstrate runtime validation separately. [Snapshot](./API-SNAPSHOT.json) · [Consumer types](./scripts/fixtures/types.mts)

### Pools, failure handling, and observability

- [x] Add explicit pool acquisition timeout and optional queue bounds. Document how acquisition, login, statement execution, download, and request cancellation deadlines interact. Test saturation and caller abort at each stage. [Pool contracts](./API.md#connector) · [Pool fixtures](./test/session-pool.test.ts)
- [x] Expose pool counters for open, idle, borrowed, and waiting sessions, plus retirement and renewal diagnostics. Test counters through failed login, cancellation, lease invalidation, and close. [Pool fixtures](./test/session-pool.test.ts)
- [x] Make idle expiry and maximum reuse age independently configurable. Use virtual time to cover stale reuse, a burst of expired connections, the minimum pool size, and orderly replacement without exceeding the pool limit. [Pool fixtures](./test/session-pool.test.ts)
- [x] Replay session isolation for temporary objects, changed role/schema/warehouse, manual transaction control, and session parameters. Keep retirement as the safe fallback for uncertain state. [Isolation fixtures](./test/session-pool.test.ts)
- [x] Specify cancellation and retry rules by operation. Surface timeout, rejection, lost acknowledgement, and ambiguous commit as distinguishable outcomes. Keep write replay tied to proven idempotency or explicit recovery using the original request ID. [Diagnostics contracts](./API.md#diagnostics-and-telemetry) · [Commit replay](./test/session-transaction-failures.test.ts)
- [x] Make SQL API and connector failures actionable in Effect and JavaScript. Preserve safe Snowflake code, SQLSTATE, operation, HTTP status, query ID, and request ID where available. Document how to log, classify, and reconcile representative failures. [Diagnostic fixtures](./test/diagnostics.test.ts)
- [x] Add Effect tracing for acquire, login, submit, poll, download, decode, and close. Correlate spans with query IDs and opt-in query tags. Verify the driver spans omit credentials, bound values, and signed chunk URLs. [Trace correlation](./test/query-tag.test.ts) · [Signed-chunk trace test](./test/diagnostics.test.ts)
- [x] Cover redirect policy, credential destination, signed storage fetches, credential redaction, and per-client host and Fetch overrides. [Transport tests](./test/session-transport.test.ts) · [Fetch overrides](./test/fetch-overrides.test.ts)
- [x] Run concurrent read/write/stream soaks with injected failures. Verify request and lease counters drain, diagnose retained abort bookkeeping, and confirm the fix using repeated workload cycles and heap snapshots. [Closed the RSS investigation](./bench/RESOURCE-SOAK.md#why-rss-stays-high-after-close) after verifying idle memory reclamation on Windows and Linux.

### Type and result contracts

- [x] Publish a matrix of bind and result types for SQL API JSON, connector JSON, typed Arrow, and raw IPC. Specify defaults, SQL NULL, precision, timezone/session dependence, binary ownership, unknown type behavior, and supported round trips. [Type contracts](./API.md#bind-and-result-types)
- [ ] Complete live round-trip coverage for common and edge types, including large `NUMBER`, `DECFLOAT`, nanosecond timestamps, timezone offsets, binary, VARIANT, structured values, intervals, vectors, and geospatial values where supported. Compare query and describe metadata for empty results and duplicate names.
- [x] Add per-client column codecs that opt in using original metadata. Keep exact defaults and compare named and positional streams across SQL API JSON, connector JSON, and connector Arrow. [Codecs](./API.md#column-codecs) · [Replay](./test/result-codecs.test.ts)
- [x] Specify an execution envelope for adapter authors. Cover ordered metadata, row data, query identifier, DML affected counts and multiple-result behavior. Document which fields the server makes available through each transport. Preserve the existing simple row helpers. [Adapter results](./API.md#adapter-results)
- [x] Prove local stream backpressure and memory ownership with a slow destination, early iteration exit, concurrent external chunks, and retained batches after close. Test narrow Arrow and wide JSON and document the relationship between concurrency and buffered bytes. [Backpressure evidence](./bench/RESOURCE-SOAK.md)
- [x] Extend malformed-frame and schema-evolution tests against the custom Arrow reader and JSON decoders. Use independent Arrow fixtures and test truncated data, unsupported formats, oversized input, and dictionary replacement. [IPC tests](./test/session-ipc.test.ts) · [JSON tests](./test/session-json-chunk.test.ts)

**Exit criteria**  
The live suite covers the advertised query, pool, and transaction contracts. The migrator recovers predictably from failed DDL. A consumer can diagnose timeouts and saturation, and failed or interrupted operations leave sessions in an understood state.

## P2 · JavaScript ecosystem integration and measurable advantages

### Adapter and runtime support

- [x] Build a small external consumer fixture for the generic adapter contract. Supply bound Snowflake SQL, request ordered values, map column metadata, use a pinned transaction, and propagate affected counts and safe diagnostics. Exercise the public Promise API against the packed artifact and Fakesnow. [Adapter fixture](./scripts/fixtures/adapter-replay.mjs)
- [x] Prototype a Drizzle SQL-fragment adapter with Snowflake identifier and binding rules. Verify bound selects and joins, alias mapping, insert/update/delete counts, and rollback against Fakesnow. A complete upstream integration has a separate Snowflake schema dialect. [Drizzle fixture and scope](./DRIZZLE.md)
- [x] Scope Drizzle Kit separately. Cover Snowflake DDL, introspection through metadata or information schema, and recoverable migration generation. Link the adapter's supported workflows to independent tests before advertising integration. [Integration scope](./DRIZZLE.md)
- [x] Exercise the packed package across Node 22 and 24, Bun, Deno, and browser windows and workers bundled with Bun. Check imports, credential refresh, abort, and shutdown. Measure import cost separately in fresh Node processes. [Runtime matrix](./SUPPORT.md#runtime-matrix) · [Startup measurements](./bench/STARTUP.md)
- [x] Define a same-origin browser and worker gateway. Verify the packed driver in browser windows and workers and test the gateway with local fixtures. Leave direct warehouse CORS out of the supported scope. [Deployment recipe](./RECIPES.md) · [Browser check](./scripts/check-browser.mjs)
- [x] Provide recipes for exporting Arrow to an existing reader, streaming rows over an HTTP response, and running background queries. Include ownership and abort examples. [Recipes](./RECIPES.md)
- [x] Evaluate parameterized statement reuse. Use existing Effect Statement factories and stable Promise SQL text, with fresh bindings and metadata on each execution. Server-side preparation is outside this contract. [Statement reuse](./API.md#construct-and-reuse-parameterized-sql) · [Replay](./test/sql.test.ts)

### Performance and resource budgets

- [x] Make the benchmark suite reproducible using pinned driver builds, data generators, result modes, warmups, and paired run ordering. Run the official Node SDK alongside the current package and keep native ADBC for the Arrow comparison. [Paired Node SDK benchmark](./bench/node-sdk.md) · [Native ADBC benchmark](./README.md#comparing-client-performance-locally)
- [x] Measure small query latency, concurrent pool workloads, wide mixed rows, large exports, and bulk ingestion separately. Compare equal encodings and ownership modes where possible. Label comparisons that necessarily use different wire formats. [Workloads and runners](./bench/PERFORMANCE.md)
- [x] Record first-row and completion p50/p95, throughput, client CPU, sampled RSS and heap, payload bytes, and request counts. Use replay for client decode and Fakesnow for local end-to-end behavior. [Local benchmark](./bench/node-sdk.md)
- [x] Verify ordered results, schema and write effects outside each timing window. Report sample size and variability from repeated runs. Set local review budgets for representative workloads once the runner's noise is measured. [Regression budgets](./bench/PERFORMANCE.md#regression-budgets)
- [x] Demonstrate a repeatable local advantage with an explicit workload and runtime. Two paired runs show lower median completion time for the 20,000-row connector stream, while the SDK delivered the first row sooner and used less incremental memory. [Paired results](./bench/node-sdk.md#example-runs)

**Exit criteria**  
An external adapter fixture passes on the packed build across the advertised runtimes. We can reproduce the same correctness outcomes as the reference drivers on the workflows we claim and show a measured advantage on at least one target workload. Each advertised ORM integration has its own test matrix.

## P3 · Broader Snowflake SDK coverage

- [x] Prioritize service workloads by OAuth refresh ownership, encrypted keys, and workload identity. Add a Node encrypted PKCS#8 helper and verify the generated JWT signature offline. Document real issuer, audience, expiry, and rotation checks for each deployment. [Authentication scope](./SDK-COVERAGE.md#deployment-priorities) · [Key loader tests](./test/key-pair-node.test.ts)
- [x] Scope SSO, browser sign-in, and MFA as interactive runtime adapters. Document local callbacks, credential stores and unattended service alternatives. [Deployment priorities](./SDK-COVERAGE.md#deployment-priorities)
- [x] Provide independent account and host options, a caller-owned HTTP client in Effect, and a per-client Fetch override in JavaScript. Test alternate hosts and signed storage isolation and document real proxy, TLS and private endpoint requirements. [Network policy](./SUPPORT.md#custom-hosts-and-network-policy) · [Fetch fixtures](./test/fetch-overrides.test.ts)
- [ ] Native stage `PUT` and `GET` remain conditional on a deployment with actual Snowflake transfer metadata and cloud-stage access. Use existing staged file tools with the emulator. The [SDK evaluation](./SDK-COVERAGE.md#stage-transfers-and-feature-demand) defines the first bounded transfer, integrity, interrupted cleanup and credential-expiry cases.
- [x] Build staged CSV `COPY INTO` load and export helpers with typed summaries, per-file failures, and recovery instructions. Compare identical data loaded through array binds and staged CSV in Fakesnow, and replay export and skip-file outcomes. [Staged CSV workflow](./bench/stage-copy.md)
- [x] Evaluate stored procedures with multiple results, query-history helpers, incremental change capture, and SDK compatibility against current repository demand. Record platform, server semantics and the next reference-backed checks before adding another API. [SDK coverage](./SDK-COVERAGE.md#stage-transfers-and-feature-demand)

## Suggested first review slices

1. **Release and onboarding.** Add root verification wiring and a packed consumer matrix with two simple examples. This can ship as a reviewable change without warehouse access.
2. **Operation contracts.** Document errors, timeouts, cancellation, and pool behavior. Add acquisition controls and observability with deterministic fixture coverage.
3. **Live proof.** Run the existing harness once credentials are available. Triage each failure as a driver bug, environment difference, or unsupported feature. Re-run the relevant cases when fixed.
4. **Effect parity.** Reuse the existing migrator where compatible and test scope behavior from normal application entry points.
5. **Ecosystem proof.** Validate a small adapter consumer, then take on Drizzle dialect work and SDK feature expansion based on demand.
