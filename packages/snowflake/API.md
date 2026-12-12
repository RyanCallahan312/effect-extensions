# Snowflake API contracts

Use [the client chooser](./README.md#choose-a-client) to select a transport and [the support matrix](./SUPPORT.md) to check runtime coverage. The connector is experimental. Emulation and protocol replay establish the behavior below locally.

## Construction and lifetime

| I need | Use | What opening checks |
| --- | --- | --- |
| Independent statements in JavaScript | `createClient(options)` from `@rc312/snowflake/js` | Constructs synchronously. The first operation acquires a credential and contacts the server. |
| One physical session in JavaScript | `await openSession(options)` from `@rc312/snowflake/session-js` | Logs in before returning. |
| A shared connector pool in JavaScript | `await openPool(options, poolOptions)` from `@rc312/snowflake/session-js` | Validates options. Call `await pool.ready()` to wait for one usable session. |
| An application-scoped Effect client | `layer` from the root package for SQL API or `session-sql` for a connector. Use `poolLayer` from `session-sql` for a connector pool. | The Layer owns acquisition and cleanup. Use `layerConfig` or `poolLayerConfig` for Effect Config and the corresponding `WithHttpClient` constructor for caller-owned transport. |

Both JavaScript entry points snapshot connection settings and validate the credential shape and Fetch override at construction. A token provider is still called per SQL API request or per physical connector login. A pool shares successfully imported key material across logins and refreshes its signed JWT on demand.

Close a JavaScript handle in `finally` or use `await using` on runtimes with explicit resource management. Repeated `close()` calls share cleanup.

## SQL API

Use the `SnowflakeClient` Effect service from `@rc312/snowflake` or `createClient` from `@rc312/snowflake/js`. The client layer also supplies Effect's `SqlClient` for tagged SQL. A Promise client stays open until `close()` or async disposal. Closing cancels local work and disposes its runtime. An Effect layer belongs to the application's scope.

| Operations | Input and output |
| --- | --- |
| `query`, `queryValues` | SQL and optional positional binds for `?` placeholders. Materialize all decoded rows as named objects or ordered arrays, respectively. Column order is preserved in arrays, including repeated labels. Duplicate keys in named output are rejected after name transforms. |
| `stream`, `streamValues`, `streamBatches`, `streamValueBatches` | Stream the same decoded result as individual rows or nonempty batches. The next pull can fetch a partition. Stream construction alone does not submit SQL. |
| `streamRawBatches`, `streamRawResultBatches` | Stream wire cells as strings or SQL NULL, with ordered column metadata, the statement handle, partition index and partition count. An empty result still carries its schema. These batches preserve original column names and duplicate labels. |
| `submitStatement` | Submit a single statement and return its handle after acknowledgement. Use `{ requestId }` on the Effect call or `{ submission: { requestId } }` in the Promise options when the caller needs a recovery key. |
| `getResult`, `getResultValues`, `streamResult`, `streamResultValues`, `streamResultBatches`, `streamResultValueBatches` | Retrieve a previously acknowledged statement handle without resubmitting SQL. Stopping a detached-result read leaves the submitted statement alone. |
| `cancelStatement` | Ask Snowflake to cancel by statement handle, with a five-second request deadline. Successful acknowledgement is separate from a terminal result. |
| `insertRows` | Build a bound insert from one table, an ordered column list, and rows with matching widths. An insert can return a status row. |
| `transactionBatch` | Send a fixed list of SQL strings in one explicit transaction batch. Returns the child statement handles in submission order. There are no separate binds or interactive callbacks for this operation. Build batch text from trusted statements. |

`timeout` is the server-side statement timeout in seconds. Optional `queryTimeout` is one local budget per operation. It accepts an Effect duration such as `"10 seconds"` or a positive finite number of milliseconds. It covers credential acquisition, submission, polling, retries and requested result partitions. An already buffered batch remains readable. A paused stream checks its remaining budget before requesting more remote work.

Once an inline statement's handle is known, interruption or timeout attempts cancellation while the statement is still active. `submitStatement` uses the budget through handoff. Fetching a detached result starts a fresh budget and leaves the original statement running if the fetch times out. Before acknowledgement, use the original request ID and `retry: true` to recover the exact original statement, bindings and options. Transient poll and partition GETs can retry. SQL submission does not retry automatically.

The SQL API caps an individual JSON result body at 128 MiB and pending or error bodies at 1 MiB. It bounds body reads to 60 seconds for result bodies, five seconds for pending responses, and one second for optional error details. Apply a caller deadline to bound HTTP headers, polling and result consumption as one operation.

## Connector

Use `ConnectorSession` from `@rc312/snowflake/session` or `openSession` and `openPool` from `@rc312/snowflake/session-js`. The Effect layers in `@rc312/snowflake/session-sql` also supply a Snowflake-backed `SqlClient` with `reserve` and `withTransaction`. Session APIs and tagged SQL can share the reservation inside a transaction. A Promise callback receives a lease-bound client and an abort signal. Use that client inside the callback and await its operations before returning. Lease-bound clients expire when the scope ends.

| Operations | Input and output |
| --- | --- |
| `query`, `queryValues`, `stream`, `streamValues` | Bound SQL with the same named or positional projection rules. The Promise client also offers `streamBatches` and `streamValueBatches`. |
| `execute` | Materialize the connector envelope with query ID, format, original names, positional batches and output row count. Built-in sessions include ordered `columns` and, where known, `statementTypeId` and `rowsAffected`. |
| `describe` | Ask Snowflake for ordered column metadata and any bind count without executing the statement for rows. |
| `streamArrowBatches` | Stream decoded positional batches with metadata. A batch stays readable after advancing the stream and closing the session. |
| `streamArrowIpc` | Yield independent Arrow IPC streams with query ID, columns and row count. Requests require an Arrow response. Consume an IPC object with an Arrow reader. |
| `insertRows` | Default to scalar placeholders. Pass `bindingMode: "array"` for a single-row placeholder layout with column arrays, subject to the supported array bind types. |
| `submitAsync`, `getQueryStatus`, `getResultsFromQueryId`, `cancelQuery` | Handoff returns a Snowflake query UUID. Status returns a snapshot, and result retrieval returns the connector envelope. Cancellation requests stop by UUID. A pool borrows a session for each operation unless called through a reservation. Managed transactions reject detached submissions. |
| `withSession`, `transaction` / `withTransaction` | Pin a session without starting SQL transaction control, or pin it and run an interactive transaction. Success commits, a failed body rolls back, and confirmed commit rejection attempts rollback. Uncertain commit retires the connection. Snowflake DDL can implicitly commit. Savepoints are unsupported. |
| `stats` | The Promise pool exposes `await pool.stats()`. Effect users can pass the pooled service to `stats(session)` from `@rc312/snowflake/session-pool`. The snapshot does not lease a session and works after close. |
| `ready` | Use `await pool.ready({ timeout, signal })` in JavaScript or `ready(session, { timeout })` from `@rc312/snowflake/session-pool` in Effect. Both acquire and return one usable lease without issuing SQL. |

Use `signal` to cancel opening or an operation. Use `queryTag` on operations that submit statements. Named queries and streams accept `withoutTransforms`, and inserts also accept `bindingMode`. Positional and raw operations preserve original labels or positions. Promise `streamBatches` and `streamValueBatches` yield nonempty groups determined by the driver and Effect stream. Use raw partition or Arrow IPC APIs when server boundaries matter.

The connector's `connectTimeout` covers credential acquisition and login. `queryTimeout` bounds the connector's statement or monitoring exchange, including its status polling. It does not bound application work or subsequent result consumption. A result download has its own per-chunk deadline and bounded GET retries. Explicit cancellation has a five-second deadline. Use a caller deadline when the whole interaction needs one budget. Session renewal can retry a POST only after an explicit expiry response that establishes the statement was rejected before execution.

For a connector poll, status lookup or result GET, the driver retries at most three times on transport failures, connection resets while reading a body, or HTTP 408, 429, 500, 502, 503 and 504. Backoff starts at 250 ms and doubles with 20% jitter. A valid `Retry-After` can extend the delay. A 60-second window covers the original GET, delays and retries. If a delay cannot fit, the last error is returned. A successful pending response starts normal poll pacing. The caller's deadline can end the entire operation earlier. Caller cancellation stops the read and any pending retry. This policy never replays a POST.

Managed BEGIN, COMMIT and ROLLBACK each have a ten-second control deadline, shortened by a lower configured `queryTimeout`. In JavaScript, aborting the transaction body triggers rollback. Once the body has finished and COMMIT starts, caller abort and pool shutdown allow that bounded exchange to settle. An acknowledged commit returns the callback's result. A sent commit with an unresolved outcome fails with `commit-unknown`; use the diagnostic IDs to reconcile before retrying application work.

Connector JSON streams validate the inline envelope and wire cells before delivery, then convert rows and run column codecs in pages of up to 256. Returning early skips further conversions. A later page can fail after earlier rows were delivered. Its diagnostic row index is relative to the entire inline result. The HTTP body and parsed wire arrays still occupy memory. Downloaded JSON chunks have their own row counts. Treat batch boundaries as variable.

Connector JSON bodies are bounded to 128 MiB for query results and to 1 MiB for session-management, HTTP 202, and optional HTTP error bodies. Inline Arrow is capped at 64 MiB after base64 decoding. Individual query body reads are limited to 60 seconds for results and five seconds for HTTP 202 responses. Optional error details have a one-second budget. Signed external chunks use their separate download limits.

Pool `acquireTimeout` bounds each fresh checkout, including waiting for login. A pool-owned login may continue for other callers after an individual waiter leaves. `maxWaiting` caps additional acquisition attempts beyond `maxConnections`. A reservation uses its existing lease. `idleTimeToLive` expires idle surplus above the warm minimum. An optional `maxLifetime` starts at login and retires an aged session before reuse, including at the warm minimum. Active leases finish before retirement. Shutdown interrupts work owned by the pool and drains reservations. A session with uncertain state is retired on return. Reuse does not rely on a broad session reset.

`stats` reports open, idle, borrowed, and waiting sessions. Waiting includes checkouts waiting for login. The accumulated retirement count covers explicit invalidations, including reuse age. The renewal counts report successful and failed attempts to renew physical session credentials.

The readiness check takes a queue position like any other fresh checkout and defaults to five seconds. A smaller pool `acquireTimeout` limits that wait, and each physical login still obeys `connectTimeout`. Use readiness when startup needs confirmation that a connection is available.

Pool limits and statistics cover sessions the driver still owns. A connector session with an unresolved detached job can leave the local pool without a logout so the job can finish. Snowflake controls that session's remaining lifetime. Use the SQL API for independent background submissions when you do not need a persistent session.

### Reservations and transactions

Use Promise `withSession` or the connector service's Effect `withSession` to share temporary objects and session settings without starting a transaction. Use Promise `transaction`, connector `withTransaction`, or the connector-backed `SqlClient.withTransaction` for BEGIN, COMMIT and ROLLBACK on a pinned connection.

In Effect, tagged queries, direct connector operations, and `sql.reserve` inside a connector-backed `SqlClient.withTransaction` use its active reservation. Child fibers can use the inherited reservation while it is open. The reservation is released before `sql.afterCommit` effects run. A nested managed transaction fails because Snowflake has no savepoints. Snowflake DDL can commit a transaction implicitly.

Use `sql.withTransaction` whenever the program registers `sql.afterCommit`. The lower-level `withTransaction` from `@rc312/snowflake/session` manages the connector reservation alone. Without the SQL transaction context, Effect can run `afterCommit` immediately, even if the transaction subsequently rolls back.

In JavaScript, run transaction work through the callback's lease-bound connection. Pool methods called directly inside that callback borrow independently and a fresh checkout can wait behind the current lease. The callback connection expires when the reservation ends. The transaction callback omits `submitAsync` because detached statements cannot participate in a managed transaction. Use `withSession` for a handoff that requires a specific session.

### Deadlines

| Setting or operation | What it bounds |
| --- | --- |
| SQL API `timeout` | Server-side statement time in seconds. |
| SQL API `queryTimeout` | Local time from credential acquisition through requested result partitions. |
| Pool `acquireTimeout` | A fresh checkout's wait for an available lease. An omitted value leaves the wait to the caller's deadline. |
| Pool `ready({ timeout })` | Startup or health-check time to acquire one lease, five seconds by default. |
| Connector `connectTimeout` | One physical connection's credential and login exchange. |
| Connector `queryTimeout` | One statement or status exchange, including protocol polling. Managed transaction commands additionally have the control deadline above. |
| Connector poll, status or result GET | Up to 60 seconds per GET including its retries. A new poll has its own budget within the statement deadline. |
| Connector external chunk | A 60-second budget per external download, including its GET retries. |
| Explicit cancellation | A five-second budget. Successful cancellation acknowledgement is separate from a terminal statement result. |

Connector and pool deadlines accept Effect durations. Numeric values are milliseconds and deadlines must be finite and positive.

### Adapter results

On the connector, prefer `execute(sql, binds)` when the adapter needs metadata and affected counts together. Walk `batches` in order and call `batch.get(rowIndex, columnIndex)`. `numRows` counts rows in the returned batches. `rowsAffected` is a separate exact `bigint` populated only for recognized DML status results with valid counts. Zero and unknown are distinct. `columns` is always present for the built-in transport and optional for custom services. An alias can repeat, so map fields by index when building an ORM result.

Adapter authors can import `SessionAdapterConnection` for `execute` and `queryValues`, `SessionAdapterPool` to add a pinned transaction callback, and `ConnectorResult` for the ordered result from `@rc312/snowflake/session-js`. Keep the application responsible for pool readiness and shutdown. Discover specialized methods, such as `streamArrowIpc`, on the concrete connection when the adapter needs them.

With the SQL API, `streamRawBatches` provides wire metadata and row data together. `queryValues` provides decoded rows only. This API exposes affected-count rows when returned by Snowflake. It does not synthesize a common count field. Batch execution exposes child handles for independent retrieval. The connector executes one statement per submission and exposes one result envelope.

For pre-existing named stages, `loadCsv` and `exportCsv` in `@rc312/snowflake/stage` submit a connector `COPY INTO` and return typed per-file summaries. Use `loadCsvResult` and `exportCsvResult` to retain the query ID with the files. See the [staged CSV guide](./bench/stage-copy.md) for input constraints, error handling and recovery.

## Construct and reuse parameterized SQL

Use `identifierPath` to quote each part of a Snowflake identifier. It preserves case, keeps a literal dot inside its identifier part, and escapes embedded quotes. Supply a single part for an alias. Result name transforms still apply to aliases. Named row decoding rejects collisions, and positional rows remain available for projections with repeated labels.

```ts
import { identifierPath, parseJson } from "@rc312/snowflake/sql";

const table = identifierPath("MY_DB", "MY_SCHEMA", "Events.2026");
const insertEvent = (jsonText: string) =>
  sql`INSERT INTO ${table} ("PAYLOAD") SELECT ${parseJson(jsonText)}`;

yield * insertEvent('{"orderId":9007199254740993}');
```

For JavaScript, construct the SQL text once with `quoteIdentifierPath("MY_DB", "MY_SCHEMA", "Events.2026")` in the identifier position and `PARSE_JSON(?)` in the expression. On each call, pass serialized JSON in the bind array. Snowflake validates the JSON. Passing serialized text directly preserves numeric spelling and avoids a round-trip through JavaScript numbers.

The Effect factory creates fresh binds for each call. The Promise client reuses the SQL string with a new bind array. Both submit ordinary parameterized requests, and each execution returns its own results and metadata. The driver exposes no separate prepared-statement handle.

Effect’s `sql.insert` and `sql.updateValues` take their column list from the first record. A later record with extra keys throws. Missing fields bind as SQL NULL. Supply scalar values or single-parameter fragments in record helpers, including `sql.update`. Put expressions directly in the surrounding statement, for example `INSERT INTO EVENTS (BODY) SELECT ${parseJson(text)}`. Unsupported record fragments throw as soon as you construct the helper.

Effect's statement compiler runs before sending SQL. Unsupported builders such as `RETURNING`, or a throwing `transformQueryNames` callback, throw when using `.compile()` directly. During Effect execution these failures are defects, including when a lazy query stream is first pulled. Use Snowflake-compatible builders and keep identifier transforms total. Database rejections and result decoding failures remain typed errors.

## Bind and result types

Pass binds as dense arrays. For `insertRows`, every row must match the specified column count. Both scalar and array modes reject batches over 200,000 rows, 1,000,000 cells or an estimated 128 MiB before submission. These are driver preparation limits. Split oversized input explicitly and track each statement independently.

Bind strings, booleans, SQL NULL, finite numbers, safe integers, `bigint`, `Uint8Array`, or `Date` through the scalar API. Use explicit `{ type, value }` binds for exact decimal and temporal values. The accepted types are `FIXED`, `REAL`, `DECFLOAT`, `TEXT`, `BINARY`, `BOOLEAN`, `DATE`, `TIME`, `TIMESTAMP_TZ`, `TIMESTAMP_LTZ` and `TIMESTAMP_NTZ`. The server validates explicitly typed strings, and `Date` binds have millisecond precision. For structured data, bind serialized JSON text with a trusted expression such as `PARSE_JSON(?)`.

| SQL type | SQL API and connector JSON decoded rows | Connector decoded Arrow |
| --- | --- | --- |
| SQL NULL | `null` | `null`, including dictionary indices pointing to a null entry |
| `NUMBER` / `DECIMAL` | Scale zero is `bigint`. Scaled decimals preserve exact text. | Same numeric defaults, including within supported native containers |
| `DECFLOAT` | Exact text retaining the server spelling | Exact decimal string, with compact exponent form when appropriate |
| `BOOLEAN`, `FLOAT`, `VARCHAR` | `boolean`, `number`, or `string`, according to metadata | Same JavaScript primitives |
| `DATE`, `TIME`, timestamps | Server text. Output format and timezone can depend on the server's session settings. | `DATE` is a string counting days since the epoch. Time and timestamp seconds preserve nanosecond precision. TZ includes an offset code in minutes plus 1440. |
| `BINARY` | Owned `Uint8Array` from hex text | Own bytes with the default `binaryMode: "copy"`. Read-only views with `"view"` retain the IPC buffer. |
| VARIANT, OBJECT, ARRAY, MAP | Keep JSON and structured wire text. SQL NULL remains distinct from JSON text `"null"`. | Text for text-backed fields. Supported native layouts produce arrays, objects, or maps with string or scale-zero numeric keys. |
| VECTOR and intervals | VECTOR decodes to a positional vector using element metadata. Interval text retains the server spelling. | Supported fixed-size vectors and native interval layouts decode to their JavaScript or exact text representations. |
| Geography and geometry | Text or binary according to returned type metadata and configured output | GeoJSON, WKT and EWKT text, or WKB and EWKB bytes |
| Unrecognized type | Preserve text when the wire cell is valid. | Unsupported Arrow layouts fail decoding. |

Raw SQL API batches always use `string \| null` cells. Raw IPC preserves Snowflake's physical records, extension fields and null bitmaps. Decode with a compatible reader. When using binary views, copy individual cells before mutation, transferring buffers, or retaining a small cell from a large result. A slow consumer pulls on demand at stream concurrency one. Higher concurrency can retain several downloaded chunks at once. Fully collected results retain every decoded row or batch.

### Arrow limits

A connector client or pool shares a 512 MiB external chunk budget across active reads and physical sessions. The driver counts decompressed bytes awaiting ordered delivery and bare gzip input while it is being inflated. It reduces parallelism based on advertised sizes and checks actual bytes as they arrive. If even the next required chunk cannot fit, the read fails with a chunk error without waiting on a slow consumer. Reduce `chunkConcurrency`, `streamChunkConcurrency` or the number of simultaneous reads. Separate clients have independent budgets. Transport buffers, temporary copies, parser allocations, inline results and values held by your application can consume additional memory.

The typed Arrow reader supports up to 256 top-level columns per IPC stream. Use `streamArrowIpc` with a compatible Arrow reader for wider projections up to 1,024 columns, or split the projection. Both paths validate framing, metadata and buffer bounds, with up to 20 million rows, 512 MiB per external IPC stream, 1 MiB of metadata per message and 65,536 record and dictionary messages per stream. The inline Arrow limit is 64 MiB. Supported dictionary layouts preserve replacement and delta semantics. Raw IPC forwards validated physical layouts to the consumer, which owns decoding.

### Exact values at application boundaries

Define a serialization schema at the application boundary. For JSON, turn exact integers into decimal strings, keep scaled numbers as text, and choose an explicit encoding such as hex for binary. Serialize native MAP as ordered key/value pairs when string keys and bigint keys must stay distinct. Keep SQL NULL as JSON null, a JSON-text VARIANT `"null"` as text, and omitted fields omitted. Preserve timestamp strings when a destination needs more precision than JavaScript `Date` can hold. [Exact NDJSON recipe](./RECIPES.md#stream-exact-values-as-http-ndjson)

### Column codecs

Both clients accept a `resultCodecs(column, index)` setting for row queries and streams. Return a synchronous conversion for the original column metadata, or `undefined` to keep the normal conversion. The callback sees the exact decoded value. SQL NULL bypasses the callback. Select codecs by metadata or column position to keep behavior consistent across name transforms, positional rows and duplicate aliases. Raw partitions, connector execution envelopes and Arrow batches keep their normal wire or exact batch values.

```ts
import { createClient } from "@rc312/snowflake/js";

const client = createClient({
  account: "org-account",
  token: getToken,
  resultCodecs: (column) =>
    column.name === "PRICE" && column.scale === 4
      ? (value) => ({ decimalText: String(value) })
      : undefined,
});
```

Return a synchronous Snowflake value from a codec. The driver rejects thenables and unsupported top-level values such as JavaScript `Date` objects. Keep callbacks pure and validate complete application records separately with Effect `SqlSchema` or another runtime schema.

Diagnostics distinguish `decodeSource: "codec"` from `decodeSource: "wire"`. SQL API decode failures can carry `statementHandle` and `partitionIndex`. Connector failures can carry `queryId`, `chunkIndex` and an Arrow `batchIndex`. All indexes are zero-based. Connector chunk zero denotes the inline result, and external chunks start at one. `rowIndex` is relative to that SQL API partition, connector JSON chunk, or Arrow record batch. Column-selector failures can have only a column index.

## Diagnostics and telemetry

Both Promise APIs and Effect callers can extract safe structured fields with `getSnowflakeDiagnostics(error)` from `@rc312/snowflake/diagnostics`. Effect SQL returns a classified `SqlError`. Direct connector operations return a `SessionError`. Promise SQL API operations throw a `SnowflakeError`. Use `statementHandle` for SQL API recovery, `queryId` for connector status or retrieval, and `requestId` to identify a specific submission. SQL API transport errors also retain the old `queryId` alias. The helper accepts caught values and returns operation, kind and outcome plus validated vendor code, SQLSTATE, HTTP status and identifiers when available.

- `timeout` identifies an elapsed driver deadline or a statement timeout reported by Snowflake. A timeout can also carry `acknowledgementUnknown`.
- `rejected` identifies a statement or request rejection. Use the vendor code and SQLSTATE to decide how to handle it.
- `acknowledgement-unknown` identifies an acknowledgement that the driver could not establish. Reconcile through query history, the returned query ID, or SQL API submission recovery with the original request ID.
- `execution-unknown` means the driver received a SQL API statement handle or connector query ID but could not verify the terminal outcome. Check the existing statement or query before considering a new submission. A deadline can also set `timedOut`. A failed partition download after completion concerns result retrieval and carries the partition index when available.
- `commit-unknown` means the connector sent COMMIT and could not establish its outcome. Read application state from an independent session or reconcile against an idempotency key before considering another write.
- `overloaded` means the pool declined a checkout because the configured wait queue was full.

Use the application's Effect tracer to see connector checkout, login, submission, polling and close spans, plus SQL API exchanges, chunk downloads and decoding. Driver spans omit SQL text, values, credentials and signed URLs. To attach a scoped query tag, provide `TraceQueryTag` with value `true` and use a non-sensitive `CurrentQueryTag`. Query IDs and request IDs appear as correlation attributes when available. Effect's own tagged SQL statement spans can include compiled SQL. Use parameterization and apply your application's trace export policy to those spans.
