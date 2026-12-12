# @rc312/snowflake

An Effect SQL driver for Snowflake with a plain JavaScript interface. The default client uses the SQL API. Experimental connector sessions support streaming Arrow reads, writes and interactive transactions. The package has one peer dependency, Effect. It uses the runtime's Fetch and Web Crypto implementations. The package ships ESM. Its packed entry points work with both `import` and `require` on Node.js 22.19 and 24.11. The JavaScript and Effect interfaces have also been tested on Bun 1.4.5 and Deno 2.6.4.

## Choose a client

Does your operation need a physical Snowflake session? Start with the **SQL API client** for independent statements, row exports, and background work. Use the experimental **connector** for temporary objects, interactive transactions, pooling, or Arrow.

| I need to… | Effect entry point | JavaScript entry point |
| --- | --- | --- |
| Run a bound query, stream rows, or submit a job for another worker | `layer` or `layerConfig` from `@rc312/snowflake` | `createClient` from `@rc312/snowflake/js` |
| Use a session's temporary tables, run a transaction, or stream Arrow | `layer` from `@rc312/snowflake/session-sql` | `openSession` from `@rc312/snowflake/session-js` |
| Share connector sessions across concurrent callers | `poolLayer` from `@rc312/snowflake/session-sql` | `openPool` from `@rc312/snowflake/session-js` |

Both Effect layers provide `SqlClient` for tagged queries. The SQL API client uses account credentials per request. The connector also requires the credential owner's Snowflake username and holds a physical session. Effect scopes and layers own cleanup. In JavaScript, call `close()` in a `finally` block, and use the connection passed to a pool's `withSession` or `transaction` callback for every operation that must share a session. [Effect example](#effect) · [JavaScript example](#javascript) · [Transactions](#interactive-transactions) · [Pools](#connection-pools)

See the [API contracts](./API.md) for operation semantics, type mappings, diagnostics, and tracing. The [integration recipes](./RECIPES.md) cover Arrow export, streaming HTTP responses, background queries, and browser gateways. Existing `@rc312/effect-snowflake` users can follow the [ADBC migration guide](./MIGRATION.md) to move an application and its migration ledger to the connector.

| Long-running query | Submit | Retrieve results | Cancel |
| --- | --- | --- | --- |
| [SQL API](#handing-a-running-query-to-another-worker) | `submitStatement` returns a statement handle | `getResult(handle)` | `cancelStatement(handle)` |
| [Connector](#submit-a-query-and-read-its-result-later) | `submitAsync` returns a query ID | `getResultsFromQueryId(queryId)` | `cancelQuery(queryId)` |

## Run the account-free examples

From the repository root, with Bun and Node.js 22.19 or newer:

```sh
bun install --frozen-lockfile
bun run example:snowflake
```

The replay runs an independent bound query and a two-statement pooled transaction through both Effect and JavaScript. It checks exact integer results, transaction commit, and session logout. It needs no Snowflake account or tables. With [uv](https://docs.astral.sh/uv/) installed, `bun run --cwd packages/snowflake example:local` also runs the independent query against Fakesnow. [Bound query](./examples/first-query.mjs) · [Pooled transaction](./examples/pooled-transaction.mjs)

To try this checkout in another project, run `npm pack ./packages/snowflake` from the repository root. In the consuming project, install the resulting archive together with its Effect peer:

```sh
npm install /path/to/rc312-snowflake-0.1.0.tgz "effect@^4.1.7"
node node_modules/@rc312/snowflake/examples/account-free.mjs
```

For a warehouse connection, pass your account identifier, a warehouse your role can use, and credentials. With a programmatic access token set `tokenType: "PROGRAMMATIC_ACCESS_TOKEN"` and use the token owner's login name as `username` for a connector session. Both examples use read-only statements that need no tables. The independent query needs no pool checkout. The pooled transaction checks out a single session for both statements, then returns the session when the transaction ends. Run the Effect example with `Effect.runPromise` so the layer is disposed when the example finishes. The JavaScript examples close their client or pool in `finally`. [Runtime matrix and troubleshooting](./SUPPORT.md)

## Effect

```ts
import { layerConfig } from "@rc312/snowflake";
import { Config, Effect } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

const SnowflakeLive = layerConfig({
  account: Config.String("SNOWFLAKE_ACCOUNT"),
  warehouse: Config.String("SNOWFLAKE_WAREHOUSE"),
  token: Config.Redacted("SNOWFLAKE_TOKEN"),
  tokenType: Config.succeed("PROGRAMMATIC_ACCESS_TOKEN"),
});

const firstQuery = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql`SELECT CAST(${42} AS NUMBER(38, 0)) AS ANSWER`;
});

const rows = await Effect.runPromise(
  firstQuery.pipe(Effect.provide(SnowflakeLive))
);
console.log(rows[0]?.ANSWER); // 42n
```

Use the Snowflake-specific `SnowflakeClient` service for `query`, `queryValues`, `stream`, `streamBatches`, and `transactionBatch`. Both service tags refer to the same client. `layer(config)` accepts resolved configuration and `layerWithHttpClient(config)` uses the Effect HTTP client you supply.

For a dialect-specific SQL fragment, use `sql.onDialect({ snowflake: () => fragment })` on the Snowflake service. Portable code using the generic service can supply `sql.onDialectOrElse({ pg: pgFragment, orElse: fallback })`. The Snowflake service types reflect the SQL dialect's insert and update syntax, including its lack of a `RETURNING` clause.

## JavaScript

```js
import { createClient } from "@rc312/snowflake/js";

const client = createClient({
  account: process.env.SNOWFLAKE_ACCOUNT,
  warehouse: process.env.SNOWFLAKE_WAREHOUSE,
  token: process.env.SNOWFLAKE_TOKEN,
  tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
});

try {
  const rows = await client.query(
    "SELECT CAST(? AS NUMBER(38, 0)) AS ANSWER",
    [42],
    { signal: AbortSignal.timeout(15_000) }
  );
  console.log(rows[0]?.ANSWER); // 42n
} finally {
  await client.close();
}
```

`query` collects named rows. `queryValues` collects positional rows and preserves duplicate column names. `stream` yields named rows on demand. Repeated calls to `close()` share cleanup. `await using` works on runtimes with explicit resource management.

Use `streamValues` to read decoded values in column order, including joins that return the same label twice. `streamValueBatches` yields one array of positional rows per nonempty partition. Both use the same type conversions as `queryValues`. A worker reading a saved statement handle can use `streamResultValues` or `streamResultValueBatches`. The Effect client provides the same operations as streams.

```js
for await (const [orderId, customerId] of client.streamValues(
  "SELECT o.ID, c.ID FROM ORDERS o JOIN CUSTOMERS c ON c.ID = o.CUSTOMER_ID"
)) {
  await destination.writeOrder(orderId, customerId);
}
```

For exports, `streamBatches` yields one array per nonempty result partition. Snowflake chooses the batch sizes. Each pull delivers the next batch, so the driver can wait while the destination writes it.

```js
for await (const rows of client.streamBatches("select * from EVENTS")) {
  await destination.writeRows(rows);
}
```

Use `streamRawBatches` when the destination wants the original wire values. Each batch contains `columns`, `rows`, a `statementHandle`, and a zero-based `partitionIndex` within `partitionCount`. Cells are strings or SQL NULL in column order. This preserves decimal text and duplicate column names, and avoids constructing a named object for every row. Even an empty partition carries column names and types, plus length, precision, scale and nullability when supplied. [Snowflake result metadata](https://docs.snowflake.com/en/developer-guide/sql-api/reference)

```js
for await (const batch of client.streamRawBatches(
  "select ID, AMOUNT from ORDERS"
)) {
  if (batch.partitionIndex === 0) await destination.writeSchema(batch.columns);
  await destination.writeRows(batch.rows);
}
```

## Experimental connector sessions

The session entry points open a persistent Snowflake connector session for Arrow queries. The package uses built-in JavaScript APIs to decode both inline record batches and chunks downloaded from object storage. Supply an account, username and credential. Warehouse, database, schema and role are optional. Sessions accept OAuth (the default), a programmatic access token (`tokenType: "PROGRAMMATIC_ACCESS_TOKEN"`), an externally signed key-pair JWT (`tokenType: "KEYPAIR_JWT"`), or a PKCS#8 private key. The layer logs in once per physical session and serializes statement submission. Closing the scope normally logs out. A session with a potentially running detached statement skips logout to preserve the job. [Snowflake connector authentication](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-authenticate)

For a PAT, use the Snowflake login name of the token's owner. An Effect credential provider or a JavaScript async token provider runs at login, including when a pool opens a new physical connection. Subsequent requests use the session credentials returned by Snowflake. [Snowflake programmatic access tokens](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens) · [Python connector PAT login](https://github.com/snowflakedb/snowflake-connector-python/blob/main/src/snowflake/connector/auth/pat.py)

Set `connectTimeout: "5 seconds"` to bound a physical login, including token lookup or key-pair signing and reading the login response. JavaScript token callbacks receive an `AbortSignal` they can forward to their credential service. Existing zero-argument callbacks also work. Without a configured deadline, the connector allows 30 seconds for login response headers and another five seconds to read the body. Pool queue time falls outside the login deadline. `queryTimeout` applies to statement execution.

```ts
import { ConnectorSession } from "@rc312/snowflake/session";
import { layer } from "@rc312/snowflake/session-sql";
import { Effect, Redacted } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

const session = layer({
  account,
  username,
  warehouse,
  token: Redacted.make(oauthToken),
});
const program = Effect.gen(function* () {
  const sql = yield* SqlClient;
  const latest =
    yield* sql`SELECT ID FROM ORDERS WHERE REGION = ${region} LIMIT 1`;
  const connector = yield* ConnectorSession;
  const result = yield* connector.execute(
    "SELECT ID, AMOUNT FROM ORDERS WHERE REGION = ?",
    [region]
  );
  const first = result.batches.find((batch) => batch.numRows > 0);
  return { latest, count: result.numRows, firstAmount: first?.get(0, 1) };
});
await Effect.runPromise(program.pipe(Effect.provide(session)));
```

For Promise consumers, `openSession` resolves after login. `query` and `stream` return named rows. `queryValues` and `streamValues` preserve duplicate column labels by position. `execute` collects the result and exposes its query ID, wire format (`arrow` or `json`), ordered column names and indexed batches. A tagged Effect SQL statement’s `.raw` accessor returns the same result shape. For a DML result, `numRows` counts returned result rows and `rowsAffected` is an optional `bigint` derived from the operation's reported insert, update or delete counts.

Use `result.columns` to inspect the schema from that execution, including on a zero-row result. Built-in sessions return frozen descriptors in original column order, preserving duplicate names and the server's type, length, byte length, precision, scale and nullability when supplied. Name transforms apply to projected rows. Each batch from `streamArrowBatches` exposes the same descriptors alongside `queryId`, `names`, `numRows` and `get(row, column)`, and remains readable after session close. Custom session implementations can omit `columns`.

Typed connector queries also read dictionary-encoded Arrow fields. Repeated labels arrive as ordinary strings, numeric fields keep their normal Snowflake conversions, and a null index or an index pointing to a null entry produces `null`. Each record batch uses the dictionary in effect when the batch arrived. You can retain a batch across dictionary replacements, later chunks, and session close. Binary cells follow the session's `binaryMode` even when several rows reference the same entry. [Arrow dictionary encoding](https://arrow.apache.org/docs/format/Columnar.html#dictionary-encoded-layout)

When Snowflake supplies nested metadata, inspect `column.fields` in a connector description, a connector result, or a raw SQL API batch. OBJECT fields retain their names and order. An ARRAY or VECTOR has an element descriptor, and a MAP has a key descriptor followed by a value descriptor. Child fields can be unnamed and can themselves have fields. For example, the scale of the value in a `MAP(VARCHAR, NUMBER(20,4))` is available as `column.fields?.[1]?.scale`. The arrays and their descriptors are read-only. A reported empty field list stays empty. When the server omits the list, `fields` is undefined. Import the recursive `SnowflakeField` type from `@rc312/snowflake/values`. [Snowflake structured types](https://docs.snowflake.com/en/sql-reference/data-types-structured) · [Python connector nested metadata](https://docs.snowflake.com/en/release-notes/clients-drivers/python-connector-2026)

When a connector query returns a native Arrow List, Struct or Map, the typed APIs decode the complete cell. The same scalar rules apply at every depth. A `NUMBER(20,4)` element can be `"9007199254740993.1250"`, and SQL NULL at any level is `null`. [Snowflake structured types](https://docs.snowflake.com/en/sql-reference/data-types-structured) · [Arrow container layouts](https://arrow.apache.org/docs/format/Columnar.html#variable-size-list-layout)

| Snowflake type | Native Arrow result in JavaScript |
| --- | --- |
| `ARRAY(T)` | An array in element order, including null elements. |
| `OBJECT(...)` | A plain object with the original field names as own properties, including quoted names and `__proto__`. |
| `MAP(K, V)` | A JavaScript `Map`. VARCHAR keys are strings and scale-zero NUMBER keys are `bigint`. Use `map.get(key)` and `map.has(key)` to distinguish a missing entry from a null value. |

The same logical types can also arrive as Arrow UTF-8 or JSON text. In those formats the driver returns the original string, including numeric spelling and whitespace. To request text, open a connector session with `resultFormat: "json"`. For direct IPC access use `streamArrowIpc`. The public `SnowflakeValue`, `SnowflakeObject` and `SnowflakeMap` types are available from `@rc312/snowflake/values`. To bind a structured value, pass its JSON text and cast it in SQL, for example `PARSE_JSON(?)::ARRAY(NUMBER(20,4))`.

To inspect a statement before execution, use the connector's `describe(sql, binds?)` Effect or `await session.describe(sql, binds?, options?)` in JavaScript. Both submit the original SQL and bindings with Snowflake's `describeOnly` flag. The result contains the request's query ID, frozen column descriptors in server order, and `numberOfBinds` when the server supplies it. A pool lease or transaction uses its own physical session, so a description can reference its temporary tables. Query tags and cancellation work the same way as for queries. An Effect service supplied by an application can omit this capability, in which case the helper returns an unsupported error. [Snowflake Python connector metadata](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-example#retrieving-column-metadata)

```ts
import { describe } from "@rc312/snowflake/session";
import { Effect } from "effect";

const metadata = describe("SELECT ?::NUMBER(20,4) AS AMOUNT", ["1.5000"]);
const { columns } = await Effect.runPromise(
  metadata.pipe(Effect.provide(session))
);
```

### Submit a query and read its result later

`submitAsync` returns the query ID as soon as Snowflake acknowledges the statement. The job can already be finished when the ID arrives. The driver starts no background polling after acknowledgement. Keep the ID to check status or retrieve the result later. [Snowflake asynchronous queries](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-execute#execute-queries-asynchronously)

```ts
import { getResultsFromQueryId, submitAsync } from "@rc312/snowflake/session";
import { Effect } from "effect";

const readLater = Effect.gen(function* () {
  const id = yield* submitAsync("SELECT CAST(? AS NUMBER(38, 0)) AS N", [42]);
  const result = yield* getResultsFromQueryId(id);
  return result.batches[0]?.get(0, 0); // 42n
});
```

In JavaScript use `await session.submitAsync(sql, binds, { queryTag, signal })`. After it resolves, aborting that signal leaves the job running. If the connection fails before you receive the ID, Snowflake may have executed the statement. Check query history before resubmitting a write.

Use a pool's `withSession` to keep submission and retrieval on one physical session. The pool retires a connection used for async submission because the statement can change its session state. If the driver still has an unresolved job when the session closes, it releases local resources and skips explicit server logout. Snowflake's detached-query and session-expiry settings still apply. Managed transactions reject async submission before sending the SQL. On the same physical session you can start a managed transaction once the driver has observed all acknowledged jobs finish. After a failed job, reading its terminal status resolves that check. [Snowflake detached query behavior](https://docs.snowflake.com/en/sql-reference/parameters#abort-detached-query)

Read a query's current status with `yield* getQueryStatus(queryId)` from `@rc312/snowflake/session`, or `await session.getQueryStatus(queryId, { signal })` in JavaScript. Pass a query ID from a statement result or Snowflake query history. The session fetches a single snapshot and returns the server's status string. A failed statement can return `FAILED_WITH_ERROR`. `NO_QUERY_DATA` means the server supplied no visible record. A failed monitoring request raises a `SessionError`. [Snowflake query status](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-execute#execute-queries-asynchronously)

A physical session can check status while a query is still executing. Aborting the status request leaves that query running. A reserved session or transaction uses its existing connection. A status call on an unreserved pool checks out a connection and can wait when the pool is full.

To request cancellation, call `await session.cancelQuery(queryId, { signal })` in JavaScript or `yield* cancelQuery(queryId)` from `@rc312/snowflake/session` in Effect. Use the submitting session when available. An unreserved pool call needs a checkout, so use the connection already held inside `withSession`. Success means Snowflake acknowledged the request. Read `getQueryStatus` to confirm the outcome, since the query may finish before cancellation takes effect. [Snowflake statement cancellation](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-execute#canceling-statements)

To read an existing statement's result, pass its query ID to `getResultsFromQueryId`. This fetches the stored result, waits if it is still pending, and returns the same `ConnectorResult` as `execute`, including column metadata and ordered batches. It works with inline Arrow or JSON and downloads external chunks before returning. Use the original session when available. For a pool, `withSession` keeps the original execution and retrieval on one physical connection. Snowflake controls which results the session can read and how long they are available. [Snowflake query result retrieval](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-execute#execute-queries-asynchronously)

```ts
import { getResultsFromQueryId } from "@rc312/snowflake/session";
import { Effect } from "effect";

const firstColumn = (queryId: string) =>
  Effect.gen(function* () {
    const result = yield* getResultsFromQueryId(queryId);
    return result.batches.flatMap((batch) =>
      Array.from({ length: batch.numRows }, (_, row) => batch.get(row, 0))
    );
  });
```

In JavaScript use `await session.getResultsFromQueryId(queryId, { signal })`. Aborting retrieval stops the local wait and downloads. The original statement keeps running. A query ID that is invalid, unavailable or inaccessible produces an error. An application-supplied Effect service can omit this capability, in which case the contextual helper fails with an unsupported error.

Streams yield inline rows first. By default they fetch one external chunk when the consumer reaches it, so stopping early avoids later downloads. Raising `streamChunkConcurrency` prefetches several chunks and yields them in order. Collected queries use `chunkConcurrency`, which defaults to 4. Both settings accept integers from 1 through 64. The driver buffers one object per active download, accepts plain or gzip-wrapped data, and checks its row count.

Connector sessions request Arrow by default. Pass `resultFormat: "json"` in the Effect layer, JavaScript session or pool settings to request JSON at login. The server identifies the actual format in each response. Row APIs support both formats. The reader opens each Arrow object as an independent IPC stream and reads each JSON object as a UTF-8 sequence of comma-separated row arrays. The JSON reader applies the same column conversions to inline and external cells. Physical Arrow streams require an Arrow response. Retaining an Arrow batch can retain its source chunk in memory. [Python connector JSON reader](https://github.com/snowflakedb/snowflake-connector-python/blob/v3.18.0/src/snowflake/connector/result_batch.py#L479-L498) · [Go connector chunk reader](https://github.com/snowflakedb/gosnowflake/blob/88bd273c7870e6c12e0faf669beba6bf8c49accf/chunk_downloader.go)

Connector JSON queries and streams decode each partition into the requested named or positional rows. BOOLEAN columns accept the connector encodings `"1"` / `"0"` and `"TRUE"` / `"FALSE"`, as well as the SQL API spellings `"true"` / `"false"`. The same characters in a VARCHAR column remain strings. SQL NULL remains `null`. [Snowflake Python connector](https://github.com/snowflakedb/snowflake-connector-python/blob/v3.18.0/src/snowflake/connector/converter.py#L328-L331) · [SQL API result formats](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses)

Each storage GET uses the signed URL and any supported storage encryption headers supplied by Snowflake. The driver omits session credentials and cookies, and rejects redirects. It retries a transient download failure up to twice within a 60-second deadline for that chunk. It honors `Retry-After` on HTTP 429 and 503. Canceling the stream interrupts downloads and retry waits. These retries never resubmit the SQL statement.

Set login session parameters through `parameters`, for example `{ QUERY_TAG: "order-export", STATEMENT_TIMEOUT_IN_SECONDS: 60 }`. Values are strings, numbers or booleans. Names are case-insensitive. The client controls its result format, statement count, keep-alive and telemetry settings.

```js
import { openSession } from "@rc312/snowflake/session-js";

const session = await openSession({
  account,
  username,
  warehouse,
  token: programmaticAccessToken,
  tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
});
try {
  for await (const [id, amount] of session.streamValues(
    "SELECT ID, AMOUNT FROM ORDERS WHERE REGION = ?",
    [region]
  )) {
    await destination.write(id, amount);
  }
} finally {
  await session.close();
}
```

The Arrow reader maps text, binary, booleans, and floating-point fields to JavaScript primitives or `Uint8Array`. Scale-zero fixed numbers produce `bigint` and scaled numbers preserve exact decimal text. DATE returns days since the Unix epoch as a string. TIME returns seconds since midnight. TIMESTAMP_NTZ and TIMESTAMP_LTZ return signed epoch seconds. Seconds include nine fractional digits. TIMESTAMP_TZ appends a space and the original offset in minutes plus 1440, so `0.000000001 1770` represents one nanosecond after the epoch at +05:30. The representations match the main client's SQL API wire values. [Snowflake SQL API result formats](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses)

For Arrow BINARY, the default `binaryMode: "copy"` returns independently owned bytes per cell. For read-only processing, pass `binaryMode: "view"` to the Effect session layer, `openSession`, or `openPool`. Each non-null binary value is then a `Uint8Array` view into its IPC object and remains readable after the session closes. Retaining one view retains the whole object. Call `value.slice()` when keeping a small value long term, mutating it, or transferring its buffer to a worker. JSON results decode BINARY from hex into separate arrays in either mode.

Use `session.streamBatches(sql, binds?, options?)` to consume decoded named rows one page at a time. Use `session.streamValueBatches` for positional rows, including queries with duplicate column labels. Both work on sessions, pools and transaction callbacks. Each pull yields a nonempty array in result order. The Arrow reader currently emits up to 256 rows per page. Connector JSON delivers the nonempty rows from each partition. An empty result yields no pages. Breaking out of the loop releases the iterator and cancels any outstanding chunk reads.

```js
for await (const rows of session.streamBatches(
  "SELECT ORDER_ID, AMOUNT FROM ORDERS ORDER BY ORDER_ID"
)) {
  await destination.writeRows(rows);
}
```

In Effect, `Stream.chunks(session.stream(sql, binds))` exposes the same pages, and `Stream.chunks(session.streamValues(sql, binds))` exposes the positional form. Both preserve the session's configured chunk prefetch and binary ownership.

For column-oriented consumers, `readArrowColumn(batch, ordinal)` returns one fresh JavaScript array from a physical batch. Ordinals are zero-based, so duplicate column names are unambiguous. The built-in reader decodes cells only for the selected column, preserves SQL NULLs, and follows the session's binary ownership setting. Each batch covers its own rows.

```js
import { readArrowColumn } from "@rc312/snowflake/session-js";

for await (const batch of session.streamArrowBatches(
  "SELECT REGION, AMOUNT FROM ORDERS ORDER BY ORDER_ID"
)) {
  await destination.writeColumn(readArrowColumn(batch, 1));
}
```

Effect consumers can import the same helper from `@rc312/snowflake/session` and use it in a `Stream.map` on the session's `streamArrowBatches` result. Built-in physical batches also expose `batch.getColumn(ordinal)` directly. The helper supports custom providers that implement only indexed cell access.

Snowflake UUID values are returned as strings and SQL NULL as `null`. Bind a UUID string using `?::UUID`. The server sends UUIDs as UTF-8 text and can advertise them as `type: "text", length: 0`. Untyped SQL NULL can share that same type and length. The connector preserves the reported metadata. [Snowflake UUID type](https://docs.snowflake.com/en/sql-reference/data-types-uuid) · [ADBC's Snowflake UUID conversion](https://github.com/adbc-drivers/snowflake/blob/896ace75f374708158e1bbea766527e8d5e6f4e4/go/record_reader.go#L190-L220)

For `GEOGRAPHY` and `GEOMETRY`, choose the representation with the session parameters `GEOGRAPHY_OUTPUT_FORMAT` and `GEOMETRY_OUTPUT_FORMAT`. The driver returns GeoJSON, WKT and EWKT as strings and WKB and EWKB as `Uint8Array`. EWKB retains the encoded spatial reference identifier (SRID). When present in the manifest, `column.extTypeName` identifies the SQL domain while `column.type` describes the returned representation. A GeoJSON column can report `type: "object"` and `extTypeName: "GEOGRAPHY"`. [Snowflake geospatial output formats](https://docs.snowflake.com/en/sql-reference/data-types-geospatial#specifying-the-output-format-for-result-sets) · [Snowflake reference connector](https://github.com/snowflakedb/drivers/blob/ea16a84a6d319ac3548c5a851b47db5f468d9da1/sf_core/src/rest/snowflake/query_response.rs#L2512-L2582)

UTF-8 VARIANT, OBJECT, and ARRAY results retain their original JSON text, including large numbers. SQL NULL returns JavaScript `null`, and a JSON null returns the string `"null"`. The reader rejects native Arrow lists and structs for these semi-structured columns.

Native Arrow interval columns return exact signed integer strings. `INTERVAL_YEAR_MONTH` uses calendar months, so a negative year and eight months returns `"-20"`. `INTERVAL_DAY_TIME` uses nanoseconds, so a negative nanosecond returns `"-1"`. SQL NULL returns `null`. The reader preserves counts above 64 bits from a Decimal128 buffer. Use `BigInt(value)` for arithmetic on a non-null count. To have Snowflake format an interval for display, select `value::VARCHAR`. The JSON paths preserve the string the service supplies. For input, pass a text bind with a SQL cast such as `CAST(? AS INTERVAL YEAR TO MONTH)`. [Snowflake interval types and formats](https://docs.snowflake.com/en/sql-reference/data-types-datetime#interval-data-types) · [Snowflake’s interval converters](https://github.com/snowflakedb/drivers/blob/ea16a84a6d319ac3548c5a851b47db5f468d9da1/python_bridge/src/arrow/converters/interval.rs)

`VECTOR(INT, n)` and `VECTOR(FLOAT, n)` return an independent JavaScript number array per non-null cell through both Effect and plain JavaScript. Arrow preserves the signed 32-bit integer or IEEE Float32 value, so an encoded float near 0.1 can read as `0.10000000149011612`. The SQL API parses the numeric text the server sends, and its raw batches preserve the original string. When Snowflake supplies vector metadata, columns expose `vectorDimension` and `vectorElementType` (`INT` or `FLOAT`). Both readers check the declared dimensions. [Snowflake vector types](https://docs.snowflake.com/en/sql-reference/data-types-vector) · [Snowflake Node.js 4.0 beta result changes](https://docs.snowflake.com/en/release-notes/clients-drivers/nodejs-2026#data-type-changes)

To supply a vector from JavaScript, bind a JSON string and cast its parsed value in SQL. The parameter here is a TEXT bind. [Snowflake VECTOR conversions and binding limits](https://docs.snowflake.com/en/sql-reference/data-types-vector#vector-conversion)

```ts
const embedding = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const values = [0.25, -0.5, 0.75];
  return yield* sql`SELECT PARSE_JSON(${JSON.stringify(values)})::VECTOR(FLOAT, 3) AS EMBEDDING`;
});
```

Native Arrow `DECFLOAT` results produce exact decimal strings. Snowflake supplies a signed exponent and a big-endian signed significand for each row. For example, significand `-12300` with exponent `-4` yields `"-1.2300"`. Significand `332` with exponent `3` yields `"3.32e5"`. The connector preserves up to 38 digits and writes large exponents compactly. Zero yields `"0"` and SQL NULL yields `null`. JSON and TEXT responses retain the server's spelling. To bind an exact value, pass an explicit binding such as `{ type: "DECFLOAT", value: "1.23e-4000" }`. [Snowflake numeric types](https://docs.snowflake.com/en/sql-reference/data-types-numeric#decfloat) · [SQL API bind values](https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests#using-bind-variables-in-a-statement)

When a query is pending, the session follows its same-origin result URL until completion and honors `Retry-After`. Set `queryTimeout` for a local deadline covering submission and polling after the session becomes available. By default the server controls query duration.

If the caller interrupts a dispatched query or the local deadline expires, the connector makes one best-effort cancellation request. It uses the original submission UUID while awaiting acknowledgement and the server's query ID once known. A call still waiting for a pool slot or session permit can be interrupted without sending a statement or a cancellation. Cleanup has a five-second limit. The pool retires the physical session when the statement outcome is uncertain. An acknowledged abort can race a completed write, so check the application data before retrying. [Snowflake Node connector cancellation](https://github.com/snowflakedb/snowflake-connector-nodejs/blob/37c3a69c824f79566d42faa6b00eca01a768dd5a/lib/connection/statement.js#L1255-L1277)

The Promise session preserves a caller's `AbortSignal.reason`. A local query deadline produces a `SessionError` with `timedOut: true`. Effect SQL reports a `StatementTimeoutError` reason whose `cause` retains the connector diagnostics. Submission and polling errors include the original `requestId` after dispatch and the `queryId` once validated, including when a response body fails to download.

If Snowflake explicitly reports an expired session token, the driver uses the master token to renew, then retries the affected request once. An expired status GET repeats only that GET. A rejected submission can repeat with its original request ID, sequence and bindings when the server returned no query handle. The driver leaves ambiguous submissions alone. A failed external chunk read leaves the session available for the next statement. [Snowflake Python connector renewal](https://github.com/snowflakedb/snowflake-connector-python/blob/main/src/snowflake/connector/network.py)

Use the main SQL API client for detached execution. A statement sent through the connector can execute before the client learns its result format. Connector authentication, renewal and cloud storage still need verification on a live warehouse.

### Streaming Arrow IPC into other tools

Use `streamArrowIpc` to feed an Arrow reader, save a result object, or transfer its bytes to a worker. Effect exposes it as a function from `@rc312/snowflake/session` using the current connector session. JavaScript sessions, pools and transaction callbacks expose it as a method. The stream yields the inline IPC payload first when present, followed by external objects in order. Each item has `bytes` (a `Uint8Array`), `rowCount`, `queryId` and read-only `columns` with the original names and logical column metadata. The full physical Arrow schema travels in the bytes. These remain usable after the session closes.

Each item is a **separate IPC stream** with its own schema and dictionary state. Open a reader for each item. An item can contain several record batches. The following examples use Apache Arrow JS as an application dependency. The driver requires only Effect. [Arrow IPC stream format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format)

```ts
import { streamArrowIpc } from "@rc312/snowflake/session";
import { layer } from "@rc312/snowflake/session-sql";
import { tableFromIPC } from "apache-arrow";
import { Effect, Redacted, Stream } from "effect";

await Effect.runPromise(
  streamArrowIpc("SELECT ORDER_ID FROM ORDERS WHERE REGION = ?", [region]).pipe(
    Stream.runForEach((part) =>
      Effect.tryPromise(() => saveOrderTable(tableFromIPC(part.bytes)))
    ),
    Effect.provide(
      layer({ account, username, token: Redacted.make(oauthToken) })
    )
  )
);
```

```js
import { openPool } from "@rc312/snowflake/session-js";
import { tableFromIPC } from "apache-arrow";

const pool = await openPool({
  account,
  username,
  warehouse,
  token: oauthToken,
});
try {
  for await (const part of pool.streamArrowIpc("SELECT ORDER_ID FROM ORDERS")) {
    const table = tableFromIPC(part.bytes);
    await consumeColumn(table.getChild("ORDER_ID"));
  }
} finally {
  await pool.close();
}
```

The driver checks IPC message framing, buffer extents, row counts and top-level column names before yielding an item. It handles modern continuation-marked V4/V5 streams with up to 1,024 top-level columns and preserves nested and dictionary data. Your Arrow reader interprets the cell buffers and compression codecs. A schema-only payload yields a zero-row item. An empty result with no IPC payload yields no items. A JSON result returns a typed `unsupported` error after the original submission. The default fetches one external object on demand. `streamChunkConcurrency` controls prefetch.

### Interactive transactions

With the connector SQL layer, `sql.withTransaction` holds the physical session from BEGIN through COMMIT or ROLLBACK. Other callers using that session wait their turn. Tagged SQL and calls to the underlying `ConnectorSession` inside the transaction can see the same uncommitted writes and temporary tables. Applications using the lower-level Effect service alone can wrap a program with `withTransaction` from `@rc312/snowflake/session`.

```ts
const recordPayment = Effect.gen(function* () {
  const sql = yield* SqlClient;
  return yield* sql.withTransaction(
    Effect.gen(function* () {
      yield* sql`INSERT INTO PAYMENTS (ORDER_ID, AMOUNT) VALUES (${orderId}, ${amount})`;
      return yield* sql`SELECT SUM(AMOUNT) AS PAID FROM PAYMENTS WHERE ORDER_ID = ${orderId}`;
    })
  );
});
```

In JavaScript, issue each operation through the callback's `tx` argument. It supports the same query, execute and stream methods as the session. The Promise resolves with the callback's value after commit. A thrown error or an interrupted callback triggers rollback. The callback also receives an `AbortSignal` for its own asynchronous work.

```js
const paid = await session.transaction(
  async (tx) => {
    await tx.query("INSERT INTO PAYMENTS (ORDER_ID, AMOUNT) VALUES (?, ?)", [
      orderId,
      amount,
    ]);
    return tx.queryValues(
      "SELECT SUM(AMOUNT) FROM PAYMENTS WHERE ORDER_ID = ?",
      [orderId]
    );
  },
  { signal }
);
```

Use DML and reads in a transaction. Snowflake implicitly commits on DDL and has no savepoints. A nested `sql.withTransaction` fails before running its body. Use `sql.withTransaction` for `sql.afterCommit` callbacks. A lower-level connector transaction alone can run them before commit. An uncertain COMMIT outcome retires the session and propagates the error. Reconcile the write using application data before attempting it again. [Snowflake transaction semantics](https://docs.snowflake.com/en/sql-reference/transactions)

### Connection pools

Use `poolLayer` to provide both Effect's `SqlClient` and the lower-level `ConnectorSession` to concurrent callers. The pool opens sessions on demand. Defaults are zero minimum connections, four maximum connections and a ten-minute idle lifetime above the minimum. Each checkout owns one physical session until its query completes, its stream closes or its reservation ends. Excess calls wait for a session. Interrupting a waiter removes it from the queue.

```ts
import { poolLayer } from "@rc312/snowflake/session-sql";
import { Effect, Redacted } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

const sessions = poolLayer(
  { account, username, warehouse, token: Redacted.make(oauthToken) },
  { minConnections: 0, maxConnections: 4, idleTimeToLive: "10 minutes" }
);
const regions = ["us", "ca", "mx"];
const totals = await Effect.runPromise(
  SqlClient.use((sql) =>
    Effect.forEach(
      regions,
      (region) =>
        sql`SELECT COUNT(*) AS TOTAL FROM ORDERS WHERE REGION = ${region}`,
      { concurrency: 3 }
    )
  ).pipe(Effect.provide(sessions))
);
```

Use `withSession(program)` from `@rc312/snowflake/session` when consecutive operations need the same session's temporary objects or query history. Use `sql.withTransaction` for commit and rollback. A registered `sql.afterCommit` callback can acquire a fresh checkout after the transaction releases its connection. The lower-level pool layer is available from `@rc312/snowflake/session-pool`.

Use `poolLayerConfig` to read session settings and pool size from your Effect `ConfigProvider`. The layer resolves the settings once when built. With the default minimum of zero, it opens its first physical session on checkout. The single-session modules `/session` and `/session-sql` and the lower-level `/session-pool` export their own `layerConfig` constructors.

```ts
import { poolLayerConfig } from "@rc312/snowflake/session-sql";
import { Config } from "effect";

const sessions = poolLayerConfig(
  {
    account: Config.String("SNOWFLAKE_ACCOUNT"),
    username: Config.String("SNOWFLAKE_USERNAME"),
    token: Config.Redacted("SNOWFLAKE_TOKEN"),
    tokenType: Config.succeed("PROGRAMMATIC_ACCESS_TOKEN"),
    connectTimeout: Config.Duration("SNOWFLAKE_CONNECT_TIMEOUT"),
  },
  {
    maxConnections: Config.Int("SNOWFLAKE_POOL_SIZE").pipe(
      Config.withDefault(4)
    ),
  }
);
```

JavaScript consumers can borrow the same way. Use the callback's connection for each query that needs its session, and consume its streams inside the callback. Use `pool.transaction` for a group of writes, including when the account disables autocommit.

```js
import { openPool } from "@rc312/snowflake/session-js";

const pool = await openPool(
  { account, username, warehouse, token: oauthToken },
  {
    maxConnections: 4,
  }
);
try {
  await pool.ready();
  const rows = await pool.withSession(async (connection) => {
    await connection.execute(
      "CREATE TEMP TABLE order_ids AS SELECT ID FROM ORDERS"
    );
    return connection.queryValues("SELECT ID FROM order_ids ORDER BY ID");
  });
} finally {
  await pool.close();
}
```

The pool checks Snowflake's statement classification and reported database, schema, role and warehouse before reusing a session. It can reuse a session after ordinary reads, DML with confirmed autocommit, and driver-managed transaction control. It retires a session after DDL, manual transaction control, a changed session context, an unrecognized successful statement or an ambiguous submission. Retirement happens when the borrower releases its connection. This keeps temporary objects and changed settings within the original checkout. [Snowflake driver guidance on session reuse](https://docs.snowflake.com/en/developer-guide/driver-connections)

## Column and identifier names

Snowflake normally returns unquoted column names in uppercase. Set `transformResultNames` on the SQL API client, a connector session or a connector pool to choose application keys. Set `transformQueryNames` to map identifiers generated by Effect SQL templates and the table segments and columns passed to `insertRows`. SQL strings and bound values are sent as supplied.

```js
const client = createClient({
  ...connection,
  transformQueryNames: (name) => name.toUpperCase(),
  transformResultNames: (name) => name.toLowerCase(),
});

const [order] = await client.query(
  "SELECT ORDER_ID FROM ORDERS WHERE ORDER_ID = ?",
  [42]
);
console.log(order?.order_id);
```

The driver maps result names once per column per execution, including across SQL API partitions and external Arrow chunks. If two columns map to the same key, named reads fail with a zero-based column index. Use `queryValues` to keep both columns by position. Raw batches retain Snowflake’s original column names. Use `sql.withoutTransforms()` in Effect, or pass `{ withoutTransforms: true }` to a connector `query` or `stream` as its third argument. The same request option works on JavaScript clients and borrowed sessions. [Snowflake's duplicate column examples](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver-consume#returning-result-sets-that-contain-duplicate-column-names)

## Inserting rows

Use `insertRows` for a batch of application records. Keep a batch within 1,000,000 cells and the [estimated request size limit](./API.md#bind-and-result-types). By default the driver submits one `INSERT INTO … VALUES` statement with a positional binding for every cell. The result is Snowflake's named DML result. The table takes one to three identifier segments in database, schema, table order. Each segment and column name is quoted after applying the optional identifier transform. Use uppercase for identifiers originally created without quotes. [Snowflake bind variables](https://docs.snowflake.com/en/sql-reference/bind-variables#insert-multiple-rows-without-using-array-binds)

```ts
const insert = {
  table: ["SALES", "PUBLIC", "ORDERS"],
  columns: ["ORDER_ID", "AMOUNT"],
  rows: [
    [9007199254740993n, { type: "FIXED", value: "125.9900" }],
    [9007199254740994n, null],
  ],
} as const;

// Inside an Effect.gen program
const snowflake = yield * SnowflakeClient;
const result = yield * snowflake.insertRows(insert, { requestId });
```

The JavaScript equivalent is `await client.insertRows(insert, { submission: { requestId }, signal })`. Persist the request ID before submission if you need to recover an ambiguous write. All rows must match the column count. A local binding failure identifies the zero-based row and column before the driver sends the statement. The helper accepts 1–200,000 records per call. Snowflake documents a 200,000-row limit for SQL `VALUES` clauses and recommends keeping statements including bindings within 1 MB for reliable retries. Choose the batch size at the call site. [Snowflake INSERT limits](https://docs.snowflake.com/en/sql-reference/sql/insert#usage-notes) · [Query size and retries](https://docs.snowflake.com/en/user-guide/query-size-limits)

Connector sessions and pools accept the same `insert` object. In Effect, import `insertRows` and `withTransaction` from `@rc312/snowflake/session`. The operation uses the session provided by the layer, including the physical session reserved by a transaction.

```ts
import { insertRows, withTransaction } from "@rc312/snowflake/session";

const writeOrders = withTransaction(insertRows(insert));
```

In JavaScript, use `await session.insertRows(insert, { signal })` for a single write. To include it in a larger transaction, call `await tx.insertRows(insert)` on the callback's connection. Each batch produces one bound statement and returns the named DML acknowledgement, for example `[{ "number of rows inserted": 2n }]`. An interrupted submission may already have committed.

### Connector array binds

Pass `{ bindingMode: "array" }` to a connector session, pool, or transaction to bind a batch by column. For the two-column example above, Snowflake receives one `VALUES (?, ?)` tuple and two arrays containing the encoded values in row order. The SQL text stays the same as the number of records grows. The package sends the binding arrays inline in the query request. [Snowflake bulk insert binding](https://docs.snowflake.com/en/sql-reference/bind-variables#use-bind-variables-with-arrays-of-values)

```ts
// Effect
const importOrders = withTransaction(
  insertRows(insert, { bindingMode: "array" })
);

// JavaScript
const result = await session.insertRows(insert, {
  bindingMode: "array",
  queryTag: "orders-import",
  signal,
});
```

Each array has one Snowflake binding type. Plain `null` adopts the type of the other values in the column. An all-null column uses TEXT unless a typed null such as `{ type: "FIXED", value: null }` selects another type. The scalar encoder still governs individual cells. Bigints and safe integer numbers select FIXED, fractional JS numbers select REAL, dates select TIMESTAMP_NTZ and byte arrays select BINARY. For a column containing both whole and fractional amounts, encode each amount explicitly as FIXED decimal text to preserve precision and scale.

Incompatible types fail before submission. The error identifies the zero-based input row and column. Its parameter index identifies the column placeholder in array mode and the flattened cell in scalar mode. An insert rejected by Snowflake propagates its error. Use `bindingMode: "scalar"` to select the default expanded bindings explicitly.

## Authentication and sessions

- Use a programmatic access token (the default), an OAuth token, or an externally signed key-pair JWT. The JS interface also accepts an async token provider. The Effect interface accepts a redacted credential or an Effect that obtains one.
- For automatic JWT signing pass `{ account, username, privateKey }`. Use the user's login name and an unencrypted RSA PKCS#8 PEM. The Effect interface takes a redacted key, while the JS interface accepts a PEM string. The driver imports the signing key once and refreshes its short-lived JWT.
- Set `account` to the logical Snowflake account identifier. If Snowflake assigns a different hostname, for example for private connectivity, pass it as `host` with an optional HTTPS port. Requests send the credential to that host. The JWT still identifies the logical account. [Snowflake account URLs](https://docs.snowflake.com/en/user-guide/organizations-connect#standard-account-urls) · [Key-pair authentication](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating#using-key-pair-authentication)
- Pass the database, schema, warehouse and role explicitly for consistent execution across independent requests. Each request can include SQL API session parameters, such as `parameters: { query_tag: "daily-orders" }`.
- The SQL API client's `transactionBatch(["UPDATE ...", "INSERT ..."])` wraps fixed, trusted DML statements in one request containing BEGIN and COMMIT. It returns the statement handles for the enclosed statements. Each string must contain one complete statement. Snowflake does not support binds in multi-statement SQL API requests, and DDL can commit an open transaction. Use a connector session for bound statements across an interactive transaction. [Snowflake SQL API transaction semantics](https://docs.snowflake.com/en/developer-guide/sql-api/using-transactions)

### Query tags

Use `CurrentQueryTag` to associate a job or request with the SQL it submits. Both the SQL API client and the persistent connector read the same Effect reference at statement submission. Nested scopes can override the tag, and concurrent callers can supply different tags on the same pool. An empty string explicitly clears the tag for that submission. When the scope ends, later submissions use their enclosing scope or configured default. [Snowflake statement parameters](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-connect#setting-session-parameters) · [SQL API parameters](https://docs.snowflake.com/en/developer-guide/sql-api/reference)

```ts
import { CurrentQueryTag } from "@rc312/snowflake";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

const orders = SqlClient.use((sql) => sql`SELECT ORDER_ID FROM ORDERS`).pipe(
  Effect.provideService(CurrentQueryTag, "nightly-orders")
);
```

For an Effect stream that will be consumed elsewhere, apply `Stream.provideService(CurrentQueryTag, tag)` to the stream itself. In JavaScript, pass `{ queryTag: "nightly-orders" }` in the query or stream options. On a persistent session, `transaction(callback, { queryTag })` also tags the transaction control statements. A tag on `withSession` provides a default for the callback. Per-query options can override either default.

## Results and cancellation

The default mapping returns scale-zero fixed numbers as `bigint`, scaled decimals as exact text, floats as `number`, booleans as `boolean`, and binary as `Uint8Array`. Temporal and semi-structured columns retain their SQL API text representations. Named rows reject duplicate column names. Use aliases or positional rows for joins with overlapping names. Bind interpolations and positional parameters are sent separately from SQL.

The first response carries schema and partition metadata. Streams fetch each partition on demand by default. For large exports, set `streamPartitionConcurrency` above 1 to overlap partition downloads while retaining row order. This can hold multiple partitions in memory. Ending the stream interrupts outstanding reads. Collecting queries use `partitionConcurrency`, which defaults to 4. Both settings accept integers from 1 through 64.

By default, an awaited query or stream lets Snowflake return its result in the submission response. If execution exceeds 45 seconds, Snowflake can return a pending handle, which the driver polls. Set `asyncExecution: true` to request the handle immediately when early cancellation matters. `submitStatement` always requests a handle immediately. [Snowflake status responses](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses)

After a pending response, the driver checks status and backs off from 12 ms to one second. Set `pollInterval` for a fixed interval in milliseconds or an Effect duration. A longer server `Retry-After` takes precedence. A 429 indicating that the same statement is still running sets a minimum delay of 250 ms.

Once the driver has the handle, interruption triggers bounded, best-effort server cancellation for an owned pending query. Interrupting or losing the connection before the handle arrives can leave the statement running. Set the SQL API `timeout` in seconds for a server-side limit. The driver retries eligible result reads and submits each statement once. [Snowflake SQL API reference](https://docs.snowflake.com/en/developer-guide/sql-api/reference)

### Recovering a submission

When retrying a tagged submission by request ID, supply the original query tag along with the original SQL and bindings. Reading or cancelling an existing statement by its handle does not submit a new tagged query.

Every submission carries a request ID. To reconcile an ambiguous write across a process restart, persist a UUID before the first call and send `{ submission: { requestId } }` as the JS query options. If the acknowledgement is lost, resubmit the same statement and bindings with `{ submission: { requestId, retry: true } }`. Reuse that ID only for the original operation. Snowflake uses the ID to check whether it already executed the request. The Effect service accepts the submission object directly as its final query argument. [Snowflake request resubmission](https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests#resubmitting-a-request-to-execute-sql-statements)

### Handing a running query to another worker

`submitStatement` submits one statement asynchronously and returns Snowflake's statement handle as soon as the server acknowledges it. Persist the handle in your job record. The submitting client can then close. A new client authorized to read that statement can use the handle while Snowflake retains its result. [Snowflake SQL API status and results](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses)

```js
const handle = await client.submitStatement(
  "SELECT ID, AMOUNT FROM ORDERS WHERE REGION = ? ORDER BY ID",
  [region],
  { submission: { requestId } }
);
await jobs.saveStatementHandle(jobId, handle);

// In the export worker, using the handle from the job record
for await (const rows of workerClient.streamResultBatches(handle)) {
  await destination.writeRows(rows);
}
```

Use `getResult(handle)` for named rows, `getResultValues(handle)` for positional rows, `streamResult(handle)` for row iteration, or `streamRawResultBatches(handle)` to export the wire values with their schema. Stopping a reader releases its local HTTP resources and leaves the detached statement running. To cancel the remote execution, call `cancelStatement(handle)`. The Effect service provides the same operations with typed failures and scoped streams. [Snowflake cancellation](https://docs.snowflake.com/en/developer-guide/sql-api/reference#post-api-v2-statements-statementhandle-cancel)

## Verification

From the repository root:

```sh
bun run --cwd packages/snowflake build
bun run --cwd packages/snowflake test
node packages/snowflake/scripts/check-packed.mjs
bun run --cwd packages/effect-snowflake build
node packages/snowflake/bench/decode.mjs
node packages/snowflake/bench/bind.mjs
node packages/snowflake/bench/stream.mjs
```

The packed-package check uses npm to install local driver and Effect archives in a temporary project outside the workspace. It runs Node ESM, Node CommonJS, Bun and strict TypeScript NodeNext consumers, including the shipped examples, a caller-supplied Effect HTTP client, and a JavaScript consumer that only imports the Promise entry point. Set `SNOWFLAKE_PACKED_NODE22` or `SNOWFLAKE_PACKED_DENO` to an executable path to include additional runtimes. Set `SNOWFLAKE_PACKED_HTTP=1` to exercise each runtime's HTTP client and Web Crypto signer against a loopback server.

The packed Promise adapter fixture exercises a bound join with duplicate labels, ordered metadata, exact insert, update and delete counts, a pinned rollback, and safe diagnostics. The emulator suite also runs this consumer against Fakesnow and checks transaction visibility with a separate session. For that case alone after building, run `uv run --script packages/snowflake/e2e/run-fakesnow.py --adapter` from the repository root.

Set `SNOWFLAKE_PACKED_BROWSERS=chromium,firefox,webkit` and install the corresponding browsers for the workspace's Playwright version to include browser checks. The harness bundles the installed package and its Effect peer, then reads Arrow columns through the public JavaScript API in each browser window and a dedicated worker. It checks exact integer and decimal values and binary ownership after logout against a same-origin loopback fixture. Direct connections to a live Snowflake account from a browser have yet to be verified.

### Account-free end-to-end tests

Run `bun run test:e2e:snowflake:emulator` from the workspace root with Node.js and uv. This uses Fakesnow on loopback, a Python reference client, and protocol fixtures for cancellation, session renewal, and external Arrow results. The runner identifies optional reference clients that were skipped. [Verification and protocol evidence](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/snowflake/VERIFICATION.md#account-free-end-to-end-tests)

For the public API workflows only, run `bun run test:e2e:snowflake:api`. It checks pool readiness in Effect and JavaScript, migration audits, exact rows and decode diagnostics through both transports, and a CSV load from the stage root.

### Comparing client performance locally

Run `bun run --cwd packages/snowflake bench:emulator` from a source checkout to compare both workspace drivers with native Snowflake ADBC on one Fakesnow instance. Use `node packages/snowflake/bench/client-replay.mjs` after building to isolate decoding and client work. [Benchmarks and workload definitions](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/snowflake/bench/PERFORMANCE.md) · [Benchmark history](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/snowflake/VERIFICATION.md#comparing-client-performance-locally)

### Live verification and benchmarks

With `SNOWFLAKE_E2E=1`, `SNOWFLAKE_E2E_SESSION=1` and `SNOWFLAKE_DATABASE` set alongside the account, user, token and warehouse, the read-only query-tag test checks the exact query IDs for two statements in the current session's history. The first overrides the session tag and the second uses the login default. [Snowflake query history](https://docs.snowflake.com/en/sql-reference/functions/query_history)

For a live cross-check of the two protocols, set `SNOWFLAKE_E2E_SESSION=1` and `SNOWFLAKE_USERNAME` along with the account, warehouse, token and token type below. The suite compares bound values and temporal results against the SQL API and checks nanoseconds and an explicit timezone offset. A DECFLOAT check rebinds 38-digit values returned by both clients and asks the warehouse to compare them exactly at exponents of −4000 and +4000. It records the result types the service advertised to this connector.

The interval check binds a negative year-month value and reads signed month and nanosecond counts through Arrow and connector JSON. It includes a one-nanosecond negative interval, a value larger than an Int64, and SQL NULLs. For the SQL API it checks the returned text against the raw statement result, the expected count and Snowflake’s own VARCHAR formatting.

Set `SNOWFLAKE_E2E_SESSION_STRUCTURED=1` with the connector credentials to compare warehouse describe and JSON result metadata for a quoted OBJECT field, an ARRAY element and a MAP value. A second session requests the native structured Arrow format and checks nested decimals, MAP entries above JavaScript's safe integer range, an empty ARRAY and a SQL NULL MAP. These tests use session parameters from the Go connector's structured-type suite. [Go connector structured-type session setup](https://github.com/snowflakedb/gosnowflake/blob/c9cc609f0ec5734bbba5cf82a17306062494359e/driver_test.go#L393-L425)

Setting `SNOWFLAKE_DATABASE` also enables a cancellation check. A separate SQL API session waits for the tagged 30-second `GENERATOR` query to appear as running in query history. The connector then interrupts it, and the observer requires Snowflake's cancellation message on that same query ID. The submitting session sets a 45-second statement timeout. [Snowflake query history](https://docs.snowflake.com/en/sql-reference/functions/query_history)

Also set `SNOWFLAKE_E2E_DML=1`, `SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA` for write checks in a scratch schema. The connector test uses a session-local temporary table. It verifies affected counts, rolls back scalar and array inserts in the same transaction, and reads back a subsequent array insert with exact integers, scaled decimals, a pre-epoch timestamp, empty binary and SQL NULL. These settings also enable the SQL API write tests below.

Set `SNOWFLAKE_E2E_SESSION_CHUNKS=1` for Arrow or `SNOWFLAKE_E2E_SESSION_JSON_CHUNKS=1` for JSON with the same credentials to verify real storage downloads. Each enabled test generates 262,144 SHA-512 hashes on the warehouse, requests a 16 MB result chunk size and requires at least one external GET. It verifies the returned wire format and checks every ordered value against Node’s crypto implementation. [Snowflake session parameters](https://docs.snowflake.com/en/sql-reference/parameters#client-result-chunk-size)

To benchmark connector sessions against ADBC on a warehouse, set `SNOWFLAKE_BENCH_TRANSPORT=connector`, `SNOWFLAKE_USERNAME`, and the OAuth or PAT settings below before running `bun run --cwd packages/snowflake bench`. The streaming workload defaults to 100,000 rows. Set `SNOWFLAKE_BENCH_ROWS` to change the size or `SNOWFLAKE_BENCH_STREAM_CONCURRENCY` to overlap chunk downloads. Both drivers disable cached-result reuse, and the harness checks session identity and row digests.

Run `bun run --cwd packages/snowflake test:e2e` with `SNOWFLAKE_E2E=1`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_WAREHOUSE`, and `SNOWFLAKE_TOKEN`. The live harness defaults to OAuth. Set `SNOWFLAKE_TOKEN_TYPE=PROGRAMMATIC_ACCESS_TOKEN` for a PAT. Run `bun run --cwd packages/snowflake bench` with the same credentials and a local Snowflake ADBC driver for paired live measurements. Set `SNOWFLAKE_ADBC_DRIVER` if the manager needs the library path.

The decoder comparison times equivalent rows in memory. The local stream benchmark compares named and positional JavaScript rows and batches over the same prebuilt HTTP responses and verifies every row. The live benchmark measures client wall time for short queries and larger streams, checks the returned data, and records time to first row, throughput and sampled RSS. Both drivers use the same Effect consumer by default. Set `SNOWFLAKE_BENCH_PATH=js` to compare async iteration or `SNOWFLAKE_BENCH_ASYNC=1` to request an early handle. Each report records the modes used.
