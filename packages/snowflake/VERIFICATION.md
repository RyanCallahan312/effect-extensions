# Snowflake verification and benchmark history

Run the commands in this file from the workspace root. See the [package README](./README.md#verification) for the basic checks.

## Packed release checks

- Build and test from a fresh checkout with Bun and the lockfile.
- Run `bun run --cwd packages/snowflake test:packed` to verify the exported modules, transitive declarations, shipped docs and examples from an offline archive installed outside the workspace. It checks Node import and require, Bun, TypeScript with NodeNext and Bundler resolution, all shipped examples, and the source targets of every emitted map. It verifies the minimum Effect version declared by the driver. If the workspace uses another version, point `SNOWFLAKE_PACKED_EFFECT_DIR` at an installed copy of that exact peer. Specify the exact minimum Node executable with `SNOWFLAKE_PACKED_NODE22`. The runner reports when this check is skipped.
- Set `SNOWFLAKE_PACKED_NODE22`, `SNOWFLAKE_PACKED_DENO`, `SNOWFLAKE_PACKED_BROWSERS`, or `SNOWFLAKE_PACKED_DRIZZLE` to add those checks. Use `SNOWFLAKE_PACKED_HTTP=1` for loopback HTTP. The runner prints skipped optional checks. If npm is installed separately, set `SNOWFLAKE_PACKED_NPM_CLI` to the absolute path to the installed `npm-cli.js`.
- The package test checks both the version and the declaration and export snapshot. For an intentional API or version change, build the package first, run `node packages/snowflake/scripts/check-api.mjs --write`, and review the snapshot diff before release.
- Verify the emulator workflows with `bun run test:e2e:snowflake:emulator`. Check the version, package scope and archive intended for review against the release plan.

## Migration compatibility

To check an ADBC upgrade, build both packages with `bun run --cwd packages/effect-snowflake build` and `bun run --cwd packages/snowflake build`. Then run `uv run --script packages/snowflake/e2e/migrator-adbc.py`. This optional check loads native Snowflake ADBC 1.11.0 from its Python wheel. It covers lock contention in both directions, expired leases, numeric ordering, idempotent upgrade and switch-back, and owner replacement after partial DDL. The fixture supplies `CURRENT_SESSION()` for the predecessor's single connection. A live warehouse is still needed to establish concurrent UPDATE behavior. See [migration history](MIGRATION.md#preserve-migration-history) for the downgrade caveat.

## Account-free end-to-end tests

Run `bun run test:e2e:snowflake:api` for the public API workflows. One loopback Fakesnow server checks actual login and lease reuse, a read-only migration ledger audit, preflight rejection of malformed migration metadata, a real migration and idempotent rerun, exact materialized values, and a CSV load seeded by the Python connector. Each client uses synthetic credentials. The full suite runs these workflows as well.

| Evidence | What it verifies |
| --- | --- |
| Fakesnow | Executed reads and writes, visibility from independent sessions, pool readiness, migration ledger queries, and loading a staged file. |
| Pinned reference clients | Observed Python and optional Node or Go connector behavior on emulator and replay fixtures. Each enabled or skipped connector is reported by the runner. |
| Deterministic replay | Deadlines, malformed partitions and Arrow frames, cancellation ordering, protocol errors, and redaction. |
| Warehouse suite | Actual authentication and cloud storage, Snowflake query history, and production result compatibility cases. |

The emulator checks per-statement query tags from Effect, JavaScript and the official Python connector on the same Fakesnow instance. Each client logs in with a default tag, executes the same query twice with distinct tags and once without an override, and logs out. The validating HTTP proxy observes the request parameters and physical session token. Warehouse query-history visibility has a separate live test.

With uv and Node.js available, run this command from the repository root. It builds the package, installs the test-only Python dependencies into a uv environment, and starts a fresh in-memory server on loopback.

```sh
bun run --cwd packages/snowflake test:emulator
```

The official Python connector seeds a table through its connector protocol. The Effect SQL client reads a bound query through the public SQL API v2 and checks a large integer and a scaled decimal exactly. The plain JS client inserts a NULL, resubmits with the same request ID, and streams 10,001 ordered rows across a gzip partition boundary. Python reads the table back and verifies that the insert took effect once. The suite also retrieves detached results after the submitting client closes, cancels a pending statement and reads its terminal status, and checks SQL diagnostics on a retried failure. [Fakesnow 0.13.2](https://pypi.org/project/fakesnow/0.13.2/) · [Snowflake SQL API reference](https://docs.snowflake.com/en/developer-guide/sql-api/reference)

Fakesnow uses DuckDB, accepts a placeholder bearer token, and implements single statements. Its v2 endpoint rejects nonempty statement parameters, including the parameter used for transaction batches. Use the driver’s deterministic HTTP fixtures for retry and cancellation timing. The standalone loopback poll and gzip fixture also runs with `node --test packages/snowflake/e2e/loopback.mjs` after building.

The emulator suite also runs connector and storage servers on loopback. Python writes independently framed Arrow streams and serves them as external objects. Node checks exact values and stops a stream partway through while the storage server counts which chunks were fetched. A delayed query fixture exercises polling and cancellation from both public interfaces. The official Python connector and the package both renew an expired token, retain the original request ID and sequence, and read the same temporal IPC bytes. These fixtures cover nanoseconds and per-row offsets that Fakesnow truncates or normalizes. A second query compares scaled 8-, 16-, 32- and 64-bit integers, 38-digit Decimal128, and nullable binary cells across the Python connector, Effect SQL and plain JavaScript. Independent Arrow tests cover the ARRAY and OBJECT labels that Fakesnow reports as VARIANT.

The connector tests also run two overlapping transactions in a pool, commit one and roll back the other. The Python connector verifies the surviving writes. A schema-change test checks that a new borrower starts in the original schema.

The Arrow dictionary fixture uses PyArrow to write an initial dictionary, a replacement and a delta across three batches. The public Effect and JavaScript clients check the same independently generated values, including a dictionary inside a list, large integers and repeated binary values. A second IPC stream reuses the dictionary IDs with a new set of values. The official Python connector's Arrow table and the native Snowflake ADBC reader both returned the expected values. Fakesnow emitted ordinary UTF-8 for the executed text query, so the dictionary-specific checks use prepared IPC. [Fixture generator and reference check](./e2e/connector_dictionary.py)

For bulk writes, the proxy checks that an array-bound INSERT sends one request with one array per column. An independent Python connection checks committed values and rolled-back rows. The typed comparison covers scale-4 decimals, integers above JavaScript's safe range, fractions, booleans, DATE, TIME, all three timestamp types and typed NULLs. The wire assertion checks the TIMESTAMP_TZ offset. The database read checks the UTC instant because Fakesnow normalizes the offset. The pre-epoch timestamp round trip has a separate warehouse test. [Typed array-bind fixture](./e2e/array_bind_types.py)

The metadata suite compares the official Python connector, Effect and JavaScript on a bound SELECT with duplicate names and a bound INSERT. A separate connection checks that the target table stays empty. Fakesnow 0.13.2 can execute statement shapes its metadata handler does not recognize, including DDL. The test proxy only forwards the two known SQL shapes and requires the describe flag. The opt-in warehouse suite compares SELECT metadata with an executed result and checks a described INSERT on a temporary table.

Fakesnow 0.13.2 reported typed ARRAY and OBJECT casts as VARIANT without child metadata, and its result metadata builder failed on a MAP cast. The structured tests use prepared HTTP responses. Snowflake's Python connector 5.3.0 and the public Effect and JavaScript clients read the same native List, Struct and Map buffers. The checks include nested decimals, integers above the JavaScript safe range, a quoted OBJECT field, an own `__proto__` property, empty containers and SQL NULLs. The Python connector's Arrow table also matches the PyArrow fixture's physical types and values. [Fixture generator](./e2e/structured_arrow.py)

Fakesnow 0.13.2 can store native UUIDs and execute bound UUID casts, but its result metadata builder rejects a native UUID column. The storage test projects it as VARCHAR for readback. A separate loopback fixture serves the connector's UTF-8 UUID representation directly and checks ordinary UUID, nil UUID and SQL NULL against the official Python connector and both package interfaces.

Fakesnow 0.13.2 also fails to describe native GEOMETRY query results. The geospatial loopback suite compares Python connector 5.3, Effect SQL and the Promise client on text, exact binary values, an EWKB point with SRID 3857, and SQL NULL. The GeoJSON compatibility fixture combines the documented OBJECT manifest and UTF-8 TEXT Arrow field. The opt-in warehouse test requests GeoJSON and EWKB directly and checks the geometry bytes against Snowflake's own `ST_ASEWKB` result. [Snowflake ST_ASEWKB](https://docs.snowflake.com/en/sql-reference/functions/st_asewkb)

A loopback login fixture checks the explicit PAT request against Snowflake's official Python connector, the public JavaScript session and Effect SQL. It checks that the PAT appears in the login body and that queries and logout carry the newly issued session token. Snowflake account policies and credential acceptance require a warehouse test.

Fakesnow 0.13.2 returned zero for `SELECT '1.23e-4000'::DECFLOAT` over HTTP. The DECFLOAT fixture therefore serves independently generated Arrow bytes and compares both named and positional reads with the official Python connector's row cursor using a 50-digit decimal context. Node, Bun and Deno consume the same values through the packed JavaScript client. The fixture includes positive and negative 38-digit significands, exponent extremes and SQL NULL. Native Snowflake ADBC 1.11.0 preserved the exponent and binary significand as Arrow struct children in an independent read of these bytes.

Fakesnow 0.13.2 also rejects Snowflake's VECTOR casts. The vector fixture serves PyArrow fixed-size lists over the connector protocol, including mixed widths, signed integer bounds, Float32 rounding and null vectors split across batches. The official Python connector's row and Arrow cursors, native Snowflake ADBC and both package interfaces read the same values. The opt-in warehouse suite submits a JSON text bind and casts the result to each vector type through the connector and SQL API.

### Unofficial connector OpenAPI contract

The source checkout includes an executable OpenAPI 3.1 description of token login, query submission, status monitoring, result polling, both cancellation routes, session renewal, and logout. Each operation has `x-sources` links to the relevant lines in gosnowflake v1.17.0 and/or snowflake-sdk v2.3.1. The schema covers inline JSON, base64 Arrow IPC, and descriptors for signed storage objects. Response objects accept additional metadata. [Connector specification](./protocol/connector.openapi.yaml)

The emulator command above checks the document and validates actual requests and responses at a loopback HTTP proxy using the test-only Python package `openapi-core`. Rejection tests cover malformed credentials, query IDs and status replies, an unexpected status request body, the wrong authorization scheme, a negative chunk row count, and a cancellation missing its request ID. Assertions report the operation, direction, and error class. [HTTP validator and rejection cases](./e2e/connector_contract.py)

Fakesnow handles status requests for a completed query and an unknown ID. A controlled HTTP response exercises `RUNNING` and `FAILED_WITH_ERROR` through the Effect and JavaScript APIs and the official reference clients. The Python connector calls a missing query `NO_DATA`. This package follows the Node SDK spelling `NO_QUERY_DATA`. [Status fixtures](./e2e/connector_status.py)

The same-session result tests fetch a completed Fakesnow SELECT by its query ID. The Effect, JavaScript and official Python clients recover the original exact integer and Unicode text. A separate test inserts a row, retrieves that statement's result twice, and verifies that each read reports one affected row and the table contains exactly one row. A controlled pending result tests interruption and signed Arrow chunk downloads. Interrupting either public interface leaves its session usable and sends no abort request for the original query. [Executed result tests](./e2e/query-status.mjs) · [Chunk fixtures](./e2e/connector_chunks.py)

| Evidence | What it establishes |
| --- | --- |
| Pinned driver source | Go cancels with the original request UUID in a JSON body. Node does the same before it knows the query ID and sends a bodyless POST to the query-specific route afterward. Go sends `requestType` on renewal. Node sends `REQUEST_TYPE`. |
| Fakesnow | Both interfaces establish sessions, submit bound statements, consume results and log out. A test delays delivery of a successful autocommit `INSERT` response, interrupts the JavaScript call, and verifies one submission and one abort with the same UUID. The official Python driver independently reads the single committed row. Fakesnow's abort route acknowledges the request without stopping server work. |
| Strict fixtures | A rejected submission keeps its request UUID, sequence and body across renewal. An expired poll retries only the GET. An assigned query ID suppresses resubmission. Before acknowledgement, interruption sends the submission UUID. During a poll, it sends the query ID. Both result formats preserve row order across chunk boundaries. Signed GETs omit session authorization and cookies. |
| Live warehouse | Acceptance of real OAuth, JWT and PAT credentials, production token lifetimes, cancellation races, cloud storage signatures and encryption headers still require a warehouse. HTTP 202 pending replies are a fixture case. The pinned connectors also recognize pending codes in HTTP 200 replies. |

The harness can run the official Go and Node drivers against the same strict fixture. Both read a known JSON row after a poll expires, renew their session, retry the poll, and log out. Node also cancels before and after receiving a query ID. The Go cancellation route has source evidence only. In separate loopback probes, v1.17.0 returned `context canceled` during submission and polling before the fixture observed an abort. The runner checks operation counts for each driver and prints a skip when its environment variable is unset. To enable both on PowerShell from the repository root, use an isolated SDK installation and a checkout of the pinned Go module.

```powershell
git clone --depth 1 --branch v1.17.0 https://github.com/snowflakedb/gosnowflake.git .cache/connector-contract-go
npm install --prefix .cache/connector-reference --ignore-scripts --no-audit --no-fund snowflake-sdk@2.3.1
$env:SNOWFLAKE_REFERENCE_GO = (Resolve-Path .cache/connector-contract-go).Path
$env:SNOWFLAKE_REFERENCE_NODE = (Resolve-Path .cache/connector-reference).Path
bun run --cwd packages/snowflake test:emulator
```

To update the contract, diff the pinned driver files against a new release, including authentication providers, query response types, and chunk readers. Update the commit-and-line links and the affected schemas together. Keep fields optional when a supported driver omits them. Add an exchange to the strict fixture for changed behavior and a rejection case for each new constraint. Update the version guards in the reference clients, rerun the emulator with both enabled, and record which operations ran and which still need warehouse evidence. [Go pin and reference runner](./e2e/connector_reference.py) · [Node version guard](./e2e/reference.mjs) · [Strict session fixture](./e2e/connector_pending.py) · [Chunk fixture](./e2e/connector_chunks.py)

## Comparing client performance locally

Run these commands from the repository root. The first builds both workspace clients, starts one Fakesnow server, and loads the native Snowflake ADBC library from the pinned Apache wheel in Node. The second replays equivalent uncompressed JSON partitions in memory to isolate client-side work.

```sh
bun run --cwd packages/snowflake bench:emulator
node packages/snowflake/bench/client-replay.mjs
```

For a status-only timing, run `uv run --script packages/snowflake/bench/run-query-status.py --node-reference .cache/connector-reference --output .cache/snowflake-query-status.json` after building the package. The reference installation is described above. Two runs of 24 counterbalanced blocks each produced median snapshot times of 0.67 and 1.20 ms for Effect, 0.71 and 1.16 ms for JavaScript, and 0.77 and 1.25 ms for Snowflake's Node SDK 2.3.1. Each timed call fetched one genuine 58-byte Fakesnow response. The paired differences crossed zero in both runs. The benchmark uses the Node SDK because the installed ADBC API exposes statement progress without a Snowflake query-ID status lookup. [Status harness](./bench/query-status.mjs) · [ADBC statement API](https://arrow.apache.org/adbc/current/format/specification.html#statements)

The head-to-head benchmark reads a precomputed table, rotates execution order across eight blocks, and checks every row’s position and a SHA-256 digest. It times the official Node ADBC manager reading Arrow vectors, the Effect ADBC wrapper consuming rows, and this driver's Effect SQL interface with both async and inline submission. The wrapper uses a single connection and a constant `CURRENT_SESSION()` macro during pool startup. Both ADBC paths use the standard connector protocol. Both SQL API paths use real HTTP and Fetch decompression.

The typed workload reads 20,000 rows with a large integer, a scaled decimal, nullable text, and binary data. It compares direct ADBC with inline SQL API execution. Timing includes decoding to equivalent JS values and verifying them against an independently generated digest.

Add `--names` to compare 20,000 nine-column rows through the Effect SQL connector, the SQL API and native ADBC, with original column names and with camel-case keys. All three execute the same SQL, construct named JavaScript objects and verify their keys, ordering and content. The harness counts name-transform calls. Combine `--names --wire-replay` to measure reading the captured HTTP responses.

Use `--connector-arrow` to compare the package’s Effect session, native ADBC and the main SQL API client on the same Fakesnow instance. The session benchmark measures two consumers of the same session. One runs tagged `SqlClient` queries and streams named rows. The other calls `ConnectorSession.execute` and reads indexed Arrow cells. Both verify the same ordered rows and checksum as ADBC. Mixed-type reads include large integers, scaled decimals, nullable text and binary values. Two additional text-only benchmarks use direct Fetch with the workspace Apache Arrow JS reader or a small UTF-8 reader. Login and warmup precede timing. Add `--wire-replay` to measure client work on captured HTTP responses.

The mixed-type comparison also profiles two operations independently. One reads every Arrow cell and collects named JavaScript records from an already opened result. The other runs the benchmark's ordering, serialization and checksum checks on records built in advance. The harness alternates their order across twelve measured pairs after four warmup pairs. It then scans each column independently, rotates the scan order, and checks every value outside the timer. The report includes each column under `clientPhases.columnReads`. These medians identify expensive conversions. They cannot be added to reconstruct the streaming query, which interleaves the operations.

Run `bun run --cwd packages/snowflake bench:typed` to compare named rows on decimals with varied signs and magnitudes, binary cells ranging from empty to 1,024 bytes, Unicode text and SQL NULLs. The harness seeds one Fakesnow table from independent PyArrow data. Each sample times reading the complete result, then verifies row order, the expected digest and binary ownership. It measures both the Effect connector and native ADBC with shared views and separately owned bytes. Pass `--baseline <previous-dist>` to include a compiled version of the Effect connector on the same queries. The mixed projection also replays one captured response through both ownership modes in memory.

Add `--cpu-profile-dir <directory>` to save Node main-thread profiles for 48 public connector queries in each binary ownership mode. The profiler starts after the timed comparisons and replays the captured response in memory. The report lists the most frequently sampled frames under `clientProfile.cpuProfile`. Each run creates a new directory containing `copy.cpuprofile` and `view.cpuprofile` for inspecting stacks in DevTools. [Node CPU profiler](https://nodejs.org/api/inspector.html#cpu-profiler)

Add `--json-chunks` to measure that mixed workload as connector JSON. Both drivers log into one Fakesnow instance. A fixture on that server serves one inline row and four signed storage objects for the ordered SELECT. Two objects use HTTP gzip encoding. Each client returns named rows, and every timed sample must match the expected request count, response size and independently computed digest. This mode measures client transport and conversion using prepared responses. The default command executes the SELECT against Fakesnow’s SQL engine.

Combine `--json-chunks --baseline <path-to-dist>` to test an earlier built connector on the same server in each timed block. The saved report includes the SHA-256 of each build’s compiled session and values modules, individual paired latencies, and separate timings for parsing and converting the preloaded JSON. Both builds must resolve the installed Effect peer.

Add `--intervals` to compare native ADBC and the Effect connector on exact interval reads. Both clients get the same prepared Arrow result from Fakesnow and produce named rows containing an ID, a month count, a 64-bit nanosecond count and a Decimal128 nanosecond count. The 20,000-row fixture includes negatives, zero, NULLs and values beyond the signed 64-bit range. Each sample checks row order and an independently generated digest after timing. Fakesnow 0.13.2 rejected both `YEAR TO MONTH` and `DAY TO SECOND` in direct SQL execution, which is why this mode supplies the Arrow response.

Add `--vectors` to measure both drivers on one Fakesnow server serving identical, precomputed VECTOR responses. The workload reads 4,096 rows of 32-dimensional signed integer vectors or 512 rows of 768-dimensional float vectors, with nulls in each projection. Each client produces named rows with independently owned number arrays. The report records response size, time to headers or an ADBC reader, and time spent producing the rows. Each measured sample checks the response size, replay count, row order, vector dimensions, array ownership and an independently generated SHA-256 digest. SQL execution is outside this comparison.

For a decoder-only comparison between builds, generate the fixture from the workspace root and pass the two compiled package directories to the same script. Each directory must be able to resolve the installed Effect peer.

```sh
uv run --script packages/snowflake/bench/run-typed-decode.py --fixture .cache/typed-fixture
uv run --script packages/snowflake/bench/run-typed-decode.py --fixture .cache/typed-fixture --baseline path/to/previous/dist --candidate packages/snowflake/dist
```

Add `--decfloat` to the fixture-generation command to compare two DECFLOAT-capable builds. It generates signed coefficients from one to sixteen bytes, SQL NULLs, and large and small exponents. One projection mostly uses the shortest signed encoding, while the other mostly uses 16-byte sign extension. Python's Decimal supplies the expected values. Each report includes the IPC and ordered-result digests, built module hashes and paired timings.

Use `--vectors` on the fixture-generation command to compare two builds on the same vector IPC data as the ADBC benchmark. The in-process comparison independently times materializing a result already open in memory and performing the complete query.

Run `bun run --cwd packages/snowflake bench:emulator --arrow-ipc` to compare direct IPC consumption with native ADBC on the same Fakesnow instance. Add `--wire-replay` to time recorded responses. Both clients read two- and five-column queries over 20,000 rows through a shared Arrow JS consumer. The report includes twelve paired samples per projection. A second pass retains all Arrow batches and stops the delivery timer after the reader and statement finish. It then measures reading the cells and verifying the ordered SHA-256 digest separately. See `results[].batchDelivery` for elapsed time and whole-process client CPU time, including native ADBC threads.

Run `bun run --cwd packages/snowflake bench:chunks` for the external-chunk comparison. The public Effect SQL stream, the connector IPC stream and native Snowflake ADBC query the same local PyArrow fixture for 20,000 mixed-type rows. Each client fetches one manifest and four Arrow objects over HTTP. IPC and ADBC use the same Arrow batch consumer. The harness checks the bytes transferred, order and checksum for every sample. Add `--storage-latency-ms 15` to delay each storage response by 15 ms before headers. Each report correlates GET arrivals and socket writes with the originating query. Pass `--output <file>` to either benchmark to save the samples as JSON.

After the timed comparison, the harness reads the same result once more and keeps its decompressed SQL API responses. It times three operations separately on those partitions. One converts UTF-8 to text and parses JSON, one turns parsed cells into named rows with the package decoder, and one verifies row order and hashes the output. These independent measurements help distinguish driver work from consumer work. The JSON report includes every sample. For a decoder-only comparison on text and mixed types, run `node --expose-gc packages/snowflake/bench/wide-decode.mjs` after building.

Use `bun run --cwd packages/snowflake bench:emulator --insert` to compare writes. Each sample inserts 128 records by default. Pass `--insert-rows 512` to change the batch size. The Node ADBC and SQL API drivers execute identical literal SQL in two paths. A third path runs the public JavaScript `insertRows` API with bound values. The harness builds the SQL or bindings inside the timing interval, then reads every persisted row back and checks it against the expected contents outside the interval. The Node results include Fakesnow's handler time. After the Node runs, a separate Python ADBC reference binds the same records with PyArrow and records how many requests the native driver sends. Run `node packages/snowflake/bench/bind.mjs` to measure binding conversion alone, or add `--insert` to include SQL construction and validation.

Combine `--insert --connector-arrow` to include both literal and bound writes through the persistent connector session. Each timed Node path submits one multi-row INSERT. The connector's `insertRows` measurement includes SQL construction, binding and acknowledgement. The Python ADBC reference runs after the Node measurements on the same server. It compares an Arrow parameter table with one flattened parameter record bound to the same quoted multi-row SQL emitted by `insertRows`. The harness checks request counts, affected rows and persisted values. `--adbc-library` selects the native driver for both runtimes. The write report records its SHA-256 and ADBC GetInfo version when supplied by the driver.

Add `--insert-array` to compare native column binds through Effect and JavaScript with the default scalar binds. The report includes the observed HTTP request count, body size, SQL size, and time spent inside Fakesnow's handler. Each warmed Node path runs once per block across 14 blocks in rotating order. Both native ADBC bind controls then run eight samples on the same server. The harness checks every stored row outside the timed interval, including SQL NULL and integers above the safe JavaScript number range.

Add `--export-ndjson` to compare exporting 20,000 ordered text rows from Arrow vectors and raw SQL API partitions. Both drivers produce the same UTF-8 NDJSON bytes in blocks of 1,024 rows. Each block goes to an in-memory SHA-256 sink, so the timing measures client output without filesystem or downstream network writes. Combine with `--wire-replay` to repeat the export using captured server responses.

For a comparison focused on client work, run `bun run --cwd packages/snowflake bench:emulator --wire-replay`. During warmup the server records the exact HTTP responses for each read-only benchmark query. Measured queries use these saved bytes and statement handles. Both drivers still perform their normal network reads, decompression or Arrow conversion, and result consumption. The harness verifies that every measured request used a recorded response. To examine how streaming concurrency changes throughput under a controlled network delay, run `node packages/snowflake/bench/stream.mjs --latency-ms=15` after building.

The JSON report includes individual query latencies, time to first row, Node and server process CPU, HTTP response bytes, and server handler time. For SQL API queries it records time to response headers, time awaiting the response body, and the gap between a pending status response and the next request. For direct ADBC, it records statement setup, execution until the reader becomes available, pulling Arrow batches, consuming them in JavaScript, and closing the statement. Consumption includes the benchmark's ordering and checksum work. Server work can overlap client waits, and Windows process CPU counters are coarse for short queries. Use `--output <path>` on the emulator command to save the report, with the path relative to `packages/snowflake`. Set `SNOWFLAKE_BENCH_STREAM_CONCURRENCY` on the emulator or live benchmark to measure overlapping partition reads.

Use `bun run --cwd packages/snowflake bench:emulator --pool --output ../../.cache/snowflake-pool.json` to benchmark eight simultaneous queries with one or four warmed connections. Each driver materializes the same ordered rows and the harness checks them against independent digests. The report includes batch wall time, individual latency and a separate traced pass with pool wait, request, row materialization and server timings.

Use `bun run --cwd packages/snowflake bench:emulator --connect` to measure the first query on a new session. The harness rotates three clients through all six orders on one Fakesnow instance. After six warmup blocks, it measures 24 blocks with resolved Effect settings, an Effect Config layer and native ADBC. Every sample must send an explicit PAT login, execute the same one-row SQL, return the expected named row and log out. The report includes client wall time and Fakesnow handler time for each phase. The Node process and drivers are warm. The loopback test excludes TLS, WAN latency and warehouse startup.

### Native Snowflake ADBC 1.16.0 comparison

On Node 24.11.0, the current Effect connector and the runtime-verified native Snowflake ADBC 1.16.0 driver executed the same ordered queries against one Fakesnow 0.13.2 instance. Each sample returned 20,000 named JavaScript rows. The benchmark rotated order over twelve blocks, checked an independent digest after each timer, and verified binary ownership. Times below are median milliseconds.

| Executed projection | Effect | Native ADBC 1.16.0 |
| --- | --: | --: |
| ID and exact decimal | 15.70 | 22.03 |
| ID and owned binary | 42.69 | 51.82 |
| ID and borrowed binary | 40.55 | 49.15 |
| ID, exact decimal, Unicode text and owned binary | 54.92 | 69.92 |
| Same mixed projection with borrowed binary | 52.56 | 65.10 |

The mixed query returned 5,155,201 bytes in one response. With owned binary results, Effect spent 0.47 ms before Fetch, 31.56 ms waiting for headers, 5.81 ms reading the body and 16.85 ms converting the body into rows. The Fakesnow handler occupied 30.63 ms during the request. ADBC spent 47.82 ms executing until its Arrow reader opened and 20.47 ms converting the reader output to named rows. The median paired difference for owned results favored Effect by 14.23 ms. Individual paired differences ranged from Effect finishing 28.94 ms earlier to 6.64 ms later.

On a replay of the same body, decoding the envelope and Base64 to IPC took 6.19 ms. Opening the IPC batch took 0.23 ms. Reading previously opened batches into named rows took 11.16 ms with owned binary or 8.08 ms with views. Isolated column reads took 3.23 ms for binary copies, 0.97 ms for binary views and 2.47 ms for exact decimal strings. The binary cell reader and garbage collection accounted for 182 and 150 of 886 main-thread CPU samples on the copy path. Those timers and CPU samples measure separate runs. To reproduce, run `bench:typed` with `--adbc-library <path> --adbc-version 1.16.0 --cpu-profile-dir <directory> --output <report.json>`. [Benchmark harness](./bench/run-typed-decode-live.py)

For applications reading individual columns, `bench:typed --columns --stored-result` times fresh SQL and retrieval of an existing result on the same session. The four-column query returns 20,000 rows. All paths materialize two JavaScript arrays per batch, one for exact decimal strings and one for binary cells. A separate Python digest verifies the ordered values and NULLs. Each run uses one Fakesnow instance and twelve counterbalanced blocks. The entries are the wall-time medians from two runs.

| Reading AMOUNT and BYTES      |     Owned binary |  Borrowed binary |
| ----------------------------- | ---------------: | ---------------: |
| Effect, fresh SQL             | 46.98 / 47.98 ms | 45.26 / 45.62 ms |
| Native ADBC 1.16.0, fresh SQL | 58.02 / 57.73 ms | 55.29 / 55.05 ms |
| Effect, existing query ID     | 38.75 / 39.59 ms | 36.41 / 36.73 ms |

Every timed operation returned 5,155,201 bytes. The server observed one SQL submission for each fresh execution and one result GET with zero SQL submissions for each stored read. On the second run with owned bytes, retrieving an existing result reduced median handler time from 29.37 to 21.21 ms. Effect spent 5.01 ms extracting the two columns after fresh SQL and 5.08 ms after retrieval. ADBC spent 10.46 ms extracting the same owned columns. With borrowed binary views, fresh extraction took 2.96 ms for Effect and 7.87 ms for ADBC. Extraction is included in wall time. [Reproducible benchmark](./bench/run-typed-decode-live.py)

The dictionary benchmark returns 20,000 ordered JavaScript records containing a text ID and a nullable label drawn from 32 values. It executes a SELECT against Fakesnow and then serves two prepared Arrow representations of the same data on that instance. In the prepared responses, the ID stays plain UTF-8 and the label uses either UTF-8 or a dictionary with 16-bit indices. Every timed query requires one request and must match a Python-generated digest. An additional in-process measurement reads the exact IPC bytes into named records without HTTP.

| Prepared dictionary query                 | First run | Second run |
| ----------------------------------------- | --------: | ---------: |
| Effect connector, bounded string reuse    |   5.02 ms |    4.67 ms |
| Effect connector, decoding each reference |   6.82 ms |    7.34 ms |
| Native Snowflake ADBC 1.16.0              |   8.41 ms |    7.90 ms |

All 24 paired dictionary queries finished sooner with bounded string reuse than with either comparison client. The prepared dictionary response was 289,966 bytes, down from 3,569,041 bytes for the same values as plain UTF-8. Both drivers received the same bytes for each encoding. Reusing decoded strings reduced the connector's median time from receipt of the body to named records from 5.39 to 3.24 ms in the first run and from 5.51 to 3.08 ms in the second. Separately, opening the IPC batches took 0.14–0.15 ms, and the first indexed projection into JavaScript records took 0.67–0.74 ms. All timings exclude digest verification.

The ordinary UTF-8 controls showed smaller, mixed changes. Prepared plain results took a paired median 0.61 and 0.47 ms longer in the final build. The paired medians for the executed SELECT were 3.47 ms faster and 0.42 ms slower. All four controls had samples in both directions. Fakesnow used plain UTF-8 for the executed result. The frequency of dictionary encoding on a Snowflake warehouse remains unverified.

Run the comparison from the workspace root with the path to an extracted native ADBC driver library.

```sh
bun run --cwd packages/snowflake build
uv run --script packages/snowflake/bench/run-dictionary.py --adbc-library <path> --adbc-version v1.16.0 --output dictionary.json
```

Add `--baseline <previous-dist>` to include a second connector build in the same timed blocks. Add `--probe-only` to check the physical types and returned values once.

For JavaScript streaming, the same Fakesnow SELECT returned 20,000 rows of text, decimals and binary data. Each run rotated six consumers through 12 measured blocks and verified every output row. The table shows the median wall time in milliseconds for each of two runs. ADBC used the native Snowflake driver and materialized equivalent JavaScript records or positional arrays with independently owned binary cells.

| JavaScript result | One row per async iteration | Decoded pages | Native ADBC |
| --- | --: | --: | --: |
| Named records | 53.02 / 58.58 | 53.00 / 59.21 | 68.47 / 74.43 |
| Positional arrays | 61.19 / 58.12 | 54.81 / 56.43 | 67.29 / 69.30 |

Decoded pages reduced application-level async iterations from 20,000 to 79. ADBC supplied one physical batch on this query. Across four replays of the completed response, the paired median for named records ranged from pages taking 0.52 ms longer to finishing 1.28 ms sooner. Positional pages finished 0.27–3.20 ms sooner by the same measure. Each replay used one captured 5,155,201-byte response and verified that each of the 18,462 non-null binary cells had independent storage.

To isolate JavaScript iteration, a separate pass fed the same already-decoded named rows through the driver's async iterator into a fresh array. Row-by-row delivery took **1.43 / 1.47 ms**, versus **0.29 / 0.34 ms** for pages. Pages finished sooner in all 24 pairs. That accounts for about 1 ms of client time on this workload. SQL execution, Arrow decoding and construction of row objects were outside those timers. Run the comparison from the repository root after building both workspace Snowflake packages.

```sh
uv run --script packages/snowflake/bench/run-row-batches.py --adbc-library <path> --adbc-version v1.16.0 --output row-batches.json
uv run --script packages/snowflake/bench/run-row-batches.py --wire-replay --output row-batches-replay.json
```

On Node 24.11, two runs over 6,000 rows of native structured values took **8.77 and 8.86 ms** through Effect and **14.67 and 14.82 ms** through native Snowflake ADBC. Each run alternated the clients over 12 measured blocks after warmup. Both read the same 609,221-byte prepared response from one Fakesnow instance and materialized fresh JavaScript arrays, plain objects and ordered Maps. An independent digest checked every row after timing. The fixture repeats three rows in 20 Arrow batches and excludes server SQL execution.

After the response body arrived, Effect took 6.15–6.34 ms to return the rows. In a separate profile, decoding the body as UTF-8, parsing JSON and decoding Base64 took 0.17, 0.38 and 0.37 ms respectively. Opening all IPC batches took 0.50 ms. Reading the opened batches into named rows took 3.67 ms. Independent scans took 0.88 ms for ARRAY, 1.31 ms for OBJECT and 1.20 ms for MAP. These are separate measurements with warmed inputs. On the same profile, native ADBC took 4.30 ms to return a reader and 9.41 ms from that reader to named rows, including 6.35 ms in the JavaScript projection.

The Node ADBC reader exposes the physical nested vectors, which the benchmark converts to the same JavaScript values as the connector. The Python ADBC bridge with PyArrow 26.0.1 rejects the native driver's JSON extension annotation on the List. To reproduce the Node comparison, build both workspace driver packages and run the following from the repository root.

```sh
uv run --script packages/snowflake/bench/run-structured-arrow.py --adbc-library <path> --adbc-version v1.16.0 --output structured.json
```

The same build also ran a real Fakesnow SELECT over 20,000 ordered rows of text, fixed-scale decimals and nullable binary data. With independently owned binary cells, the two runs took **55.37 / 54.37 ms** through Effect and **70.87 / 71.32 ms** through native ADBC. With binary views, the corresponding medians were **52.58 / 52.55 ms** and **65.83 / 66.23 ms**. Each pair of clients shared one server, query and result digest. The Fakesnow handler took about 31 ms in the Effect owned-binary runs.

On the captured mixed response, extracting IPC bytes from the envelope took 6.03–6.22 ms and opening the batches took 0.22–0.23 ms. Reading those batches into named records took 11.03–11.04 ms with binary copies or 7.98–8.30 ms with views. Reading just the binary column took 3.08–3.24 ms with copies and 0.93–0.99 ms with views. These independent client timings explain where the binary ownership choice costs time.

The connector converts Arrow batches into JavaScript rows one column at a time within each 256-row page. In two Fakesnow runs on 20,000 mixed named rows, the new reader, previous build and native ADBC returned the following median wall times. Each cell lists the two runs in order.

| Binary ownership   |           Effect |  Previous Effect |      Native ADBC |
| ------------------ | ---------------: | ---------------: | ---------------: |
| Independent copies | 52.21 / 52.76 ms | 56.19 / 58.25 ms | 68.80 / 75.26 ms |
| Borrowed views     | 52.09 / 53.96 ms | 55.92 / 53.88 ms | 64.74 / 66.44 ms |

Within paired blocks, the new reader saved 3.57 and 4.75 ms with owned bytes and 3.04 and 2.59 ms with views. Replaying the exact response through the public query API isolated improvements of 1.53–2.99 ms for copies and 1.36–2.02 ms for views. In the second run’s CPU profiles, the binary cell reader accounted for 19.8% of main-thread samples with copies and 1.9% with views. An independent 64-column replay reduced the full named query from 14.86 ms to 13.57 ms over 2,048 rows. Three-row and empty queries showed paired differences of at most 0.04 ms.

To reproduce the named-row and selected-column comparisons on the same local driver binary, pass `--adbc-library <path>` and `--adbc-version 1.16.0` to `bench:typed`. Add `--columns` for the column comparison or `--output <file>` to keep the samples. Each invocation starts one Fakesnow server shared by both drivers. The mixed named-row report includes the captured response profile under `reports[].clientProfile`.

For metadata alone, build the package and run `uv run --script packages/snowflake/bench/run-describe.py --adbc-library <path>` from the repository root. The benchmark rotates through the public Effect and Promise APIs on Node and native ADBC's `ExecuteSchema` through Python because the Node ADBC binding lacks this method. The native driver supports an unbound statement for this operation. [Snowflake ADBC ExecuteSchema implementation](https://github.com/adbc-drivers/snowflake/blob/d2629a478f446528681297d3276c2bc78c41a96a/go/statement.go#L1133-L1170)

In 30 measured blocks, describing the same two nullable columns took a median of 2.96 ms through Effect, 2.98 ms through the Promise API and 2.44 ms through native ADBC. Each request returned 611 bytes and zero rows. The median time outside the Fakesnow handler was 0.85, 0.86 and 0.45 ms respectively, including loopback transport and the language binding. Each result matched the official Python connector's column metadata.

Pass `--profile` to the metadata benchmark for a separate traced pass after the comparison. On a second run, Effect took 2.73 ms overall and native ADBC took 2.43 ms. The traced Effect request spent 0.10 ms preparing the request, 2.36 ms waiting for Fetch response headers, 0.07 ms reading the response body and 0.10 ms producing the result after the body arrived. Replaying the 611-byte response through the public Effect API took 0.27 ms.

Use `--wide --profile` to describe 48 scalar columns on the same Fakesnow server. Across 30 blocks the median was 12.29 ms through Effect and 11.18 ms through native ADBC. When Effect replayed the response in memory, 0.18 ms elapsed between receiving its body and returning the schema. Use `--nested` for a separate comparison of the field metadata each client exposes from an identical 775-byte fixture. The connector retained the OBJECT attributes, ARRAY element and MAP key and value. ADBC 1.16.0 exposed five Arrow strings with top-level Snowflake type annotations and zero child fields. Add `--baseline <compiled-dist>` to measure the cost of retaining the nested descriptors. The current build spent 0.128 ms after receiving the body versus 0.087 ms for the previous build, which only returned top-level columns.

Add `--query-tag` to `bench:emulator --connect` to compare first queries with the same statement tag. The server verifies the tag on the query request from each client. With the public Effect Config layer, the tagged first query took 2.57 and 2.55 ms across two runs, versus 3.22 and 3.46 ms with native ADBC. Effect finished the query sooner in 42 of 48 paired blocks. Time from opening the session to receiving the row was 6.10 and 6.29 ms for Effect versus 7.06 and 7.20 ms for ADBC. Each client sent one login, query and logout per sample. [ADBC Snowflake statement options](https://adbc-drivers.org/drivers/snowflake/)

For a fresh session, two runs measured 6.57 and 6.52 ms from opening the Effect Config layer to completed logout, versus 8.16 ms in both runs for ADBC. The first named row arrived sooner through Effect Config in 38 of 48 paired blocks. The table shows the two median measurements in run order. Each phase has its own median.

| Fresh session           | Effect Config (ms) | Native ADBC (ms) |
| ----------------------- | -----------------: | ---------------: |
| Open                    |        3.33 / 3.31 |      3.26 / 3.47 |
| First one-row query     |        2.53 / 2.42 |      3.18 / 3.14 |
| Close, including logout |        0.66 / 0.64 |      1.66 / 1.57 |
| Open to first row       |        5.91 / 5.88 |      6.49 / 6.65 |

The Fakesnow query handler took 1.50–1.54 ms across the four measurements, and the logout handler took 0.12–0.14 ms. The largest gap was in closing the client. ADBC disposes its statement in that phase. Passing resolved settings directly to Effect took 5.83 and 5.68 ms from open to first row. Within paired blocks, the median difference for resolving Effect Config changed sign between runs.

Both drivers ran on Node 24.11.0 on Windows x64, using one Fakesnow 0.13.2 server per comparison. Each sample returned 20,000 ordered named JavaScript rows. The harness rotated execution order across 12 blocks after warmup and checked values and binary ownership outside the timer. The native driver identified itself as ADBC Driver Foundry Driver for Snowflake v1.16.0. [Driver Foundry Snowflake distributions](https://adbc-drivers.org/drivers/snowflake/)

| Workload | Effect median | Native ADBC median |
| --- | --: | --: |
| Decimal and row ID | 16.60 ms | 21.55 ms |
| Binary and row ID, owned bytes | 45.17 ms | 54.00 ms |
| Binary and row ID, borrowed bytes | 42.65 ms | 50.96 ms |
| Decimal, binary, text and row ID, owned bytes | 58.96 ms | 72.52 ms |
| Decimal, binary, text and row ID, borrowed bytes | 55.69 ms | 67.32 ms |
| UUID and row ID, prepared response | 8.65 ms | 19.62 ms |

Fakesnow executed the decimal, binary and mixed queries. On mixed rows, Effect finished first in all 12 blocks for each binary ownership mode. A separate run measured 59.18 ms versus 70.75 ms with copies and 56.99 ms versus 66.91 ms with views. In the profiled run, the default copy mode took 0.42 ms from submission to Fetch, 31.36 ms waiting for headers, 5.89 ms reading the 5,155,201-byte response and 20.08 ms from completed body to named rows. Fakesnow spent 30.36 ms in the handler, overlapping the wait for headers. ADBC took 49.92 ms from execution to opening its reader and 20.90 ms from that reader to named rows. These phase medians are calculated independently.

Replaying the mixed response in memory isolated the client work. Decoding the JSON envelope and Base64 payload took 6.10 ms, and opening the Arrow batches took 0.24 ms. Reading their cells into fresh named objects took 12.41 ms with owned copies or 8.84 ms with borrowed byte views. Timing the public query from completed response body to named rows gave 18.05 ms with copies and 14.88 ms with views.

Two subsequent runs measured 59.04 and 57.07 ms for Effect to return those 20,000 named rows with independently owned binary values. Native ADBC took 70.36 and 69.24 ms. Effect finished first in 22 of the 24 paired blocks. In the second run, replaying the 5,155,201-byte response took 6.10 ms to recover the Arrow IPC payload. With each input prepared separately, UTF-8 decoding took 0.94 ms, JSON parsing took 2.10 ms and the Effect Schema Base64 decoder took 3.10 ms. Opening the IPC batches took 0.23 ms. Constructing named rows from the open batches took 11.07 ms with owned bytes or 8.26 ms with borrowed views. The report retains the samples under `clientProfile.envelopeDecode`, `clientProfile.phases` and `clientProfile.columnReads`. Each diagnostic times its operation independently.

The `--columns` comparison runs the same four-column SQL and extracts only AMOUNT and BYTES into JavaScript arrays. In two runs, the built-in bulk reader took 5.98 and 5.97 ms to extract both columns with owned bytes, versus 10.25 and 10.84 ms for native ADBC. With views, extraction took 3.89 and 3.92 ms for Effect and 7.91 and 8.14 ms for ADBC. Compared with calling the connector's indexed getter for each cell, the bulk reader saved a paired median of 0.61–0.70 ms for copies and 0.47–0.57 ms for views. All paths checked 20,000 rows of exact decimals, bytes and NULLs against a Python-generated digest.

Including the query and transfer, owned-column reads took 49.28 and 51.45 ms for Effect versus 58.29 and 60.53 ms for ADBC. The borrowed-view wall times varied more, at 47.38 and 58.75 ms for Effect versus 55.25 and 58.21 ms for ADBC. For the connector's default mode, the report gives extraction time under `reports[0].results.connector.phases.columnExtractionMs`. The same report includes `pairedColumnProjectionMs` for within-block comparisons.

The profiler then read each column from the same opened Arrow batch, ten times per column, and verified every value outside the timer. The text ID took 0.50 ms, the exact scaled decimal 2.44 ms, and nullable Unicode text 2.55 ms. Reading the binary column took 3.64 ms with owned copies and 0.91 ms with borrowed views. Each scan fills a fresh array. The JSON report contains the samples in `reports[].clientProfile.columnReads` for the mixed projection.

The current decoder reuses complete ASCII cells during sequential text reads. After two consecutive scans that start with multibyte text, it decodes individual cells for the rest of its bounded window. On Node 24, two isolated 20,000-row runs saved 0.51–0.60 ms per mixed Unicode column versus the previous reader. The corresponding dense-Unicode differences ranged from 0.49 ms faster to 0.04 ms slower. Invalid UTF-8 still fails when its cell is read.

Two 20-block Fakesnow runs compared the current decoder, preceding build and native ADBC 1.16.0 on the same mixed rows. With owned bytes, the current build took 56.33 and 55.72 ms, the preceding build 58.63 and 56.54 ms, and ADBC 70.38 and 67.79 ms. For the current build minus the preceding build, the median paired differences were +0.47 and −0.48 ms. Full-query improvement from this decoder change remains uncertain. With borrowed bytes the current build took 54.57 and 52.68 ms versus 65.66 and 64.32 ms for ADBC. Each ownership mode finished ahead of ADBC in 38 of 40 paired blocks. All modes verified the same ordered result.

For 128-row writes on one Fakesnow instance, connector `insertRows` took 38.92 ms end to end. The same SQL with 256 scalar binds through the native Python ADBC interface took 56.84 ms. Each sample made one HTTP request and the harness verified all 128 persisted values. Fakesnow handler medians were 37.28 ms and 32.80 ms respectively. The Python samples ran after the Node samples. The same-runtime literal INSERT comparison took 38.28 ms through the connector and 42.74 ms through native Node ADBC. All ADBC paths loaded the same version-verified v1.16.0 library.

A separate run measured column binding on Fakesnow 0.13.2 with the same native ADBC 1.16.0 library. Times are median milliseconds from preparing the insert through acknowledgement.

| Write path | 128 rows | 512 rows | HTTP writes for 512 rows | Fakesnow handler for 512 rows |
| --- | --: | --: | --: | --: |
| Connector via JS, default scalar binds | 33.46 | 126.25 | 1 | 124.43 |
| Connector via Effect, column binds | 274.36 | 1,094.98 | 1 | 1,093.33 |
| Connector via JS, column binds | 274.61 | 1,090.64 | 1 | 1,088.84 |
| Native ADBC via Python, Arrow `executemany` | 377.04 | 1,477.43 | 512 | 1,306.26 |
| Native ADBC via Python, flattened scalar binds | 35.18 | 127.58 | 1 | 119.80 |

At 512 rows, the connector's column-bound request body was 50,308–50,309 bytes, down from 85,485 bytes with scalar binds. Its SQL stayed at 62 bytes. Fakesnow calls its cursor once per bound row. It executes expanded SQL in a single cursor call. Subtracting the matched handler time from each JS sample left a paired median difference of 0.32 ms between the two modes, with differences in both directions. That residual includes loopback I/O and scheduling. Warehouse throughput still needs a live measurement. [Fakesnow cursor implementation](https://github.com/tekumara/fakesnow/blob/main/fakesnow/cursor.py)

For the standard 512-row native ADBC write, building the two Arrow columns took 0.18 ms and the synchronous `executemany` call took 1,477.25 ms. Building a flattened one-record Arrow table and its SQL took 3.92 ms and execution took 123.72 ms. Both reused a Python DBAPI cursor. As a same-runtime control, identical literal SQL took 136.57 ms through Node ADBC and 136.12 ms through the connector. Across 14 paired blocks, the median difference after subtracting each handler's time was 0.31 ms in the connector's favor, with samples in both directions.

Run `node packages/snowflake/bench/array-bind-profile.mjs` from the repository root after building to profile the client without HTTP. On Node 24, preparing 2,048 typed rows took 0.94 ms with scalar binds and 0.78 ms with column binds. Serializing the prepared request to JSON took 1.49 ms and 0.33 ms respectively. Measured together, preparation and serialization took 2.54 ms and 1.29 ms, and the uncompressed JSON shrank from 779,718 to 326,963 bytes. For one row, the scalar request was 12 bytes smaller and about a microsecond faster. The reported phases have independently measured medians.

The column encoder visits cells by index. In two same-process comparisons with the preceding implementation, eliminating a temporary iterator pair per cell reduced preparation time by 16–20% at 2,048 rows. Preallocating each column's backing array gave no consistent additional gain.

Fakesnow cannot project a native UUID column over this protocol. The UUID comparison served identical prepared Arrow bytes on loopback and checked canonical UUID strings and SQL NULL against an independent Python digest. ADBC returned an `arrow.uuid` vector of 16-byte values. Its measured JavaScript consumer formatted those values as strings to match the Effect result. This measures the cost to deliver canonical strings.

The `--positional` run tested `queryValues` against native ADBC delivering the same ordered JavaScript arrays. Both consumers allocated each positional row at its known width. On 20,000 mixed rows the current driver took **56.39 ms** with owned binary copies and **53.64 ms** with borrowed views. Native ADBC took **69.58 ms** and **64.97 ms** respectively. The previous driver took 58.26 ms and 53.67 ms in the same rotating 12 blocks. End-to-end time includes the Fakesnow query and transfer.

Replaying the completed response in memory, unpacking the envelope and Base64 took 5.61 ms, opening the IPC batches took 0.24 ms, and reading cells into positional rows took 10.98 ms with copies or 8.12 ms with views. All modes matched the independently generated row digest.

For comparisons with a previous build, the profiler measures all public query paths under matched warmup before running the current build's individual decoder measurements. An earlier profiler warmed the current decoder more and reported a 2.59–3.38 ms advantage between two byte-identical builds. With the corrected profiler, the median positional baseline-minus-current deltas on the captured Fakesnow body were 0.14 ms with copies and 0.73 ms with views. A separate 20,000-row identical-build control measured differences of 0.06 ms and 0.86 ms respectively. The size of any gain from preallocating positional arrays remains uncertain. A separate named-row run measured 57.52 ms for Effect and 68.62 ms for ADBC with owned copies, or 55.00 ms and 65.63 ms with borrowed views.

To reproduce, pass the path to the extracted Driver Foundry library. The report includes its SHA-256 and the version read from the native driver before timing.

```sh
bun run --cwd packages/snowflake bench:typed --adbc-library <path> --adbc-version v1.16.0 --output executed.json
bun run --cwd packages/snowflake bench:typed --columns --adbc-library <path> --adbc-version v1.16.0 --output columns.json
bun run --cwd packages/snowflake bench:emulator --connect --adbc-library <path> --adbc-version v1.16.0 --output connections.json
bun run --cwd packages/snowflake bench:typed --uuids --adbc-library <path> --adbc-version v1.16.0 --output uuids.json
bun run --cwd packages/snowflake bench:typed --positional --adbc-library <path> --adbc-version v1.16.0 --baseline <previous-dist> --output positional.json
bun run --cwd packages/snowflake bench:emulator --insert --connector-arrow --insert-rows 128 --adbc-library <path> --adbc-version v1.16.0 --output inserts.json
bun run --cwd packages/snowflake bench:emulator --insert --connector-arrow --insert-array --insert-rows 512 --adbc-library <path> --adbc-version v1.16.0 --output array-inserts.json
```

To isolate text decoding, run `node --expose-gc packages/snowflake/bench/text-decode.mjs <previous-dist> packages/snowflake/dist` from the repository root. It alternates the two decoders on the same IPC bytes for ASCII, dense Unicode, mixed Unicode, null and empty strings, and oversized cells. Each sample checks every decoded cell against the original strings outside the timer.

### Pinned Snowflake ADBC 1.11.0 comparisons

This run used Node 24.11.0 on Windows x64, Snowflake ADBC 1.11.0, Fakesnow 0.13.2 and DuckDB 2.0.1. Each pair used one server, identical SQL and independently verified row order and values. Times are median wall milliseconds after warmup. Replay serves the recorded HTTP responses on loopback, so the client still transports the bytes, decodes them and consumes the rows.

| Fresh PAT session                       | Effect connector | Native ADBC |
| --------------------------------------- | ---------------: | ----------: |
| Open session                            |          3.46 ms |     3.40 ms |
| First query through materialized row    |          2.55 ms |     3.15 ms |
| Start of login through materialized row |          5.94 ms |     6.53 ms |
| Close resources and log out             |          0.72 ms |     1.19 ms |

The Effect connector returned the row first in 21 of 24 pairs, with a median paired difference of 0.72 ms. Fakesnow spent 2.36 ms in the Effect login handler and 2.38 ms in the ADBC login handler. The query handlers took 1.52 ms and 1.48 ms respectively. Every measured session made exactly three HTTP requests. Phase medians are calculated independently.

| Single-session query | Effect SQL connector | Native ADBC | Effect SQL connector, replay | Native ADBC, replay |
| --- | --: | --: | --: | --: |
| 1 text row | 2.57 | 3.47 | 0.67 | 1.49 |
| 20,000 text rows | 25.61 | 36.30 | 13.03 | 19.79 |
| 20,000 mixed-type rows | 39.10 | 49.60 | 25.26 | 35.60 |
| 20,000 rows × 9 text columns, original names | 50.71 | 75.19 | 22.08 | 45.77 |
| 20,000 rows × 9 text columns, camelCase names | 50.89 | 75.35 | 22.34 | 47.66 |

On the nine-column replay, an independent timer measured 3.92 ms for reading the open Arrow batches into 20,000 camelCase records. Verifying the keys, row order and checksum on records built in advance took 9.28 ms. Each driver made one request, received 2,790,872 bytes and called the name mapper nine times per mapped query. Sequential access to short ASCII cells shares a bounded text decode. Sparse lookups and multibyte text retain cell-level decoding.

On the mixed-type replay, both clients read the same 1,574,056-byte response, and Fakesnow spent 0.11 ms serving it. The low-level Effect connector opened the Arrow result in 4.32 ms and spent 19.92 ms reading cells and verifying them. Reading cells from an opened result into JavaScript records in isolation took 4.48 ms. Checking order, serializing values and computing the checksum on records built in advance took 10.89 ms. In individual column scans, formatting exact decimals took 2.91 ms and copying the four-byte binary values took 0.58 ms. Each of the other three columns took under 0.39 ms. ADBC took 8.91 ms to open its reader, 1.03 ms to pull batches and 24.80 ms to consume cells with the same verification. These phase medians come from separate samples.

The public SQL API client used a different response format. For the same 20,000 mixed rows its wall time was 179.26 ms with Fakesnow executing the query and serving partitions, and 29.71 ms on replay. Fakesnow spent 145.64 ms in its SQL API handlers during the executing comparison.

An earlier `bench:typed --baseline` run used the same varied dataset. Each query returned named rows in one HTTP response. Twelve blocks compared the decimal projection. Twenty blocks rotated both drivers' ownership modes and the previous Effect build on each binary projection.

| Varied Fakesnow projection | Previous Effect, copy | Effect, copy | ADBC, copy | Effect, view | ADBC, view |
| --- | --: | --: | --: | --: | --: |
| Decimal and row ID | 16.20 ms | 16.72 ms | 22.51 ms | — | — |
| Binary and row ID | 45.78 ms | 43.26 ms | 62.69 ms | 40.87 ms | 59.04 ms |
| Decimal, binary, text and row ID | 57.94 ms | 58.30 ms | 79.08 ms | 54.75 ms | 76.50 ms |

With borrowed views, the Effect connector returned the mixed rows before native ADBC in all 20 comparisons. Both drivers' 16,783 nonempty binary cells shared one backing buffer per result. The mixed response was 5,155,201 bytes. Effect spent a median 0.43 ms preparing the request, 31.39 ms waiting for headers, 5.97 ms reading the body and 16.51 ms decoding it into named rows. Fakesnow spent 30.33 ms in the handler, overlapping the wait for headers. ADBC took 58.78 ms from execution to opening its reader and 16.79 ms from the reader to named rows. With owned bytes, the corresponding post-body phase for Effect took 19.93 ms and ADBC's reader-to-rows phase took 19.70 ms.

Replaying the captured response in memory took 17.31 ms through the public Effect query with copies and 14.61 ms with views. Across twelve paired samples, views saved a median 2.74 ms. Measured independently, decoding the JSON envelope and Base64 payload to 3,865,688 IPC bytes took 6.17 ms. Opening the Arrow batch took 0.24 ms. Reading its cells into 20,000 fresh named objects through the batch getters took 12.00 ms with copies and 8.56 ms with views. The harness verified ordered values and backing-buffer ownership outside each projection timer.

With `--json-chunks`, the same 20,000 mixed rows arrived as a prepared JSON manifest and four external objects totaling 3,621,342 bytes. Across twelve paired blocks, median wall time was **47.93 ms** for the direct JSON decoder, **51.02 ms** for the previous connector, **78.10 ms** for native ADBC with binary views and **80.26 ms** for ADBC with independently owned bytes. The direct decoder finished first in all twelve blocks, with a median paired improvement of 2.96 ms over the previous connector. Every sample made five requests and matched the ordered digest from the executed Arrow workload.

On the Effect path, 38.85 ms elapsed between starting the first storage GET and finishing the last response body. Downloads, decompression and decoding of earlier objects overlap in that interval. Another 6.57 ms elapsed before the named rows were ready. A separate profile over the 6,885,382 bytes of preloaded, decompressed row data measured 13.95 ms for UTF-8 decoding and JSON parsing. Turning parsed cells into named rows took 12.27 ms with direct decoding and 12.96 ms with the previous positional decoder and projection. These independent medians exclude network I/O and digest verification. ADBC with owned bytes took 61.77 ms from execution to opening its reader and 17.76 ms from reader to named rows.

In a paired comparison against the prior decoder on the same PyArrow data, reading an already opened result into named binary rows fell from 7.30 to 5.44 ms. The mixed projection fell from 16.14 to 14.61 ms. Both improved in all twelve pairs. The complete mixed query through the in-process Fetch fixture took 30.92 ms before the change and 28.67 ms after, with individual differences in both directions.

For native DECFLOAT, the decoder reads wide significands in 64-bit words. In a separate in-process comparison against the initial byte-at-a-time implementation, collecting 20,000 named rows took 9.35 ms versus 12.95 ms with mostly minimal-width inputs, and 11.56 ms versus 19.62 ms with mostly 16-byte inputs. Every output matched an independently computed Python Decimal digest.

On the prepared interval workload, the Effect connector returned 20,000 named rows in **12.15 ms** and native ADBC in **20.78 ms**. Effect finished first in 11 of 12 paired runs. Each query received the same 1,094,138-byte response. The ADBC consumer read the contiguous Int64 values with their validity bitmap and converted Decimal128 values to signed count strings. Both outputs matched the Python fixture’s ordered digest.

Effect took 2.08 ms to read the response body and 8.40 ms from the completed body to named rows. In a separate in-memory profile, opening eight IPC batches took 0.19 ms and reading their cells into named objects took 5.17 ms. Scanning just the wide Decimal128 nanoseconds took 1.40 ms, compared with 0.90 ms for Int64 nanoseconds, 0.85 ms for months and 0.43 ms for the text ID. ADBC took 8.27 ms from execution to opening its reader and 11.75 ms from reader to named rows. The column scans and in-memory timings run separately from the end-to-end query.

The precomputed VECTOR replay produced these median wall times across twelve paired samples. Both drivers returned a fresh JavaScript array per non-null embedding.

| VECTOR projection | Effect connector | Native ADBC | Response body |
| --- | --: | --: | --: |
| 4,096 rows × 32 signed integers | 5.51 ms | 10.44 ms | 770,076 bytes |
| 512 rows × 768 floats | 11.02 ms | 18.74 ms | 2,169,032 bytes |

For 768-dimensional vectors, our connector spent 3.06 ms reading the response body and 6.91 ms decoding the response into named rows. ADBC spent 11.80 ms executing until its reader opened and 6.47 ms pulling batches into named rows. Fakesnow took 0.13 ms to serve the prepared response for either driver. Each query made one HTTP request.

| Eight concurrent 250-row queries | Effect SQL batch median | ADBC batch median | Effect SQL individual p95 | ADBC individual p95 |
| --- | --: | --: | --: | --: |
| 1 connection | 31.64 | 39.24 | 34.13 | 40.23 |
| 4 connections | 20.96 | 25.25 | 21.28 | 28.95 |

Each warmed batch used eight HTTP requests and transferred 215,428 response-body bytes with either driver. With four connections, the Effect connector spent a median 4.58 ms from submission to Fetch, 8.21 ms waiting for headers, 0.12 ms reading the body and 0.23 ms producing the 250 named rows after the body arrived. The Fakesnow handler occupied 7.26 ms of elapsed time per request. ADBC spent 5.11 ms acquiring a connection, 9.28 ms executing until its reader opened, 0.89 ms pulling and materializing rows and 0.37 ms closing the statement. Concurrent requests overlap, and native execution includes network and server time.

With both drivers feeding the same Arrow JS consumer, the direct IPC path produced the following wall-time medians over twelve alternating pairs per projection. Each query returned 20,000 ordered rows in one HTTP response.

| Projection | Effect IPC, Fakesnow | Native ADBC, Fakesnow | Effect IPC, replay | Native ADBC, replay |
| --- | --: | --: | --: | --: |
| Text ID and exact integer | 19.19 ms | 21.83 ms | 10.75 ms | 13.25 ms |
| Five columns, including exact decimal, nullable text and binary | 44.84 ms | 49.88 ms | 29.90 ms | 34.77 ms |

On the five-column replay the handler took 0.09 ms for either client. The separate batch-delivery run recorded the following times. Wall times are medians, and client CPU times are averages over twelve queries. CPU includes work across all Node process threads, so it can exceed elapsed time.

| Five-column replay stage | Effect IPC wall | Native ADBC wall | Effect IPC CPU | Native ADBC CPU |
| --- | --: | --: | --: | --: |
| Submit query and deliver all Arrow JS batches | 4.94 ms | 10.42 ms | 9.17 ms | 15.58 ms |
| Project retained batches and verify all rows | 25.95 ms | 25.10 ms | 32.50 ms | 31.33 ms |

On the separate PyArrow fixture, each run fetched one manifest and four external Arrow objects totaling 679,096 storage bytes. These are wall-time medians over twelve counterbalanced blocks per condition. The artificial delay applies independently to each GET.

| Four external objects | No added delay | 15 ms per GET | First row with delay |
| --- | --: | --: | --: |
| Native ADBC, default | 31.06 ms | 64.42 ms | 33.79 ms |
| Native ADBC, prefetch 4 | 31.66 ms | 67.79 ms | 33.61 ms |
| Effect SQL named rows, default | 31.67 ms | 95.99 ms | 18.66 ms |
| Effect SQL named rows, prefetch 4 | 31.73 ms | 49.90 ms | 20.99 ms |
| Effect IPC, default | 33.61 ms | 100.84 ms | 18.40 ms |
| Effect IPC, prefetch 4 | 32.48 ms | 52.73 ms | 20.97 ms |

With the added delay, the default Effect streams requested one object at a time. Setting `streamChunkConcurrency: 4` let the server receive all four GETs within a median 0.50 ms of the first on the IPC path. ADBC opened the first object, then fetched the remaining three together with both its default and explicit prefetch of four. The fixture has an empty inline result, so ADBC obtains its initial Arrow schema from the first storage object. At zero added latency the wall-time ranges overlapped for all six configurations. Warehouse execution and cloud storage require separate measurements. [ADBC Snowflake query options](https://adbc-drivers.org/drivers/snowflake/v1.11.0.html#options-affecting-queries)
