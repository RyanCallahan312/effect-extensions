# Official Node SDK comparison on Fakesnow

Build the driver from the workspace root. Point the benchmark at a local npm prefix containing the exact SDK release to compare. The runner verifies the installed SDK version and Fakesnow 0.13.2. Omitting `--sdk-version` keeps the original SDK 2.3.1 pin. Python dependencies are pinned in the runner's script metadata.

```sh
bun run --cwd packages/snowflake build
uv run --script packages/snowflake/bench/run-fakesnow.py --node-sdk path/to/npm-prefix --output node-sdk.json
```

For the SDK 3.x comparison, use a separate prefix.

```sh
npm install --prefix .cache/connector-reference-3.4.1 --cache .cache/connector-reference-3.4.1/npm-cache --ignore-scripts --no-audit --no-fund --save-exact snowflake-sdk@3.4.1
uv run --script packages/snowflake/bench/run-fakesnow.py --node-sdk .cache/connector-reference-3.4.1 --sdk-version 3.4.1 --output .cache/node-sdk-3.4.1.json
```

With the Python dependencies already installed, use that environment's `python` in place of `uv run --script` to run offline. The server listens on loopback and both clients use fixture credentials. Use `--sdk-warmups` and `--sdk-samples` to change the default two warmup and ten measured pairs per workload.

The benchmark runs a one-row bound lookup, projects four columns from 4,000 rows, and consumes a 20,000-row ordered stream. Both clients issue the same queries against the same Fakesnow instance with one warmed connection each. A shared JSON renderer encodes the actual results of executing those queries. The mixed projection casts exact integers and decimals to text so the clients materialize the same values. Trial order alternates. Separate executions check row counts, exact values, ordering, and payload hashes without charging verification time to either client.

The JSON report retains every pair and summarizes wall and first-row latency, throughput, process CPU, sampled heap and RSS deltas, HTTP request counts, query request body bytes, and response body bytes. First row on a collected read is the arrival of the complete array. Streams discard rows after delivery in measured trials. CPU and memory describe one shared Node process and memory peaks are sampled. Request and response body counts exclude HTTP headers. The comparison covers inline JSON over the emulator, with no warehouse or external result chunk timing. The [native ADBC comparisons](../VERIFICATION.md#comparing-client-performance-locally) use separate benchmark modes.

## Example runs

Two independent Windows x64 runs used Node 24.11.0, Fakesnow 0.13.2, DuckDB 2.0.1, and SDK 2.3.1. Each run rebuilt the same 20,000-row seed from consecutive integers and SHA-256 text, and used two warmups and ten alternating measured pairs. Totals and first-row latencies below are medians in milliseconds, shown as connector / SDK.

| Workload | Run 1 total | Run 2 total | Run 1 first row | Run 2 first row |
| --- | --: | --: | --: | --: |
| Bound point read | 7.93 / 7.66 | 6.24 / 5.97 | 7.92 / 7.65 | 6.24 / 5.97 |
| 4,000 mixed rows | 17.73 / 18.80 | 13.47 / 14.64 | 17.72 / 18.79 | 13.46 / 14.63 |
| 20,000 streamed rows | 42.27 / 47.91 | 32.02 / 34.24 | 38.16 / 31.38 | 29.13 / 23.18 |

For the 20,000-row stream, median throughput was 473,105 / 417,555 rows/s in run 1 and 624,621 / 584,168 rows/s in run 2. Median heap deltas were about 26.23 / 24.46 MiB in both runs. Median RSS deltas were 6.06 / 2.20 MiB and 5.63 / 1.79 MiB. The shared-process CPU samples on small requests often rounded to zero on this host. Each sample issued one request, and each workload returned identical response body byte counts for both drivers.

## SDK 3.4.1 paired runs

Two fresh Fakesnow instances ran the same workloads and protocol on Windows x64, Node 24.11.0, Fakesnow 0.13.2, Snowflake Python Connector 5.3.0, and DuckDB 2.0.1. Each workload used two warmup pairs and ten alternating measured pairs. The SDK ran against IPv4 loopback with synthetic credentials. Both clients matched ordered values and row hashes in every workload. Each measured query used one request, with equal response body sizes of 697 bytes, 253,049 bytes, and 1,529,524 bytes respectively.

Values below are median milliseconds, shown as connector / SDK.

| Workload | Run 1 total | Run 2 total | Run 1 first row | Run 2 first row |
| --- | --: | --: | --: | --: |
| Bound point read | 6.27 / 6.21 | 7.01 / 7.04 | 6.26 / 6.20 | 7.00 / 7.03 |
| 4,000 mixed rows | 14.05 / 14.80 | 13.89 / 15.20 | 14.04 / 14.79 | 13.88 / 15.19 |
| 20,000 streamed rows | 33.76 / 37.46 | 35.28 / 36.27 | 30.88 / 25.75 | 32.62 / 25.65 |

The connector's median stream completion was lower in both runs. The SDK delivered the first row sooner and used less incremental memory. Median sampled stream heap deltas were 26.23 / 24.45 MiB in both runs. Median sampled RSS deltas were 6.09 / 2.81 MiB and 4.99 / 2.17 MiB. Stream p95 completion was 51.35 / 57.48 ms in run 1 and 54.20 / 42.55 ms in run 2. These are same-host emulator observations for inline JSON. Warehouse execution, external chunks, authentication policy, and Arrow performance are outside their scope.
