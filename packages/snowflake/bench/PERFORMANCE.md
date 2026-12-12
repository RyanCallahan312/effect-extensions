# Local performance review

Use the fixtures and references below to compare a candidate with a known build. Keep the host, Node version, driver versions, data generation, result representation and warmup count fixed. Retain the JSON reports so the inputs, paired orders, samples, request counts and correctness checks remain inspectable.

| Workload | Runner and evidence |
| --- | --- |
| Small bound lookup, mixed projection, streamed export | [Paired Node SDK and connector](./node-sdk.md) uses one warmed Fakesnow server and the same inline JSON result encoding. It verifies ordered values and payload hashes outside timed queries. |
| Concurrent reads and pool acquisition | Run `bun run --cwd packages/snowflake bench:emulator --pool` using the [pool runner](./pool.mjs). Use the [failure and cleanup soak](./RESOURCE-SOAK.md) when request lifetime and resource drain are the question. |
| Narrow or wide Arrow export and selected-column delivery | Follow the [native ADBC comparison commands](../VERIFICATION.md#comparing-client-performance-locally). Keep output projection and binary ownership equal. Use captured IPC to investigate decoder cost separately from emulator and download cost. |
| Bulk ingestion | Compare [pre-staged CSV COPY and array-bound INSERT](./stage-copy.md). Both use identical rows and verify stored state after the timer stops. The COPY statement's wall time excludes staging. Report staging time and bytes separately. |
| Cold import | Use the [fresh Node process runner](./STARTUP.md). It has no query, connection or network dependency. |

## Streaming follow-up

The next comparison used the build at `c0098af` and the same Fakesnow Node SDK runner with two warmups and 14 alternating pairs per workload. Both builds returned identical ordered digests. The 20,000-row JSON stream used one 1,529,524-byte response per query. The driver now converts up to 256 inline rows at a time and bypasses the Promise pull queue for buffered rows when no prior pull is outstanding. Early exit avoids converting subsequent pages.

| Windows x64, Node 24.11.0 | Median first row (ms) | Median completion (ms) | Median sampled heap increase (MiB) |
| --- | --: | --: | --: |
| Connector before paging | 26.53 | 31.49 | 34.66 |
| Connector with paging | 23.32 | 31.23 | 32.90 |
| Connector with paging and direct buffered delivery | 23.54 | 28.71 | 16.31 |
| SDK 3.4.1 paired with final build | 22.20 | 32.82 | 24.48 |

The median paired connector/SDK ratios went from 1.139 to 1.045 for first row and from 0.932 to 0.865 for completion. The SDK still delivered its first row sooner. For the final connector, five dedicated traces measured 6.23 ms from body completion to first delivery. The full JSON envelope must still arrive and pass structural validation before conversion. Sampled heap changes describe the shared Node process during a query. Use the [resource soak](RESOURCE-SOAK.md) to examine retained memory after close.

## Matched driver comparison

The main read runners write a single JSON report. Its `manifest` records the suite, mode, fixture seed, warmups, runtime, machine, versions, explicit GC setting and SHA-256 fingerprints of the built driver and benchmark sources. Keep the complete document. The ordered pairs or blocks next to each workload retain the measured samples, timings, memory observations and verified output digest. Use the same harness on both builds. Match workload, request counts, digest, mode and runtime before comparing medians. A change in the driver fingerprint is expected when the driver changes.

The supported comparison set consists of the SDK, Arrow IPC, connector and SQL API rows, named rows, NDJSON, pool, startup and soak runners. Older one-off profiles are historical diagnostics. Run these examples from the root after building both packages. Use the [pinned SDK prefix](node-sdk.md) and the same local ADBC library for both builds.

```sh
uv run --script packages/snowflake/bench/run-fakesnow.py --node-sdk .cache/connector-reference-3.4.1 --sdk-version 3.4.1 --output sdk.json
uv run --script packages/snowflake/bench/run-fakesnow.py --arrow-ipc --wire-replay --output ipc.json
```

### Observations on Windows x64

Node 24.11.0, Effect 4.1.7 and Fakesnow 0.13.2 ran the same harness against the build at `68110b3` and the follow-up. The harness fingerprint starts with `a8eea15f5`. Built JavaScript fingerprints start with `1c472ce01` and `6d4826289`, respectively. Each compared query used one request. All ordered digests matched.

| 20,000-row comparison | Driver build | First row (ms) | Completion (ms) | Sampled heap increase (MiB) | Sampled RSS increase (MiB) |
| --- | --- | --: | --: | --: | --: |
| Inline JSON, live Fakesnow | Baseline connector | 26.97 | 31.73 | 40.92 | 6.85 |
| Inline JSON, live Fakesnow | Follow-up connector | 25.00 | 29.81 | 34.66 | 5.81 |
| Inline JSON, live Fakesnow | SDK 3.4.1 paired with follow-up | 22.59 | 33.50 | 24.46 | 1.90 |
| Wide Arrow, replay | Baseline raw IPC | 6.60 | 33.51 | 27.91 | 11.08 |
| Wide Arrow, replay | Follow-up raw IPC | 5.89 | 32.45 | 27.91 | 10.27 |
| Wide Arrow, replay | ADBC 1.11.0 paired with follow-up | 9.65 | 36.58 | 24.48 | 7.76 |

JSON used two warmups and ten alternating pairs. The median within-pair connector/SDK ratios moved from 1.26 to 1.10 for first row and from 1.03 to 0.90 for completion. Five extra connector-only traces after timing measured the interval from fully reading the 1,529,524-byte body to the first row. The median moved from 9.44 to 6.74 ms after checking the inline arrays in place. This interval includes parsing, wire validation, row conversion and stream startup. This build materialized the entire inline result before first delivery. The SDK delivered the first row earlier and used less sampled heap.

Arrow used one warmup and twelve alternating pairs per projection. In the follow-up, the separate wide-batch profile measured median first batch at 5.84 ms for the connector and 9.25 ms for native ADBC. The connector held a 1,574,056-byte decoded HTTP body containing 1,179,696 bytes of IPC. The median interval from body completion to first batch was 2.48 ms, including opening the reader. Timed row runs exclude this tracing. The two benchmark families have different projections, timing boundaries and server work. Compare drivers within the same family.

All memory deltas are process samples. The inline sizes describe payloads and exclude copies, parsed objects and decoder allocations. ArrayBuffer memory can overlap external memory. Native memory is incompletely represented by the JS heap. Small-sample results on one host are evidence for investigation, with no automatic timing or RSS threshold.

## Concurrent ADBC comparison

On Windows x64 with Node 24.11.0, Fakesnow 0.13.2 and native Snowflake ADBC 1.11.0, each batch ran eight concurrent queries returning 250 ordered text rows each. Eight paired blocks alternated the four configurations after warmup. Each configuration sent eight SQL requests and received 215,428 bytes per batch. Independent row checks and server metrics were outside the timed interval.

| Pool size        | Connector batch p50 / p95 | Native ADBC batch p50 / p95 |
| ---------------- | ------------------------: | --------------------------: |
| One connection   |          42.10 / 45.50 ms |            49.19 / 50.67 ms |
| Four connections |          24.35 / 28.70 ms |            30.42 / 32.51 ms |

These timings include queueing, loopback and materialization. Overlapping handlers do not establish parallel warehouse execution.

## Regression budgets

The measurements below predate the current timing harness. New SDK reports summarize connector time divided by SDK time inside each measured pair. In the Fetch traces, body completion is the consumer’s final read. Aborting or cancelling a body leaves the completion time unset. Replay captures copy response bytes only when requested. Rerun both revisions with the same harness before comparing these fields.

In each two-run comparison with a pinned SDK release, absolute completion medians varied with host conditions. The connector-to-SDK completion ratio for the 20,000-row stream moved from 0.88 to 0.94 with SDK 2.3.1 and from 0.90 to 0.97 with SDK 3.4.1. Compare candidate versus baseline using the paired ratio on the same machine. Use a 15% increase in the median ratio as the review budget for the small lookup, mixed projection, and stream completion. Use 25% for p95 because ten samples make its tail estimate much noisier. Re-run the baseline and candidate before treating a breach as a regression. Keep these as local review budgets until a dedicated runner has enough history for automatic gating.

Ordered output, expected metadata and persisted state must match the verification fixtures. Review additions to the number of submissions and query payload bytes for the same workflow separately from latency. Keep process memory, CPU and short-sample tails as observations until the target host provides reproducible baselines. Fakesnow and replay isolate different work from a warehouse with external result storage, so compare the recorded conditions before attributing a change to the client.
