# Local performance review

Use the fixtures and references below to compare a candidate with a known build. Keep the host, Node version, driver versions, data generation, result representation and warmup count fixed. Retain the JSON reports so the inputs, paired orders, samples, request counts and correctness checks remain inspectable.

| Workload | Runner and evidence |
| --- | --- |
| Small bound lookup, mixed projection, streamed export | [Paired Node SDK and connector](./node-sdk.md) uses one warmed Fakesnow server and the same inline JSON result encoding. It verifies ordered values and payload hashes outside timed queries. |
| Concurrent reads and pool acquisition | Run `bun run --cwd packages/snowflake bench:emulator --pool` using the [pool runner](./pool.mjs). Use the [failure and cleanup soak](./RESOURCE-SOAK.md) when request lifetime and resource drain are the question. |
| Narrow or wide Arrow export and selected-column delivery | Follow the [native ADBC comparison commands](../VERIFICATION.md#comparing-client-performance-locally). Keep output projection and binary ownership equal. Use captured IPC to investigate decoder cost separately from emulator and download cost. |
| Bulk ingestion | Compare [pre-staged CSV COPY and array-bound INSERT](./stage-copy.md). Both use identical rows and verify stored state after the timer stops. The COPY statement's wall time excludes staging. Report staging time and bytes separately. |
| Cold import | Use the [fresh Node process runner](./STARTUP.md). It has no query, connection or network dependency. |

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
