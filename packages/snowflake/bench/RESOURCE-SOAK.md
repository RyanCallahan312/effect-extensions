# Connector resource replay

## After releasing the pools

Use the fourth argument to switch storage transports without changing pool count. Run the two modes separately. Each command below measures 4,800 rounds across six pools.

```sh
node --expose-gc packages/snowflake/bench/pool-soak.mjs 100 8 6 loopback
node --expose-gc packages/snowflake/bench/pool-soak.mjs 100 8 6 in-memory
```

The harness used to keep its last pool reachable in the setup loop. Setup now runs in a separate function. After checking close, the harness drops its references, samples memory, waits one second and samples again after GC. The report records these samples as `memoryBytes.released` and `memoryBytes.idle`. The weak reference count is diagnostic because collection timing varies. Use the session, lease, stream, request and socket assertions to detect cleanup failures.

The loopback runs on Node 24.11.0 each completed 9,600 measured streams. Including warmup, each recorded 9,972 logins and matching logouts. Both finished with zero reachable pools, open sessions, outstanding requests, streams or sockets. The server allows 3.5 seconds of keep-alive between requests. The total socket count includes warmup and shows the connection churn from frequent early stream exits.

| Host | Sockets opened / peak concurrent | Heap used, warm / idle (MiB) | ArrayBuffers, warm / idle (MiB) | RSS, warm / idle (MiB) |
| --- | --: | --: | --: | --: |
| Windows x64 | 10,170 / 36 | 32.14 / 30.56 | 0.56 / 0.54 | 243.6 / 265.3 |
| Ubuntu under WSL2 | 10,176 / 24 | 32.12 / 30.61 | 0.56 / 0.54 | 287.4 / 338.3 |

RSS stayed 21.8 MiB above baseline on Windows and 50.8 MiB above baseline on Linux. Linux reported about 51 MiB more anonymous memory and zero `LazyFree` bytes in `/proc/self/smaps_rollup`. A separate Linux control using in-memory storage (`80 10 6 in-memory`) also showed elevated RSS (+96.6 MiB). Socket use alone cannot explain this pattern. A process-local trial with `MALLOC_ARENA_MAX=2` and `MALLOC_TRIM_THRESHOLD_=131072` also left RSS elevated. These runs do not establish the cause or a reliable allocator setting. The driver leaves process settings unchanged.

## Multiple clients and loopback sockets

Run `node --expose-gc packages/snowflake/bench/pool-soak.mjs 100 5 6` after building. The third argument selects six independent pools. Each issues both streams and four other operations per round. Each pool uses a private Fetch override. Multi-client runs send the storage GETs to a loopback HTTP server and retain the deterministic control fixture. The runner counts open sockets at the server, waits for natural idle expiry and checks every cycle before starting the next one. A cycle fails on undrained requests, streams, borrowed leases, waiters or sockets. Final close also checks the retirement count, zero open sessions and one logout per successful login.

Node 24.11.0 ran five 100-round cycles on Windows x64 and Ubuntu on WSL2 on the same host. Per OS, 3,000 measured rounds completed 6,000 early-return streams and requested 599,616,000 external payload bytes. With 30 warmups per pool, each run saw 6,372 logins and matching logouts, 6,360 retirements, and peak concurrency of 12 streams. All drain assertions passed. Control traffic uses simulated HTTP, so these counts exclude warehouse sockets.

| OS | Peak storage sockets | Heap baseline / closed (MiB) | External baseline / closed (MiB) | ArrayBuffers baseline / closed (MiB) | RSS baseline / closed (MiB) |
| --- | --: | --: | --: | --: | --: |
| Windows | 36 | 32.25 / 31.00 | 4.40 / 4.38 | 0.56 / 0.54 | 250.02 / 279.16 |
| Ubuntu under WSL2 | 10 | 32.23 / 31.18 | 4.29 / 4.27 | 0.56 / 0.54 | 310.53 / 391.09 |

RSS remained elevated after close on both operating systems. Across two Linux runs on this host, the post-close RSS increase varied from about 23 to 81 MiB. Gate on deterministic cleanup counts. Keep allocator-sensitive measurements observational. These runs share hardware and provide limited evidence about prolonged operation on independent hosts.

## Reproduce

Run from the repository root on Node with explicit garbage collection enabled.

```sh
bun run --cwd packages/snowflake build
node --expose-gc packages/snowflake/bench/pool-soak.mjs 4000
node --expose-gc packages/snowflake/bench/pool-soak.mjs 2000 5
bun test packages/snowflake/test/session-chunk-window.test.ts packages/snowflake/test/session-json-chunk.test.ts
```

The soak uses an in-process Fetch fixture and the public Promise pool API. It warms up for 30 rounds, then measures 4,000 rounds. Each round runs six operations against a pool with one minimum connection, four maximum connections, eight queue slots, and stream chunk concurrency two. The operations are a read, a bound insert, a short JSON stream, a short raw Arrow stream, an expired-session failure, and a submitted read interrupted by the caller. Both streams exit after their first external chunk. The fixture yields a scheduler turn before responding and serves a roughly 96 KiB JSON row and a 1,624-byte independent Arrow IPC object. Assertions check data, retirement after expiry and interruption, the physical connection cap, balanced login/logout, and idle, borrowed and waiting state.

An outstanding request is a pending invocation of the synthetic Fetch handler. The counter includes login, logout, abort, and external storage GETs. The handler uses prebuilt, in-memory responses, so the counter measures fixture request overlap. Samples of heap, RSS and ArrayBuffer memory are taken every 50 rounds and at the final round. Baseline, drained and closed measurements use two explicit GC calls separated by an event-loop turn. Shutdown timing measures the pool close call separately from GC. The runner leaves timing and memory figures as observations and asserts cleanup invariants.

The optional second argument repeats the requested rounds in one process with the same pool. Each cycle drains, takes a post-GC memory sample, and checks that no requests, leases, or waiters remain before the next cycle. Workload time excludes GC between cycles. Reports also retain V8's allocated heap and external memory figures alongside RSS, used heap, and ArrayBuffer bytes.

## Recorded run

One Windows x64 run on Node 24.11.0 completed the measured rounds in 18.05 s and served 399,744,000 bytes of external fixture payload. Five fixture requests were outstanding at the peak, including storage and control requests that can overlap work on the four physical connections. After the workload there were three open, idle sessions and zero borrowed sessions, waiters, and outstanding requests. Close completed in 2.47 ms with zero sessions and outstanding requests. The 8,000 measured retirements and 60 warmup retirements matched the two injected failures per round.

| Memory in bytes | Warm baseline after GC | Highest sampled during replay | Drained after GC | Closed after GC |
| --- | --: | --: | --: | --: |
| V8 heap used | 29,000,376 | 91,150,784 | 30,622,936 | 29,891,864 |
| ArrayBuffers | 540,312 | 8,040,590 | 540,312 | 523,928 |
| Process RSS | 144,048,128 | 227,516,416 | 227,135,488 | 226,488,320 |

ArrayBuffer memory returned to its warmed scale and post-close heap finished about 0.85 MiB above baseline. RSS remained about 79 MiB above the warmed sample after close. RSS tracks process memory, including space managed by the runtime and allocator. This single bounded run measures fixture behavior and cannot establish long-duration memory stability or warehouse performance.

## Repeated cycles in one process

A second Windows x64 run on Node 24.11.0 kept the pool open for five cycles of 2,000 rounds each after warmup. The measured workload took 42.37 seconds, excluding GC between cycles, and served 999,360,000 bytes of external fixture payload. At each boundary three physical sessions remained idle with zero borrowed sessions, waiters, and outstanding fixture requests. Close took 2.70 ms and drained the remaining three sessions. Every successful login matched a logout. The maximum outstanding fixture request count was five.

| Post-GC boundary | RSS bytes | Used heap bytes | Allocated V8 heap bytes | ArrayBuffer bytes |
| --- | --: | --: | --: | --: |
| Warm baseline | 144,199,680 | 29,004,088 | 99,065,856 | 540,312 |
| Cycle 1 | 269,135,872 | 30,485,912 | 172,601,344 | 540,312 |
| Cycle 2 | 288,280,576 | 31,128,312 | 173,035,520 | 540,312 |
| Cycle 3 | 297,558,016 | 31,689,448 | 173,297,664 | 540,312 |
| Cycle 4 | 304,115,712 | 32,059,800 | 174,084,096 | 540,312 |
| Cycle 5 | 304,820,224 | 32,483,264 | 174,084,096 | 540,312 |
| Pool closed | 303,788,032 | 31,610,984 | 174,084,096 | 523,928 |

The initial RSS rise was the largest, and the increments shrank across the five cycle boundaries. RSS and used heap continued to rise after cycle one. The allocated V8 heap stayed at 174,084,096 bytes through the final cycle and close. External memory was 4,190,770 bytes at all five cycle boundaries, and ArrayBuffer bytes were constant while the pool stayed open. These measurements establish that leases, storage buffers, and pending fixture requests drained at the sampled boundaries. They leave the cause of the remaining process memory growth and its long-duration behavior open.

### Cancellation bookkeeping and follow-up

A separate diagnostic took V8 heap snapshots after warmup, after three 1,000-round cycles, and after close. Live `AbortSignal`, `ReadableStream`, `Response`, and `ArrayBuffer` counts stayed flat or fell. Node's abort composition registry uses records with weak references to the source and composed signals. The Promise runtime had been creating one composite per call from the caller signal and the long-lived client scope. The updated runtime creates a private native mirror keyed weakly by each caller signal, detaches its listener when the last observer leaves, and broadcasts close to active operations. [Cancellation tests](../test/client.test.ts)

| Heap snapshot count                     | Warm | Drained | Closed |
| --------------------------------------- | ---: | ------: | -----: |
| Abort composition records before update |   57 |   3,046 |  3,031 |
| Abort composition records after update  |    1 |      14 |      1 |
| ArrayBuffer objects in both runs        |  114 |     114 |    109 |

A fresh five-cycle, 10,000-round run with this update completed in 42.31 s. At each boundary three sessions were idle and there were zero waiters, borrowed sessions, and outstanding fixture requests. Close took 2.65 ms and released all sessions. On this Windows run V8 reported identical allocated and physical heap bytes at every boundary.

| Post-GC boundary after update | RSS bytes | Used heap bytes | V8 physical heap bytes | ArrayBuffer bytes |
| --- | --: | --: | --: | --: |
| Warm baseline | 144,756,736 | 29,067,528 | 98,803,712 | 540,488 |
| Cycle 1 | 262,623,232 | 30,129,192 | 171,155,456 | 540,488 |
| Cycle 2 | 270,589,952 | 30,345,080 | 171,941,888 | 540,488 |
| Cycle 3 | 271,749,120 | 30,474,632 | 171,679,744 | 540,488 |
| Cycle 4 | 319,672,320 | 30,690,376 | 172,249,088 | 540,488 |
| Cycle 5 | 328,355,840 | 30,754,744 | 171,462,656 | 540,488 |
| Pool closed | 298,643,456 | 29,858,320 | 171,724,800 | 524,104 |

An additional pre-update diagnostic ran four 500-round cycles in each of two fresh processes. In the ordinary Node process, post-GC RSS rose from 239,513,600 bytes after cycle one to 262,856,704 after cycle four. With `--jitless`, it went from 188,174,336 to 190,861,312 bytes over the same boundaries. Closed RSS remained above the respective warm samples in both runs. Physical heap rose by about 68 MiB in ordinary Node and 65 MiB with `--jitless`, and ArrayBuffer bytes stayed flat at open-pool boundaries. The JIT-disabled process had different timing and working set behavior. This comparison shows a runtime-dependent component and leaves the remaining RSS retention unattributed.

## Backpressure and ownership

The [narrow Arrow fixture](../test/session-chunk-window.test.ts) holds the head of the ordered download window while later objects complete. With concurrency three, its two completed successors total 3,248 bytes. After the head is delivered, at most one new request starts while the consumer is parked. Returning the stream releases the pending window. Retained typed batches and their binary views remain readable after close, and a retained binary view keeps its full IPC backing buffer.

The [wide JSON fixture](../test/session-json-chunk.test.ts) uses heterogeneous rows of about 96 KiB each. While the head is held at concurrency three, two completed successors account for 196,661 bytes. After delivering the head and parking the reader, up to 294,996 bytes of completed external payload belong to the next three chunks. Iteration exit leaves the remaining four storage objects unread. Binary values from delivered JSON rows have independent storage and remain readable after close.

The buffered payload budget follows the sum of object sizes in the active window. For similarly sized objects, estimate it as the concurrent chunk count times the object size. Process memory also includes the inline result, decoded rows, transient download or decompression buffers, and anything retained by the consumer. Account for each active stream separately when planning pool capacity. Keeping an Arrow batch or binary view retains its underlying chunk. Copy a small binary value when it must outlive a large chunk.
