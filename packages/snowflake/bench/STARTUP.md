# Node import cost

Build the package and run the benchmark on the same host when comparing revisions. The optional `--sdk` points at a local npm prefix containing the pinned `snowflake-sdk@3.4.1` dependency. Supply `--sdk-version 2.3.1` to repeat the historical comparison or omit `--sdk` for a driver-only measurement.

```sh
bun run --cwd packages/snowflake build
node packages/snowflake/bench/startup.mjs --sdk path/to/npm-prefix
```

Each measured sample starts a separate Node process, checks the expected public export, and exits without constructing a client or connecting to Snowflake. The runner executes one unmeasured warmup per target and rotates the order across 15 measured samples. It reports both the import from within the process and the total process lifetime measured by the parent. Filesystem caches, host load and security software can affect the measurements. The empty process provides a spawn control.

## Promise entry points

Use `node packages/snowflake/bench/startup.mjs --bundle --samples 7` to add Bun's minified Node ESM output and its gzip size. Bundling runs outside the import samples and includes dependencies. These are complete entry point sizes. Downstream bundlers can remove unused exports.

On Windows x64 with Node 24.11.0, Effect 4.1.7 and Bun 1.4.5, seven fresh processes per entry measured median SQL API and connector imports at 270 and 284 ms. Minified sizes were 237,622 and 295,433 bytes. Gzip sizes were 79,987 and 99,956 bytes. The 14 ms median gap includes the full difference between the entry points. It cannot establish the savings from loading Arrow lazily. Measure the first query as well as startup before splitting the connector.

## Example run

Windows x64, Node 24.11.0, workspace Effect 4.1.7, and the local driver build. Each SDK release was measured in its own run.

| Entry point | Import p50 / p95 | Process p50 / p95 | RSS at exit p50 / p95 |
| --- | --: | --: | --: |
| Empty process | <1 / <1 ms | 42 / 82 ms | 42 / 48 MiB |
| SQL API Promise | 543 / 688 ms | 589 / 764 ms | 93 / 96 MiB |
| Connector Promise | 569 / 692 ms | 632 / 747 ms | 102 / 105 MiB |
| Snowflake SDK 2.3.1 | 950 / 1,229 ms | 996 / 1,274 ms | 112 / 114 MiB |

| Entry point | Import p50 / p95 | Process p50 / p95 | RSS at exit p50 / p95 |
| --- | --: | --: | --: |
| Empty process | <1 / <1 ms | 42 / 77 ms | 37 / 50 MiB |
| SQL API Promise | 548 / 648 ms | 594 / 705 ms | 89 / 98 MiB |
| Connector Promise | 570 / 793 ms | 617 / 877 ms | 98 / 107 MiB |
| Snowflake SDK 3.4.1 | 791 / 1,148 ms | 842 / 1,227 ms | 94 / 100 MiB |

These figures measure native Node module loading of the built entry points. Bundlers and deployed runtimes may use a different module graph. For query delivery and memory, see the [paired Fakesnow comparisons](./node-sdk.md).
