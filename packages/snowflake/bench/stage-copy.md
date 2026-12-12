# Staged CSV COPY

Use `loadCsv` and `exportCsv` from `@rc312/snowflake/stage` with a connector session or pool. They issue SQL `COPY INTO` on named stages, and the helpers return per-file summaries. Configure stages, credentials, and file transfers outside this API. CSV uses a comma delimiter and optional double quotes around values. Pass Snowflake identifiers as separate parts in their stored case. Use slash-separated prefixes and filenames with letters, digits, underscores, hyphens, equals signs, and dots inside path segments.

Use `loadCsvResult` and `exportCsvResult` to retain `{ queryId, files }` for query-history reconciliation, including a successful result with zero files. Keep `firstError` from load results in a restricted operator record because Snowflake can include file contents in its error text.

Omit `prefix` for files at the stage root. Set it to a relative directory for a specific run, such as `orders/2026-12-10`. File names in `loadCsv` are relative to that directory.

These helpers use Snowflake's CSV defaults with double-quote enclosure. Supply data without a header row. Snowflake's load format treats unquoted empty fields and the default `\N` token as SQL NULL. Use quoted fields for empty strings and a custom file format through bound or trusted SQL when an input can contain the NULL marker as data. Snowflake detects load compression and uses gzip by default for CSV export. A round trip for a specific schema still depends on that schema's conversions and the file format options. [Snowflake CSV file format](https://docs.snowflake.com/en/sql-reference/sql/create-file-format) · [Snowflake unload options](https://docs.snowflake.com/en/sql-reference/sql/copy-into-location)

## Load files

```js
import { loadCsv } from "@rc312/snowflake/stage";

// The files are already present at @LOADING.PUBLIC.ORDERS/2026/12/10/.
const files = await loadCsv(
  pool,
  {
    files: ["part-000.csv", "part-001.csv"],
    skipInvalidFiles: true,
    source: { name: ["LOADING", "PUBLIC", "ORDERS"], prefix: "2026/12/10" },
    table: ["APP", "PUBLIC", "ORDERS"],
  },
  { queryTag: "load-orders-2026-12-10" }
);

for (const file of files) {
  console.log(file.file, file.status, file.rowsLoaded, file.errorsSeen);
}
```

Counts are exact `bigint` values even when the client configures result name transforms or codecs. The helper preserves Snowflake's status and first error for each returned file. The default `ABORT_STATEMENT` policy rejects the operation if the statement fails. With `skipInvalidFiles`, inspect every file status and repair failed files before retrying. Treat first-error text as data because it can contain details from the input.

Keep staged files immutable and retain a manifest of the selected files. On a lost acknowledgement, reconcile the query and table load history. An unreadable acknowledged result raises a protocol error carrying the query ID for reconciliation. The helper explicitly sets `FORCE = FALSE` and `PURGE = FALSE`. Replaying the same file list within the load-history window skips files already loaded into the target and leaves staged files in place. Use new names for corrected failed files and verify previously loaded rows before attempting an older or uncertain file. [COPY INTO table and load history](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)

## Export files

```js
import { exportCsv } from "@rc312/snowflake/stage";

const files = await exportCsv(
  pool,
  {
    destination: {
      name: ["EXPORTS", "PUBLIC", "ORDERS"],
      prefix: "orders/run-2026-12-10-01",
    },
    table: ["APP", "PUBLIC", "ORDERS"],
  },
  { queryTag: "export-orders-2026-12-10-01" }
);
```

The detailed summary gives each exported filename, row count, and byte size. The command includes the query ID in output filenames and disables overwriting. Use a distinct prefix per attempt. If acknowledgement is lost, reconcile the original query and the staged files before publishing a manifest or starting a new attempt. The helpers leave staged files in place. [COPY INTO location](https://docs.snowflake.com/en/sql-reference/sql/copy-into-location)

## Account-free comparison

```sh
bun run --cwd packages/snowflake build
uv run --script packages/snowflake/bench/run-fakesnow.py --stage-copy --output stage-copy.json
```

The pinned Python connector uploads temporary files to the loopback Fakesnow stage. The comparison alternates one staged COPY and one array-bound insert for the same 512 rows, then verifies every stored row outside timing. It measures each statement separately from CSV preparation and upload. The report also records upload time and file bytes so the additional staging cost is visible. A repeat load verifies that Fakesnow skips the already loaded file. The emulator adapter treats explicit `FALSE` values for `FORCE` and `PURGE` as omission because Fakesnow 0.13.2 treats their presence as true. The per-file skip policy and export summaries are covered by replay fixtures. Warehouse execution and actual export file creation remain unverified.

In one Windows run with Node 24.11.0 and Fakesnow 0.13.2, the median across six measured pairs was 20.82 ms for COPY and 1,257.91 ms for the array-bound insert. Each write used one request. The median query body was 318 bytes for COPY and 19,607 bytes for array binds. The 18,834-byte CSV upload took a median of 11.97 ms separately. Fakesnow handles the array request through its own batch execution and storage code, so these timings describe the emulator comparison.
