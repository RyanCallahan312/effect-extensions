import assert from "node:assert/strict";
import { test } from "node:test";

import { openSession, SessionError } from "../src/session-js.ts";
import type { ConnectorResult } from "../src/session-js.ts";
import {
  exportCsv,
  exportCsvResult,
  loadCsv,
  loadCsvResult,
} from "../src/stage.ts";
import type { LoadCsvOptions } from "../src/stage.ts";
import type { SnowflakeValueRow } from "../src/values.ts";

const table = ["Db", "Data.Schema", 'Rows"V2'] as const;
const namedStage = { name: ["Intake"], prefix: "daily/run-1" } as const;

const fixtures = {
  files: ["good.csv", "bad.csv"],
  source: namedStage,
  table,
} as const;

const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";

interface ReplayOptions {
  readonly names: readonly string[];
  readonly numbers: readonly string[];
  readonly rowset: readonly (readonly (string | null)[])[];
  readonly sql: string;
}

const replay = ({ names, numbers, rowset, sql }: ReplayOptions) => {
  const requests: string[] = [];
  const codecSelections: string[] = [];

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);
    const { pathname } = new URL(request.url);
    requests.push(pathname);

    if (pathname === "/session/v1/login-request") {
      return Response.json({ data: { token: "fixture" }, success: true });
    }

    if (pathname === "/session") {
      return Response.json({ success: true });
    }

    assert.equal(pathname, "/queries/v1/query-request");
    const { bindings, sqlText } = await request.json();
    assert.equal(sqlText, sql);
    assert.equal(bindings, undefined);

    return Response.json({
      data: {
        queryId,
        queryResultFormat: "json",
        rowset,
        rowtype: names.map((name) =>
          numbers.includes(name)
            ? { name, scale: 0, type: "fixed" }
            : { name, type: "text" }
        ),
        total: rowset.length,
      },
      success: true,
    });
  };

  const connect = () =>
    openSession({
      account: "fixture",
      fetch,
      resultCodecs: (column) => {
        codecSelections.push(column.name);

        return () => "not an exact COPY value";
      },
      token: "fixture",
      transformResultNames: () => "not a COPY label",
      username: "fixture",
    });

  return { codecSelections, connect, requests };
};

test("loads staged CSV and keeps exact per-file outcomes with custom codecs enabled", async () => {
  const fixture = replay({
    names: [
      "file",
      "status",
      "ROWS_PARSED",
      "rows_loaded",
      "errors_seen",
      "first_error",
    ],
    numbers: ["ROWS_PARSED", "rows_loaded", "errors_seen"],
    rowset: [
      ["good.csv", "LOADED", "9007199254740993", "9007199254740993", "0", null],
      ["bad.csv", "LOAD_FAILED", "2", "0", "1", "invalid integer"],
    ],
    sql: `COPY INTO "Db"."Data.Schema"."Rows""V2" FROM @"Intake"/daily/run-1/ FILES = ('good.csv', 'bad.csv') FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"') ON_ERROR = SKIP_FILE FORCE = FALSE PURGE = FALSE`,
  });

  const client = await fixture.connect();

  try {
    assert.deepEqual(
      await loadCsv(
        client,
        { ...fixtures, skipInvalidFiles: true },
        { queryTag: "batch-1" }
      ),
      [
        {
          errorsSeen: 0n,
          file: "good.csv",
          firstError: null,
          rowsLoaded: 9_007_199_254_740_993n,
          rowsParsed: 9_007_199_254_740_993n,
          status: "LOADED",
        },
        {
          errorsSeen: 1n,
          file: "bad.csv",
          firstError: "invalid integer",
          rowsLoaded: 0n,
          rowsParsed: 2n,
          status: "LOAD_FAILED",
        },
      ]
    );
    assert.deepEqual(fixture.codecSelections, []);
  } finally {
    await client.close();
  }

  assert.deepEqual(fixture.requests, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});

test("exports staged CSV and keeps exact detailed summaries with custom codecs enabled", async () => {
  const fixture = replay({
    names: ["FILE_NAME", "FILE_SIZE", "ROW_COUNT"],
    numbers: ["FILE_SIZE", "ROW_COUNT"],
    rowset: [
      [`daily/run-1/data_${queryId}_0.csv.gz`, "1293", "12"],
      [`daily/run-1/data_${queryId}_1.csv.gz`, "226", "2"],
    ],
    sql: `COPY INTO @"Intake"/daily/run-1/ FROM "Db"."Data.Schema"."Rows""V2" FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"') INCLUDE_QUERY_ID = TRUE OVERWRITE = FALSE DETAILED_OUTPUT = TRUE`,
  });

  const client = await fixture.connect();

  try {
    assert.deepEqual(
      await exportCsv(client, { destination: namedStage, table }),
      [
        {
          bytes: 1293n,
          file: `daily/run-1/data_${queryId}_0.csv.gz`,
          rows: 12n,
        },
        { bytes: 226n, file: `daily/run-1/data_${queryId}_1.csv.gz`, rows: 2n },
      ]
    );
    assert.deepEqual(fixture.codecSelections, []);
  } finally {
    await client.close();
  }
});

const noQuery = { execute: () => Promise.reject(new Error("unexpected SQL")) };

test("rejects stage path injection, traversal and duplicate file selections before a request", async () => {
  const invalid: LoadCsvOptions[] = [
    { ...fixtures, table: ["A", "B", "C", "D"] },
    { ...fixtures, source: { name: ["🦉".repeat(256)] } },
    // @ts-expect-error JavaScript callers can supply strings instead of identifier arrays.
    { ...fixtures, table: "AB" },
    // @ts-expect-error A string must not spread into single-character parts.
    { ...fixtures, source: { name: "ABC" } },
    // @ts-expect-error A non-string can provide methods that mimic String.
    { ...fixtures, files: [{ split: () => ["x"] }] },
    // @ts-expect-error Missing file at index zero.
    { ...fixtures, files: Array.from({ length: 1 }) },
    { ...fixtures, files: ["x'); DROP TABLE T; --"] },
    { ...fixtures, files: ["same.csv", "same.csv"] },
    { ...fixtures, files: ["../outside.csv"] },
    { ...fixtures, source: { ...namedStage, prefix: "batch/*" } },
  ];

  await Promise.all(
    invalid.map((options) =>
      assert.rejects(loadCsv(noQuery, options), TypeError)
    )
  );
});

const envelope = (
  names: readonly string[],
  rows: readonly SnowflakeValueRow[]
) => {
  const result: ConnectorResult = {
    batches: [
      {
        get: (row, column) => rows[row]?.[column] ?? null,
        numRows: rows.length,
      },
    ],
    format: "json",
    names,
    numRows: rows.length,
    queryId,
  };

  return { execute: () => Promise.resolve(result) };
};

test("handles empty COPY and safely identifies malformed responses by query ID", async () => {
  const empty = envelope(
    ["status"],
    [["Copy executed with 0 files processed."]]
  );

  const invalid = envelope(
    ["FILE_NAME", "ROW_COUNT", "FILE_SIZE"],
    [["invalid", -1n, 0n]]
  );

  const ambiguous = envelope(
    ["FILE_NAME", "FILE_SIZE", "ROW_COUNT", "file_name"],
    [["first", 1n, 1n, "second"]]
  );

  const brokenCell = {
    execute: async () => {
      const result = await invalid.execute();

      return {
        ...result,
        batches: [
          {
            get: () => {
              throw new Error("private cell contents");
            },
            numRows: 1,
          },
        ],
      };
    },
  };

  const destination = { destination: namedStage, table };

  assert.deepEqual(await loadCsv(empty, fixtures), []);
  assert.deepEqual(await exportCsv(envelope([], []), destination), []);
  assert.deepEqual(await loadCsvResult(empty, fixtures), {
    files: [],
    queryId,
  });
  assert.deepEqual(
    await exportCsvResult(
      envelope(
        ["FILE_NAME", "FILE_SIZE", "ROW_COUNT"],
        [["output.csv", 24n, 2n]]
      ),
      destination
    ),
    { files: [{ bytes: 24n, file: "output.csv", rows: 2n }], queryId }
  );
  await Promise.all(
    [invalid, ambiguous, brokenCell].map((client) =>
      assert.rejects(exportCsv(client, destination), (error) => {
        assert.ok(error instanceof SessionError);
        assert.equal(error.kind, "protocol");
        assert.equal(error.operation, "decode");
        assert.equal(error.queryId, queryId);
        assert.equal(
          error.message,
          "Snowflake COPY returned an unreadable file result"
        );

        return true;
      })
    )
  );
});
