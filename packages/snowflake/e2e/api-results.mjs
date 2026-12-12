import assert from "node:assert/strict";
import process from "node:process";
import { test } from "node:test";

import { getSnowflakeDiagnostics } from "../dist/diagnostics.js";
import { createClient } from "../dist/js.js";
import { openSession } from "../dist/session-js.js";
import { loadCsvResult } from "../dist/stage.js";

const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const config = {
  account: "emulator",
  fetch(input, init) {
    const request = new Request(input, init);
    const url = new URL(request.url);
    assert.equal(url.origin, "https://emulator.snowflakecomputing.com");

    return fetch(
      new Request(
        new URL(url.pathname + url.search, `http://127.0.0.1:${port}`),
        request
      )
    );
  },
  queryTimeout: "10 seconds",
  token: "local-test",
};

const exact = 9_007_199_254_740_993n;
const decimal = "1234567890.1234";

const select =
  'SELECT CAST(? AS NUMBER(38, 0)) AS "ID", CAST(? AS NUMBER(20, 4)) AS "AMOUNT"';

const binds = [exact, { type: "FIXED", value: decimal }];

const clients = {
  "SQL API": createClient,
  connector: (options) =>
    openSession({
      ...options,
      resultFormat: "json",
      username: "fixture",
    }),
};

for (const [transport, connect] of Object.entries(clients)) {
  test(`${transport} reads exact values and reports identifiers for codec failures on Fakesnow`, async (context) => {
    const client = await connect(config);
    context.after(client.close);
    assert.deepEqual(await client.queryValues(select, binds), [
      [exact, decimal],
    ]);

    const failing = await connect({
      ...config,
      resultCodecs: ({ name }) =>
        name === "AMOUNT"
          ? () => {
              throw new Error("private codec message");
            }
          : undefined,
    });

    context.after(failing.close);
    await assert.rejects(failing.queryValues(select, binds), (error) => {
      const diagnostic = getSnowflakeDiagnostics(error);
      assert.equal(diagnostic?.decodeSource, "codec");
      assert.equal(diagnostic.rowIndex, 0);
      assert.equal(diagnostic.columnIndex, 1);
      assert.match(
        transport === "connector"
          ? diagnostic.queryId
          : diagnostic.statementHandle,
        /^[\da-f-]{36}$/iu
      );
      assert.equal(
        transport === "connector"
          ? diagnostic.chunkIndex
          : diagnostic.partitionIndex,
        0
      );
      assert.doesNotMatch(JSON.stringify(error), /private codec|1234567890/u);

      return true;
    });
  });
}

test("loads a headerless file from the named stage root with a recoverable query ID", async (context) => {
  const session = await clients.connector({
    ...config,
    database: "API_CSV",
    schema: "PUBLIC",
  });

  context.after(session.close);

  const { files, queryId } = await loadCsvResult(session, {
    files: ["root.csv"],
    source: { name: ["INTAKE"] },
    table: ["CSV_LOAD"],
  });

  assert.match(queryId, /^[\da-f-]{36}$/iu);
  assert.equal(files[0]?.rowsLoaded, 1n);
  assert.deepEqual(await session.queryValues("SELECT ID, NOTE FROM CSV_LOAD"), [
    [exact, "stage root"],
  ]);
});
