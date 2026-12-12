import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { env, version } from "node:process";

import { openSession } from "../dist/session-js.js";
import { quoteIdentifierPath } from "../dist/sql.js";
import { loadCsv } from "../dist/stage.js";

const port = Number(env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const originalFetch = globalThis.fetch;

const { files, firstId, rowCount, samplePairs } = JSON.parse(
  env.BENCH_COPY_INPUT
);

const rows = Array.from({ length: rowCount }, (_, n) => [
  BigInt(firstId) + BigInt(n),
  `row ${n}, "雪"`,
]);

const metrics = async () => {
  const response = await originalFetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const sample = async (write, arrayBinds = 0) => {
  const before = await metrics();
  const start = performance.now();
  const result = await write();
  const totalMs = performance.now() - start;
  const after = await metrics();
  assert.equal(after.queryRequests - before.queryRequests, 1);
  assert.equal(after.arrayBindRequests - before.arrayBindRequests, arrayBinds);

  return {
    result,
    timing: {
      queryRequestBodyBytes: after.queryBodyBytes - before.queryBodyBytes,
      responseBodyBytes: after.bytes - before.bytes,
      rowsPerSecond: (rows.length * 1000) / totalMs,
      totalMs,
    },
  };
};

const source = { name: ["BENCH_CSV"], prefix: "batches" };
const copyTable = ["COPY_LOAD"];
const bindTable = ["ARRAY_LOAD"];

const run = async (session) => {
  const selectRows = (table) =>
    session.queryValues(
      `SELECT ID, PAYLOAD FROM ${quoteIdentifierPath(...table)} ORDER BY ID`
    );

  const clearRows = (table) =>
    session.query(`DELETE FROM ${quoteIdentifierPath(...table)}`);

  const copy = (file) =>
    loadCsv(session, { files: [file], source, table: copyTable });

  const bind = () =>
    session.insertRows(
      { columns: ["ID", "PAYLOAD"], rows, table: bindTable },
      { bindingMode: "array" }
    );

  const copyTrial = async (file) => {
    const staged = await sample(() => copy(file));
    assert.deepEqual(
      staged.result.map(({ rowsLoaded, status }) => [rowsLoaded, status]),
      [[BigInt(rows.length), "LOADED"]]
    );
    assert.deepEqual(await selectRows(copyTable), rows);
    await clearRows(copyTable);

    return staged.timing;
  };

  const bindTrial = async () => {
    const bound = await sample(bind, 1);
    assert.deepEqual(bound.result, [
      { "number of rows inserted": BigInt(rows.length) },
    ]);
    assert.deepEqual(await selectRows(bindTable), rows);
    await clearRows(bindTable);

    return bound.timing;
  };

  const pairedTrial = async (file, copyFirst) => {
    if (copyFirst) {
      const staged = await copyTrial(file);
      const bound = await bindTrial();

      return { bind: bound, copy: staged, order: ["copy", "bind"] };
    }

    const bound = await bindTrial();
    const staged = await copyTrial(file);

    return { bind: bound, copy: staged, order: ["bind", "copy"] };
  };

  const pairs = [];

  for (const [index, staged] of files.entries()) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Pair order is part of the benchmark.
    const pair = await pairedTrial(staged.file, index % 2 === 0);

    if (index >= files.length - samplePairs) {
      pairs.push({ ...pair, staging: staged });
    }
  }

  // Files are immutable and Snowflake's default load history prevents replay.
  const replay = await copy(files[0].file);
  assert.deepEqual(
    replay.map(({ rowsLoaded, status }) => [rowsLoaded, status]),
    [[0n, "LOAD_SKIPPED"]]
  );
  assert.deepEqual(await selectRows(copyTable), []);

  return { pairs, replay: "LOAD_SKIPPED" };
};

const loopbackFetch = (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://fixture.snowflakecomputing.com");

  return originalFetch(origin + url.pathname + url.search, {
    ...init,
    redirect: "error",
  });
};

const session = await openSession({
  account: "fixture",
  database: "BENCH_DB",
  fetch: loopbackFetch,
  schema: "PUBLIC",
  token: "fixture",
  username: "fake",
});

try {
  console.log(
    JSON.stringify(
      {
        node: version,
        rowCount,
        samplePairs,
        ...(await run(session)),
      },
      null,
      2
    )
  );
} finally {
  await session.close();
}
