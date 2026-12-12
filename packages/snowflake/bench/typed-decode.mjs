import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { cpus } from "node:os";
import path from "node:path";
import { arch, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { Layer, ManagedRuntime, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";

import { verify } from "./typed-decode-fixture.mjs";

const fixture = path.resolve(process.argv[2], "manifest.json");
const manifest = JSON.parse(await readFile(fixture, "utf-8"));
const origin = "https://decode-fixture.snowflakecomputing.com";
const queryPath = "/queries/v1/query-request";

const workloads = await Promise.all(
  manifest.workloads.map(async (entry) => {
    const bytes = await readFile(
      path.resolve(path.dirname(fixture), entry.file)
    );

    assert.equal(
      createHash("sha256").update(bytes).digest("hex"),
      entry.ipcSha256
    );
    const names = entry.rowtype.map(({ name }) => name);
    const query = `SELECT TYPED_DECODE_${entry.name.toUpperCase()}`;

    const chunk = {
      queryId: `typed-${entry.name}`,
      queryResultFormat: "arrow",
      rowsetBase64: bytes.toString("base64"),
      rowtype: entry.rowtype,
      statementTypeId: 4096,
      total: entry.rows,
    };

    return {
      ...entry,
      bytes: bytes.byteLength,
      names,
      query,
      responseText: JSON.stringify({ data: chunk, success: true }),
    };
  })
);

const fixtures = new Map(
  workloads.map((entry) => [entry.query, entry.responseText])
);

const fixtureFetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, origin);

  if (url.pathname === "/session/v1/login-request") {
    return Response.json({ data: { token: "fixture-session" }, success: true });
  }

  assert.equal(
    new Headers(init.headers).get("authorization"),
    'Snowflake Token="fixture-session"'
  );

  if (url.pathname === "/session") {
    assert.equal(url.searchParams.get("delete"), "true");

    return Response.json({ success: true });
  }

  assert.equal(url.pathname, queryPath);
  const { sqlText } = await new Request(url, init).json();
  const response = fixtures.get(sqlText);
  assert.ok(response);

  return new Response(response, {
    headers: { "content-type": "application/json" },
  });
};

const http = FetchHttpClient.layer.pipe(
  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fixtureFetch))
);

const open = async (directory) => {
  const [publicFiles, internalFiles] = await Promise.all([
    readdir(directory),
    readdir(path.join(directory, "internal")),
  ]);

  const sources = [
    ...publicFiles,
    ...internalFiles.map((name) => `internal/${name}`),
  ]
    .filter((name) => name.endsWith(".js"))
    .toSorted();

  const sha256 = Object.fromEntries(
    await Promise.all(
      sources.map(async (name) => [
        name,
        createHash("sha256")
          .update(await readFile(path.resolve(directory, name)))
          .digest("hex"),
      ])
    )
  );

  const { ConnectorSession, layerWithHttpClient } = await import(
    pathToFileURL(path.resolve(directory, "session.js")).href
  );

  const runtime = ManagedRuntime.make(
    layerWithHttpClient({
      account: "decode-fixture",
      token: Redacted.make("fixture"),
      username: "fixture",
    }).pipe(Layer.provide(http))
  );

  return {
    close: () => runtime.dispose(),
    execute: (sql) =>
      runtime.runPromise(
        ConnectorSession.use((session) => session.execute(sql))
      ),
    query: (sql) =>
      runtime.runPromise(ConnectorSession.use((session) => session.query(sql))),
    sha256,
  };
};

const materialize = (result, names) => {
  const rows = [];

  for (const batch of result.batches) {
    for (let row = 0; row < batch.numRows; row += 1) {
      const record = {};

      for (let column = 0; column < names.length; column += 1) {
        record[names[column]] = batch.get(row, column);
      }

      rows.push(record);
    }
  }

  return rows;
};

const describe = (samplesMs) => {
  const sorted = samplesMs.toSorted((a, b) => a - b);
  const half = sorted.length / 2;

  return {
    maxMs: sorted.at(-1),
    medianMs: (sorted[half - 1] + sorted[half]) / 2,
    minMs: sorted[0],
    samplesMs,
  };
};

const compare = async (workload, baseline, candidate) => {
  const results = await Promise.all([
    baseline.execute(workload.query),
    candidate.execute(workload.query),
  ]);

  for (const result of results) {
    assert.equal(result.format, "arrow");
    assert.equal(result.numRows, workload.rows);
    assert.deepEqual(result.names, workload.names);
    verify(materialize(result, workload.names), workload);
  }

  const phases = [
    {
      name: "baselineMaterialize",
      read: () => materialize(results[0], workload.names),
    },
    {
      name: "candidateMaterialize",
      read: () => materialize(results[1], workload.names),
    },
    { name: "baselineQuery", read: () => baseline.query(workload.query) },
    { name: "candidateQuery", read: () => candidate.query(workload.query) },
  ];

  const samples = Object.fromEntries(phases.map(({ name }) => [name, []]));
  const batches = [];
  const warmups = 4;

  for (let trial = 0; trial < warmups + 12; trial += 1) {
    const rotation = trial % phases.length;
    const order = [...phases.slice(rotation), ...phases.slice(0, rotation)];
    const block = { order: order.map(({ name }) => name) };

    for (const { name, read } of order) {
      globalThis.gc();
      const start = performance.now();
      // oxlint-disable-next-line no-await-in-loop -- Keep timings isolated across candidates and phases.
      const rows = await read();
      const elapsed = performance.now() - start;
      verify(rows, workload);

      if (trial >= warmups) {
        samples[name].push(elapsed);
        block[name] = elapsed;
      }
    }

    if (trial >= warmups) {
      batches.push(block);
    }
  }

  return {
    batches,
    blocksByResult: results.map(({ batches: parts }) => parts.length),
    bytes: workload.bytes,
    ipcSha256: workload.ipcSha256,
    name: workload.name,
    orderedSha256: workload.orderedSha256,
    rows: workload.rows,
    summary: Object.fromEntries(
      Object.entries(samples).map(([name, values]) => [name, describe(values)])
    ),
  };
};

const baseline = await open(process.argv[3]);
const candidate = await open(process.argv[4]);

try {
  const report = [];

  for (const workload of workloads) {
    // oxlint-disable-next-line no-await-in-loop -- Run the projection shapes one at a time.
    report.push(await compare(workload, baseline, candidate));
  }

  console.log(
    JSON.stringify(
      {
        builds: { baseline: baseline.sha256, candidate: candidate.sha256 },
        distribution: manifest.distribution,
        methodology:
          "Independent PyArrow generation writes identical Arrow IPC for both builds. Public ConnectorSession.execute opens one inline Arrow result per build outside the materialization timer. The opened-batch stage reads every indexed cell and assembles complete named rows. The public query stage includes the package's input path from an in-process Fetch response through envelope/base64/IPC processing and named-row return. Both exclude the independent order, shape, and SHA-256 verification performed on every sample. Both rotate order over four warmups and twelve measured blocks; forced GC happens before the timer. Fixture Fetch uses no networking or Snowflake query execution.",
        reports: report,
        runtime: {
          arch,
          cpu: cpus()[0]?.model.trim(),
          node: version,
          platform,
          pyarrow: manifest.pyarrow,
        },
      },
      null,
      2
    )
  );
} finally {
  await Promise.all([baseline.close(), candidate.close()]);
}
