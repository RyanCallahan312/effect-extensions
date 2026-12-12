import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { arch, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { SnowflakeTypes } from "../../effect-snowflake/dist/index.js";
import { openSession } from "../dist/session-js.js";
import { profileRowDelivery } from "./row-delivery-profile.mjs";
import { verify } from "./typed-decode-fixture.mjs";
import { decimal128Reader } from "./typed.mjs";

const manifest = JSON.parse(
  await readFile(path.resolve(process.argv[2], "manifest.json"), "utf-8")
);

const mixed = manifest.workloads.find(({ name }) => name === "mixed");
const workload = { ...mixed, names: mixed.rowtype.map(({ name }) => name) };

assert.equal(workload.rows, 20_000);

const query = `SELECT ${workload.names.join(", ")} FROM BENCH_VARIED ORDER BY N`;
const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const native = JSON.parse(process.env.BENCH_NATIVE);
const wireReplay = process.env.BENCH_WIRE_REPLAY === "1";
const originalFetch = globalThis.fetch;
let capture = false;
let replay;
let replayRequests = 0;

globalThis.fetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://varied.snowflakecomputing.com");

  const queryRequest = url.pathname === "/queries/v1/query-request";

  if (replay && queryRequest) {
    assert.equal(init.method, "POST");
    assert.equal(JSON.parse(init.body).sqlText, query);
    replayRequests += 1;

    return new Response(replay.bytes, { headers: replay.headers });
  }

  const response = await originalFetch(
    origin + url.pathname + url.search,
    init
  );

  if (capture && queryRequest) {
    assert.ok(response.ok);
    const bytes = await response.clone().arrayBuffer();
    const envelope = JSON.parse(new TextDecoder().decode(bytes));
    assert.equal(envelope.data.queryResultFormat, "arrow");
    assert.ok(envelope.data.rowsetBase64);
    assert.equal(envelope.data.chunks?.length ?? 0, 0);
    replay = {
      bytes,
      headers: { "content-type": response.headers.get("content-type") },
    };
    capture = false;
  }

  return response;
};

const metrics = async () => {
  const response = await originalFetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const options = () => ({ signal: AbortSignal.timeout(30_000) });

const client = await openSession(
  {
    account: "varied",
    database: "BENCH_DB",
    schema: "PUBLIC",
    token: "fixture",
    username: "fixture",
  },
  options()
);

const collectRows = async (rows) => {
  const values = [];

  for await (const row of rows) {
    values.push(row);
  }

  return { values, yields: values.length };
};

const collectBatches = async (batches) => {
  const values = [];
  const batchSizes = [];

  for await (const batch of batches) {
    assert.ok(batch.length > 0);
    batchSizes.push(batch.length);

    for (const row of batch) {
      values.push(row);
    }
  }

  return { batchSizes, values, yields: batchSizes.length };
};

const nativeColumnReader = (column, name) => {
  assert.ok(column);

  if (name === "AMOUNT") {
    assert.equal(column.type.scale, 4);
    const read = decimal128Reader(column, true);

    return (row) => {
      const value = read(row);

      return value === null ? null : SnowflakeTypes.formatDecimal(value, 4);
    };
  }

  if (name === "BYTES") {
    return (row) => {
      const value = column.get(row);

      return value === null ? null : new Uint8Array(value);
    };
  }

  return (row) => column.get(row);
};

const collectNative = async (connection, positional) => {
  const statement = await connection.createStatement();
  const batchSizes = [];
  const values = [];

  try {
    await statement.setSqlQuery(query);
    const reader = await statement.executeQuery();

    for await (const batch of reader) {
      assert.deepEqual(
        batch.schema.fields.map(({ name }) => name),
        workload.names
      );
      batchSizes.push(batch.numRows);

      const readers = workload.names.map((name) =>
        nativeColumnReader(batch.getChild(name), name)
      );

      for (let row = 0; row < batch.numRows; row += 1) {
        // oxlint-disable-next-line unicorn/no-new-array -- Allocate the known positional width.
        const record = positional ? new Array(readers.length) : {};

        for (let column = 0; column < readers.length; column += 1) {
          record[positional ? column : workload.names[column]] =
            readers[column](row);
        }

        values.push(record);
      }
    }

    return { batchSizes, values, yields: batchSizes.length };
  } finally {
    await statement.close();
  }
};

const sample = async ({ run, positional }) => {
  const before = await metrics();
  const beforeReplay = replayRequests;
  const start = performance.now();
  const { values, batchSizes, yields } = await run();
  const wallMs = performance.now() - start;
  const after = await metrics();
  verify(values, workload, positional);
  const buffers = new Set();
  const binaryColumn = positional ? workload.names.indexOf("BYTES") : "BYTES";

  for (const row of values) {
    const bytes = row[binaryColumn];

    if (bytes !== null) {
      assert.ok(!buffers.has(bytes.buffer));
      assert.equal(bytes.byteOffset, 0);
      assert.equal(bytes.byteLength, bytes.buffer.byteLength);
      buffers.add(bytes.buffer);
    }
  }

  const requests = after.requests - before.requests;
  const simulatedRequests = replayRequests - beforeReplay;
  assert.equal(requests, wireReplay ? 0 : 1);
  assert.equal(after.queryRequests - before.queryRequests, requests);
  assert.equal(simulatedRequests, wireReplay ? 1 : 0);
  assert.equal(after.replayedRequests, before.replayedRequests);
  assert.equal(after.loginRequests, before.loginRequests);

  return {
    batchSizes,
    ownedBinaryCells: buffers.size,
    requests,
    responseBytes: wireReplay
      ? replay.bytes.byteLength
      : after.bytes - before.bytes,
    serverHandlerMs: after.handlerMs - before.handlerMs,
    simulatedRequests,
    wallMs,
    yields,
  };
};

const stats = (series) => {
  const sorted = series.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);

  return {
    max: sorted.at(-1),
    median:
      sorted.length % 2 === 0
        ? (sorted[middle - 1] + sorted[middle]) / 2
        : sorted[middle],
    min: sorted[0],
    p95: sorted[Math.ceil(0.95 * sorted.length) - 1],
  };
};

let db;
let connection;

try {
  const modes = {
    stream: {
      run: () => collectRows(client.stream(query, undefined, options())),
    },
    streamBatches: {
      run: () =>
        collectBatches(client.streamBatches(query, undefined, options())),
    },
    streamValueBatches: {
      positional: true,
      run: () =>
        collectBatches(client.streamValueBatches(query, undefined, options())),
    },
    streamValues: {
      positional: true,
      run: () => collectRows(client.streamValues(query, undefined, options())),
    },
  };

  if (native) {
    const requireAdbc = createRequire(
      new URL("../../effect-snowflake/package.json", import.meta.url)
    );

    const { AdbcDatabase, InfoCode } = await import(
      pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager"))
        .href
    );

    db = new AdbcDatabase({
      databaseOptions: {
        uri: `fake:fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
      },
      driver: native.externalLibrary,
    });
    connection = await db.connect();
    const info = await connection.getInfo([InfoCode.DriverVersion]);
    native.reportedVersion = info
      .toArray()
      .find(
        ({ info_name }) => info_name === InfoCode.DriverVersion
      )?.info_value;
    assert.equal(
      native.reportedVersion?.replace(/^v/u, ""),
      native.version.replace(/^v/u, "")
    );
    modes.adbcNamed = { run: () => collectNative(connection, false) };
    modes.adbcPositional = {
      positional: true,
      run: () => collectNative(connection, true),
    };
  }

  const names = Object.keys(modes);

  const forward = names.map((_name, offset) => [
    ...names.slice(offset),
    ...names.slice(0, offset),
  ]);

  const orders = forward.flatMap((order) => [order, order.toReversed()]);

  if (wireReplay) {
    const before = await metrics();
    capture = true;
    verify(await client.query(query, undefined, options()), workload);
    const after = await metrics();
    assert.ok(replay);
    assert.equal(after.queryRequests - before.queryRequests, 1);
    assert.equal(after.replayedRequests, before.replayedRequests);
    // Add two opposite rotations and their reverses so all positions and every pair remain balanced.
    const extra = [forward[0], forward[2]];
    orders.push(...extra.flatMap((order) => [order, order.toReversed()]));
  }

  for (const order of orders.slice(0, 2)) {
    for (const name of order) {
      // oxlint-disable-next-line no-await-in-loop -- Keep server and client work isolated per trial.
      await sample(modes[name]);
    }
  }

  const blocks = [];

  for (const order of orders) {
    const samples = {};

    for (const name of order) {
      // oxlint-disable-next-line no-await-in-loop -- Keep server and client work isolated per trial.
      samples[name] = await sample(modes[name]);
    }

    blocks.push({ order, samples });
  }

  const pair = (row, batch) => ({
    batchWins: blocks.filter(
      ({ samples }) => samples[batch].wallMs < samples[row].wallMs
    ).length,
    rowMinusBatchMs: stats(
      blocks.map(({ samples }) => samples[row].wallMs - samples[batch].wallMs)
    ),
    rowOverBatchRatio: stats(
      blocks.map(({ samples }) => samples[row].wallMs / samples[batch].wallMs)
    ),
  });

  const modesReport = Object.fromEntries(
    names.map((name) => {
      const samples = blocks.map((block) => block.samples[name]);

      return [
        name,
        {
          batchSizes: samples[0].batchSizes,
          responseBytes: stats(samples.map((value) => value.responseBytes)),
          rowsPerSecond: stats(
            samples.map((value) => (workload.rows * 1000) / value.wallMs)
          ),
          serverHandlerMs: stats(samples.map((value) => value.serverHandlerMs)),
          wallMs: stats(samples.map((value) => value.wallMs)),
          yields: stats(samples.map((value) => value.yields)),
        },
      ];
    })
  );

  let delivery;

  if (wireReplay) {
    const before = await metrics();
    const intercepted = replayRequests;

    const pages = await Array.fromAsync(
      client.streamBatches(query, undefined, options())
    );

    verify(pages.flat(), workload);
    const profile = await profileRowDelivery(pages);
    const after = await metrics();
    assert.equal(after.queryRequests, before.queryRequests);
    assert.equal(replayRequests - intercepted, 1);
    delivery = {
      ...profile,
      batchesMs: stats(profile.blocks.map((block) => block.batchesMs)),
      rowMinusBatchMs: stats(
        profile.blocks.map((block) => block.rowsMs - block.batchesMs)
      ),
      rowsMs: stats(profile.blocks.map((block) => block.rowsMs)),
    };
  }

  process.stdout.write(
    `${JSON.stringify(
      {
        blocks,
        delivery,
        methodology: wireReplay
          ? "One executed SELECT captured outside timing. Each measured public JS query uses the exact same Fetch-decoded response body bytes via an in-process Response, without query execution, HTTP transfer or content decompression. Time includes Response creation, transport and decoding, row materialization and JS iteration. Counts, binary ownership and independent ordered SHA verified outside timing."
          : "One executed ordered SELECT per sample against one Fakesnow instance. Warm sessions. Timed driver work and consumption into a flat array. Named/positional schema, order, binary ownership and independent Python fixture SHA verified outside timing. Node ADBC additionally includes native statement setup and close, and converts Arrow batches into identical JS rows. Server handler wall time overlaps client wall time.",
        modes: modesReport,
        native,
        node: { arch, platform, version },
        orderedSha256: workload.orderedSha256,
        paired: {
          named: pair("stream", "streamBatches"),
          positional: pair("streamValues", "streamValueBatches"),
        },
        replay: replay
          ? {
              bytes: replay.bytes.byteLength,
              format: "arrow",
              sha256: createHash("sha256")
                .update(new Uint8Array(replay.bytes))
                .digest("hex"),
            }
          : null,
        versions: JSON.parse(process.env.BENCH_VERSIONS),
        workload: { names: workload.names, query, rows: workload.rows },
      },
      null,
      2
    )}\n`
  );
} finally {
  try {
    await Promise.all([client.close(), connection?.close()]);
    await db?.close();
  } finally {
    globalThis.fetch = originalFetch;
  }
}
