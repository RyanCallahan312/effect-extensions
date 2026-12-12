import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { arch, cpuUsage, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { Effect, Layer, ManagedRuntime, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import {
  SnowflakeClient as Adbc,
  SnowflakeTypes,
} from "../../effect-snowflake/dist/index.js";
import { layer, SnowflakeClient } from "../dist/client.js";
import { prepareSnowflakeRowDecoder } from "../dist/values.js";
import { openConnectorArrow } from "./connector-arrow.mjs";
import { consumeEffect, measure, verifyPair } from "./measure.mjs";
import {
  measureNamedRows,
  nameCounter,
  namedArrowReader,
  namesSql,
  profileNamedConnectorRows,
  profileNamedRows,
} from "./names.mjs";
import { expectedNdjson, measureNdjson } from "./ndjson.mjs";
import { manifest, memorySampler } from "./report.mjs";
import { observeBody } from "./response.mjs";
import {
  typedArrowRow,
  typedChecksum,
  typedPayload,
  typedSql,
} from "./typed.mjs";

const port = Number(process.env.FAKESNOW_PORT);
const wireReplay = process.env.BENCH_WIRE_REPLAY === "1";
const exportNdjson = process.env.BENCH_EXPORT_NDJSON === "1";
const compareNames = process.env.BENCH_NAMES === "1";
const compareConnectorArrow = process.env.BENCH_CONNECTOR_ARROW === "1";
const adbcNameCounter = nameCounter();
const connectorNameCounter = nameCounter();
const sqlNameCounter = nameCounter();

const comparisonSuite = () => {
  if (compareNames) {
    return "names";
  }

  if (exportNdjson) {
    return "ndjson";
  }

  return compareConnectorArrow ? "connector-arrow" : "sql-api";
};

const streamPartitionConcurrency = Number(
  process.env.SNOWFLAKE_BENCH_STREAM_CONCURRENCY ?? 1
);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const hostFetch = globalThis.fetch;

const metrics = async () => {
  const response = await hostFetch(`${origin}/__bench/metrics`);

  return response.json();
};

let pendingPollAt;
let pollGapMs = 0;
let fetchHeadersMs = 0;
let bodyReadMs = 0;
let completedBodies = 0;
let captureNamedBodies;
let connectorQueryRequests = 0;
let verifyConnectorResponse = false;

const connectorPaths = new Set([
  "/queries/v1/query-request",
  "/session",
  "/session/v1/login-request",
]);

const connectorFetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://emulator.snowflakecomputing.com");
  assert.ok(connectorPaths.has(url.pathname));

  const query = url.pathname === "/queries/v1/query-request";

  if (query) {
    connectorQueryRequests += 1;
  }

  const response = await hostFetch(origin + url.pathname + url.search, init);

  if (verifyConnectorResponse && query) {
    const { data } = await response.clone().json();
    assert.equal(data.queryResultFormat, "arrow");
    assert.ok(data.rowsetBase64, "expected an inline Arrow IPC response");
    assert.ok(!data.chunks?.length, "the benchmark measures inline Arrow");
  }

  return response;
};

// The published SQL API client uses HTTPS URLs remapped only for this fixture.
globalThis.fetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://emulator.snowflakecomputing.com");

  if (pendingPollAt !== undefined) {
    pollGapMs += performance.now() - pendingPollAt;
    pendingPollAt = undefined;
  }

  const start = performance.now();
  const response = await hostFetch(origin + url.pathname + url.search, init);
  fetchHeadersMs += performance.now() - start;

  if (init?.method === "GET" && response.status === 202) {
    pendingPollAt = performance.now();
  }

  const capture = response.status === 200 ? captureNamedBodies : undefined;

  return observeBody(
    response,
    ({ readAt, bodyAt, bytes }) => {
      completedBodies += 1;
      bodyReadMs += bodyAt - readAt;

      if (capture) {
        const partition = Number(url.searchParams.get("partition"));
        assert.ok(
          !capture.has(partition),
          "capture one response per partition"
        );
        assert.ok(bytes.byteLength > 0);
        capture.set(partition, bytes);
      }
    },
    capture !== undefined
  );
};

const api = (asyncExecution, settings = {}) =>
  ManagedRuntime.make(
    layer({
      account: "emulator",
      asyncExecution,
      database: "BENCH_DB",
      schema: "PUBLIC",
      streamPartitionConcurrency,
      token: Redacted.make("local"),
      ...settings,
    })
  );

const uri = `fake:fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http`;

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { AdbcDatabase } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const nativeDb = new AdbcDatabase({
  databaseOptions: { uri },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const nativeConnection = await nativeDb.connect();

const connectorReaders = async () => {
  const { RecordBatchReader } = requireAdbc("apache-arrow");
  const { readTextIpc } = await import("./ipc-text.mjs");

  return {
    connectorArrow: (bytes) => RecordBatchReader.from(bytes),
    connectorTextIpc: (bytes) => readTextIpc(bytes).batches,
  };
};

const arrowReaders = compareConnectorArrow
  ? await connectorReaders()
  : undefined;

const connectorArrow = compareConnectorArrow
  ? await openConnectorArrow(origin, hostFetch)
  : undefined;

const openEffectConnector = async (settings = {}) => {
  const [{ ConnectorSession }, { layerWithHttpClient }] = await Promise.all([
    import("../dist/session.js"),
    import("../dist/session-sql.js"),
  ]);

  const localHttp = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, connectorFetch))
  );

  const runtime = ManagedRuntime.make(
    layerWithHttpClient({
      account: "emulator",
      database: "BENCH_DB",
      schema: "PUBLIC",
      token: Redacted.make("fake"),
      username: "fake",
      ...settings,
    }).pipe(Layer.provide(localHttp))
  );

  return {
    close: () => runtime.dispose(),
    execute: (sql) =>
      runtime.runPromise(
        ConnectorSession.use((session) => session.execute(sql)).pipe(
          Effect.timeout("30 seconds")
        )
      ),
    runtime,
  };
};

const effectConnector =
  compareConnectorArrow || compareNames
    ? await openEffectConnector()
    : undefined;

const mappedConnector = compareNames
  ? await openEffectConnector({
      transformResultNames: connectorNameCounter.map,
    })
  : undefined;

const adbc = ManagedRuntime.make(
  Adbc.layer({
    account: "fake",
    databaseOptions: {
      uri: Redacted.make(uri),
    },
    driver: process.env.BENCH_ADBC_LIBRARY,
    maxConnections: 1,
  })
);

const selectDrivers = () => {
  const sqlInline = api(false);

  if (compareNames) {
    return {
      sqlInline,
      sqlMappedNames: api(false, { transformResultNames: sqlNameCounter.map }),
    };
  }

  return wireReplay || exportNdjson || compareConnectorArrow
    ? { sqlInline }
    : { adbc, sqlAsync: api(true), sqlInline };
};

const drivers = selectDrivers();

const isDirectAdbc = (name) =>
  name === "adbcDirect" || name === "adbcMappedNames";

const hasMappedNames = (name) =>
  name === "adbcMappedNames" ||
  name === "connectorMappedNames" ||
  name === "sqlMappedNames";

const isEffectConnector = (name) =>
  name === "effectConnector" ||
  name === "effectConnectorNamed" ||
  name === "connectorMappedNames";

const mapperFor = (name) => {
  if (isDirectAdbc(name)) {
    return adbcNameCounter;
  }

  return isEffectConnector(name) ? connectorNameCounter : sqlNameCounter;
};

const checkConnectorResult = (work, result) => {
  assert.equal(result.numRows, work.rows);
  assert.deepEqual(
    result.names,
    work.typed
      ? ["ID", "EXACT_INT", "EXACT_DECIMAL", "NULLABLE_TEXT", "BYTES"]
      : ["ID", "PAYLOAD"]
  );
};

const consumeConnectorResult = (work, result, accept) => {
  for (const batch of result.batches) {
    for (let row = 0; row < batch.numRows; row += 1) {
      accept(
        work.typed
          ? {
              BYTES: batch.get(row, 4),
              EXACT_DECIMAL: batch.get(row, 2),
              EXACT_INT: batch.get(row, 1),
              ID: batch.get(row, 0),
              NULLABLE_TEXT: batch.get(row, 3),
            }
          : { ID: batch.get(row, 0), PAYLOAD: batch.get(row, 1) }
      );
    }
  }
};

const readEffectConnector = async (work, accept) => {
  const before = connectorQueryRequests;
  const start = performance.now();
  const result = await effectConnector.execute(work.sql);
  const elapsed = performance.now() - start;

  assert.equal(connectorQueryRequests - before, 1, "one connector query");
  checkConnectorResult(work, result);

  const consumeStart = performance.now();
  consumeConnectorResult(work, result, accept);

  return {
    connectorBatches: result.batches.length,
    connectorConsumeAndSinkMs: performance.now() - consumeStart,
    connectorExecuteMs: elapsed,
  };
};

const consumeAdbcBatch = (work, batch, accept) => {
  if (work.typed) {
    typedArrowRow(batch, accept, SnowflakeTypes.formatDecimal);

    return;
  }

  const ids = batch.getChild("ID");
  const payloads = batch.getChild("PAYLOAD");

  for (let index = 0; index < batch.numRows; index += 1) {
    accept(
      exportNdjson
        ? [ids.get(index), payloads.get(index)]
        : { ID: ids.get(index), PAYLOAD: payloads.get(index) }
    );
  }
};

const directAdbc = async (work, accept, mapped) => {
  const start = performance.now();
  const statement = await nativeConnection.createStatement();
  let adbcBatches = 0;
  let adbcSetupMs = 0;
  let adbcExecuteToReaderMs = 0;
  let adbcPullBatchesMs = 0;
  let adbcConsumeAndSinkMs = 0;
  let adbcCloseMs = 0;

  try {
    await statement.setSqlQuery(work.sql);
    const executeStart = performance.now();
    adbcSetupMs = executeStart - start;
    const reader = await statement.executeQuery();
    let pullStart = performance.now();
    adbcExecuteToReaderMs = pullStart - executeStart;

    const named = work.names
      ? namedArrowReader(mapped ? adbcNameCounter.map : undefined)
      : undefined;

    for await (const batch of reader) {
      const consumeStart = performance.now();
      adbcPullBatchesMs += consumeStart - pullStart;
      adbcBatches += 1;

      if (named === undefined) {
        consumeAdbcBatch(work, batch, accept);
      } else {
        named(batch, accept);
      }

      pullStart = performance.now();
      adbcConsumeAndSinkMs += pullStart - consumeStart;
    }

    // Include the final iterator step that reports completion.
    adbcPullBatchesMs += performance.now() - pullStart;
  } finally {
    const closeStart = performance.now();
    await statement.close();
    adbcCloseMs = performance.now() - closeStart;
  }

  return {
    adbcBatches,
    adbcCloseMs,
    adbcConsumeAndSinkMs,
    adbcExecuteToReaderMs,
    adbcPullBatchesMs,
    adbcSetupMs,
  };
};

const checksum = (rows) => {
  const hash = createHash("sha256");

  for (let n = 1; n <= rows; n += 1) {
    hash
      .update(createHash("sha256").update(String(n)).digest("hex"))
      .update("\n");
  }

  return hash.digest("hex");
};

const workloads = [
  {
    repetitions: 8,
    rows: 1,
    sql: "SELECT ID, PAYLOAD FROM BENCH_ROWS WHERE N = 1",
    streamed: false,
  },
  {
    repetitions: 3,
    rows: 20_000,
    sql: "SELECT ID, PAYLOAD FROM BENCH_ROWS ORDER BY N",
    streamed: true,
  },
  {
    repetitions: 3,
    rows: 20_000,
    sql: typedSql,
    streamed: true,
    typed: true,
  },
];

const namedWorkload = {
  names: true,
  repetitions: 2,
  rows: 20_000,
  sql: namesSql,
  streamed: true,
};

const consume = (runtime, work, accept) =>
  runtime.runPromise(
    SqlClient.pipe(
      Effect.flatMap((sql) =>
        consumeEffect(
          work,
          {
            query: (text) => sql.unsafe(text),
            stream: (text) => sql.unsafe(text).stream,
          },
          accept
        )
      )
    ),
    { signal: AbortSignal.timeout(30_000) }
  );

const consumeRaw = (work, accept) =>
  drivers.sqlInline.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) =>
        Stream.runForEach(client.streamRawBatches(work.sql), (batch) =>
          Effect.sync(() => {
            assert.deepEqual(
              batch.columns.map((column) => column.name),
              ["ID", "PAYLOAD"]
            );
            assert.ok(
              batch.columns.every(
                (column) => column.type.toLowerCase() === "text"
              )
            );

            for (const row of batch.rows) {
              accept(row);
            }
          })
        )
      )
    ),
    { signal: AbortSignal.timeout(30_000) }
  );

const median = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);

  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
};

const timeSample = async (workload, consumeRows, mapped) => {
  if (!workload.names && !exportNdjson) {
    return measure(
      workload,
      consumeRows,
      workload.typed ? typedPayload : undefined
    );
  }

  globalThis.gc?.();
  const memory = memorySampler();

  try {
    const sample = workload.names
      ? await measureNamedRows(consumeRows, mapped)
      : await measureNdjson(consumeRows);

    return { ...sample, ...memory.deltas() };
  } finally {
    memory.stop();
  }
};

const sampleBlock = async (
  name,
  workload,
  repetitions,
  expected,
  warming = false
) => {
  const server = await metrics();
  const before = cpuUsage();
  pollGapMs = 0;
  fetchHeadersMs = 0;
  bodyReadMs = 0;
  completedBodies = 0;
  pendingPollAt = undefined;

  const samples = [];

  for (let i = 0; i < repetitions; i += 1) {
    let adbcPhases;
    let connectorPhases;
    const direct = isDirectAdbc(name);
    const mapped = hasMappedNames(name);
    const countNames = mapperFor(name).calls;
    const beforeNames = countNames();
    const beforeQueries = connectorQueryRequests;

    const consumeRows = async (accept) => {
      if (direct) {
        adbcPhases = await directAdbc(workload, accept, mapped);
      } else if (name === "effectConnector") {
        connectorPhases = await readEffectConnector(workload, accept);
      } else if (name === "effectConnectorNamed") {
        await consume(effectConnector.runtime, workload, accept);
      } else if (name === "connectorMappedNames") {
        await consume(mappedConnector.runtime, workload, accept);
      } else if (name === "connectorArrow" || name === "connectorTextIpc") {
        connectorPhases = await connectorArrow.query(
          workload.sql,
          arrowReaders[name],
          (batch) => consumeAdbcBatch(workload, batch, accept)
        );
      } else if (exportNdjson) {
        await consumeRaw(workload, accept);
      } else {
        await consume(drivers[name], workload, accept);
      }
    };

    // oxlint-disable-next-line no-await-in-loop -- One query at a time for per-driver attribution.
    const sample = await timeSample(workload, consumeRows, mapped);

    verifyPair(sample, expected);

    if (isEffectConnector(name)) {
      assert.equal(connectorQueryRequests - beforeQueries, 1);
    }

    if (exportNdjson) {
      assert.equal(sample.bytes, expected.bytes);
    }

    const stats = {
      ...adbcPhases,
      ...connectorPhases,
      firstRowMs: sample.firstRowMs,
      peakArrayBuffersDeltaMiB: sample.peakArrayBuffersDeltaMiB,
      peakExternalDeltaMiB: sample.peakExternalDeltaMiB,
      peakHeapDeltaMiB: sample.peakHeapDeltaMiB,
      peakRssDeltaMiB: sample.peakRssDeltaMiB,
      wallMs: sample.totalMs,
    };

    if (workload.names) {
      const mapperCalls = countNames() - beforeNames;
      assert.equal(
        mapperCalls,
        mapped ? 9 : 0,
        "mapper must run once per column"
      );
      samples.push({
        ...stats,
        mapperCalls,
        rowsPerSecond: sample.rowsPerSecond,
      });
    } else {
      samples.push(stats);
    }
  }

  const cpu = cpuUsage(before);
  const after = await metrics();
  const requests = after.requests - server.requests;
  const replayedRequests = after.replayedRequests - server.replayedRequests;

  if (name.startsWith("sql")) {
    assert.ok(completedBodies >= repetitions && Number.isFinite(bodyReadMs));
    assert.equal(
      completedBodies,
      requests,
      "measure every SQL API response through EOF"
    );
  }

  if (isEffectConnector(name) && !warming) {
    assert.equal(requests, repetitions, "one HTTP request per warmed query");
  }

  if (wireReplay && !warming) {
    assert.ok(
      requests >= repetitions,
      "replay must serve each measured statement"
    );
    assert.equal(
      replayedRequests,
      requests,
      "every measured HTTP response must be replayed"
    );
  }

  const phaseFields = Object.keys(samples[0]).filter(
    (key) =>
      key.startsWith("adbc") ||
      key.startsWith("connector") ||
      key.startsWith("peak")
  );

  const block = {
    ...Object.fromEntries(
      phaseFields.map((key) => [
        key,
        median(samples.map((sample) => sample[key])),
      ])
    ),
    bodyReadMs: bodyReadMs / repetitions,
    clientCpuMs: (cpu.user + cpu.system) / 1000 / repetitions,
    fetchHeadersMs: fetchHeadersMs / repetitions,
    firstRowMs: median(samples.map((s) => s.firstRowMs)),
    handlerMs: (after.handlerMs - server.handlerMs) / repetitions,
    partitionHandlerMs: (after.partitionMs - server.partitionMs) / repetitions,
    pollGapMs: pollGapMs / repetitions,
    requests: requests / repetitions,
    responseBytes: (after.bytes - server.bytes) / repetitions,
    samples,
    serverCpuMs: (after.cpuMs - server.cpuMs) / repetitions,
    wallMs: median(samples.map((s) => s.wallMs)),
  };

  const measured = workload.names
    ? {
        ...block,
        mapperCalls: median(samples.map((sample) => sample.mapperCalls)),
        rowsPerSecond: median(samples.map((sample) => sample.rowsPerSecond)),
      }
    : block;

  return wireReplay
    ? { ...measured, replayedRequests: replayedRequests / repetitions }
    : measured;
};

const liveOrders = [
  ["adbcDirect", "adbc", "sqlAsync", "sqlInline"],
  ["adbc", "sqlInline", "adbcDirect", "sqlAsync"],
  ["sqlInline", "sqlAsync", "adbc", "adbcDirect"],
  ["sqlAsync", "adbcDirect", "sqlInline", "adbc"],
];

const directOrders = [
  ["adbcDirect", "sqlInline"],
  ["sqlInline", "adbcDirect"],
  ["adbcDirect", "sqlInline"],
  ["sqlInline", "adbcDirect"],
];

const rotatingOrders = (names) =>
  names.flatMap((_name, index) => {
    const order = [...names.slice(index), ...names.slice(0, index)];

    return [order, order.toReversed()];
  });

const nameOrders = rotatingOrders([
  "adbcDirect",
  "connectorMappedNames",
  "sqlInline",
  "adbcMappedNames",
  "effectConnectorNamed",
  "sqlMappedNames",
]);

const connectorOrders = rotatingOrders([
  "adbcDirect",
  "connectorArrow",
  "effectConnector",
  "effectConnectorNamed",
  "connectorTextIpc",
  "sqlInline",
]);

const typedConnectorOrders = rotatingOrders([
  "adbcDirect",
  "effectConnector",
  "effectConnectorNamed",
  "sqlInline",
]);

const verifyConnectorNulls = async () => {
  const work = {
    rows: 2,
    sql: "SELECT ID, CASE WHEN N = 1 THEN NULL ELSE PAYLOAD END AS PAYLOAD FROM BENCH_ROWS WHERE N IN (1, 2) ORDER BY N",
    streamed: true,
  };

  const expected = [
    { ID: "1", PAYLOAD: null },
    { ID: "2", PAYLOAD: createHash("sha256").update("2").digest("hex") },
  ];

  const verify = async (read) => {
    const rows = [];
    await read((row) => rows.push(row));
    assert.deepEqual(rows, expected);
  };

  await verify((accept) => directAdbc(work, accept));
  await verify((accept) => readEffectConnector(work, accept));
  await verify((accept) => consume(effectConnector.runtime, work, accept));

  for (const readBatches of Object.values(arrowReaders)) {
    // oxlint-disable-next-line no-await-in-loop -- The two JS readers use one fixture session.
    await verify((accept) =>
      connectorArrow.query(work.sql, readBatches, (batch) =>
        consumeAdbcBatch(work, batch, accept)
      )
    );
  }

  await verify((accept) => consume(drivers.sqlInline, work, accept));

  return expected.length;
};

const profileMappedQuery = async (workload, expected) => {
  const captured = new Map();
  captureNamedBodies = captured;

  try {
    const sample = await measureNamedRows(
      (accept) => consume(drivers.sqlMappedNames, workload, accept),
      true
    );

    verifyPair(sample, expected);
  } finally {
    captureNamedBodies = undefined;
  }

  assert.ok(captured.size > 0, "missing SQL API replay capture");

  const bodies = Array.from({ length: captured.size }, (_value, partition) => {
    const body = captured.get(partition);
    assert.ok(body, "expected every decoded HTTP response body");

    return body;
  });

  return profileNamedRows(bodies, expected, prepareSnowflakeRowDecoder);
};

const profileConnectorColumns = (result, verifiedRows) => {
  const columns = result.names.map((name, index) => ({
    expected: verifiedRows.map((row) => row[name]),
    index,
    name,
    samples: [],
  }));

  const warmups = 2;
  const rounds = columns.length * 2;

  for (let run = 0; run < warmups + rounds; run += 1) {
    const offset = run % columns.length;
    const order = [...columns.slice(offset), ...columns.slice(0, offset)];

    for (const column of run % 2 === 0 ? order : order.toReversed()) {
      globalThis.gc?.();
      const start = performance.now();
      const values = [];

      for (const batch of result.batches) {
        for (let row = 0; row < batch.numRows; row += 1) {
          values.push(batch.get(row, column.index));
        }
      }

      const duration = performance.now() - start;
      assert.deepEqual(values, column.expected);

      if (run >= warmups) {
        column.samples.push(duration);
      }
    }
  }

  return {
    columns: Object.fromEntries(
      columns.map(({ name, samples }) => [
        name,
        { medianMs: median(samples), samples },
      ])
    ),
    methodology:
      "Rotates and reverses the order of individual column scans on the same opened Arrow result. Each timed scan collects one column into a fresh array using public indexed access. All cell values are checked against checksum-verified records after timing. Independent scans have different allocation and cache behavior from reading complete rows.",
    rounds,
    warmups,
  };
};

const profileTypedConnector = async (workload, expected) => {
  const before = connectorQueryRequests;
  const result = await effectConnector.execute(workload.sql);
  assert.equal(connectorQueryRequests - before, 1, "one capture query");
  checkConnectorResult(workload, result);

  const materialize = () => {
    const rows = [];
    consumeConnectorResult(workload, result, (row) => rows.push(row));

    return rows;
  };

  const verifyRows = async (rows) => {
    const sample = await measure(
      workload,
      (accept) => {
        for (const row of rows) {
          accept(row);
        }
      },
      typedPayload
    );

    verifyPair(sample, expected);

    return sample.totalMs;
  };

  const rows = materialize();
  await verifyRows(rows);

  const warmups = 4;
  const repetitions = 12;
  const samples = [];

  for (let index = 0; index < warmups + repetitions; index += 1) {
    const materializeFirst = index % 2 === 0;
    // oxlint-disable-next-line no-await-in-loop -- Alternate phases without overlapping them.
    const firstSinkMs = materializeFirst ? undefined : await verifyRows(rows);
    globalThis.gc?.();
    const start = performance.now();
    const freshRows = materialize();
    const materializeMs = performance.now() - start;
    // oxlint-disable-next-line no-await-in-loop -- Alternate phases without overlapping them.
    const sinkMs = firstSinkMs ?? (await verifyRows(rows));
    // oxlint-disable-next-line no-await-in-loop -- Verify each timed materialization independently of both phase timers.
    await verifyRows(freshRows);

    if (index >= warmups) {
      samples.push({ materializeFirst, materializeMs, sinkMs });
    }
  }

  return {
    batches: result.batches.length,
    columnReads: profileConnectorColumns(result, rows),
    medians: {
      materializeMs: median(samples.map((sample) => sample.materializeMs)),
      sinkMs: median(samples.map((sample) => sample.sinkMs)),
    },
    methodology:
      "One untimed ConnectorSession.execute captures an inline Arrow result after the paired comparison. Materialization reads every cell (including bigint, scaled decimal text and binary copies) and collects the same typed records as the indexed comparison. The sink runs the existing benchmark order checks, typedPayload, RSS sampling and SHA-256 updates on pre-materialized rows. Each fresh materialization and sink traversal is verified against the independent digest. Four warmup pairs precede twelve split phase pairs with alternating order. Phase timings are independent and nonadditive. They exclude HTTP, envelope parsing and IPC setup.",
    samples,
    warmups,
  };
};

try {
  const results = [];

  const ordinaryWorkloads = exportNdjson ? [workloads[1]] : workloads;

  const selected = compareNames ? [namedWorkload] : ordinaryWorkloads;

  for (const workload of selected) {
    const readOrders =
      wireReplay || exportNdjson || workload.typed ? directOrders : liveOrders;

    const connectorComparison = workload.typed
      ? typedConnectorOrders
      : connectorOrders;

    const readComparison = compareConnectorArrow
      ? connectorComparison
      : [...readOrders, ...readOrders.toReversed()];

    const orders = workload.names ? nameOrders : readComparison;

    const expected = exportNdjson
      ? expectedNdjson(workload.rows)
      : {
          rows: workload.rows,
          sha256: (workload.typed ? typedChecksum : checksum)(workload.rows),
        };

    for (const name of orders[0]) {
      verifyConnectorResponse = isEffectConnector(name);

      try {
        // oxlint-disable-next-line no-await-in-loop -- Warm each connection and query shape outside the samples.
        await sampleBlock(name, workload, 1, expected, true);
      } finally {
        verifyConnectorResponse = false;
      }
    }

    const blocks = [];

    for (const order of orders) {
      for (const name of order) {
        // oxlint-disable-next-line no-await-in-loop -- Counterbalance order without overlapping drivers.
        const block = await sampleBlock(
          name,
          workload,
          workload.repetitions,
          expected
        );

        blocks.push({ name, ...block });
      }
    }

    const medians = Object.fromEntries(
      orders[0].map((name) => {
        const byDriver = blocks.filter((block) => block.name === name);

        const fields = Object.keys(byDriver[0]).filter(
          (key) => key !== "name" && key !== "samples"
        );

        return [
          name,
          Object.fromEntries(
            fields.map((key) => [
              key,
              median(byDriver.map((block) => block[key])),
            ])
          ),
        ];
      })
    );

    if (workload.names) {
      // oxlint-disable-next-line no-await-in-loop -- Capture only after every measured block.
      const clientPhases = await profileMappedQuery(workload, expected);
      const before = connectorQueryRequests;
      // oxlint-disable-next-line no-await-in-loop -- Capture one untimed public Arrow result after the paired comparison.
      const result = await mappedConnector.execute(workload.sql);
      assert.equal(connectorQueryRequests - before, 1);
      const connectorClientPhases = profileNamedConnectorRows(result, expected);
      results.push({
        blocks,
        clientPhases,
        connectorClientPhases,
        expected,
        medians,
        workload,
      });
    } else if (compareConnectorArrow && workload.typed) {
      // oxlint-disable-next-line no-await-in-loop -- Capture only after every measured block.
      const clientPhases = await profileTypedConnector(workload, expected);
      results.push({ blocks, clientPhases, expected, medians, workload });
    } else {
      results.push({ blocks, expected, medians, workload });
    }
  }

  const connectorNullCheckRows = compareConnectorArrow
    ? await verifyConnectorNulls()
    : undefined;

  console.log(
    JSON.stringify(
      {
        adbcPhaseMethodology:
          "Direct ADBC only. Setup covers statement creation and setSqlQuery. Execute-to-reader covers executeQuery until the native manager returns a reader. Pull covers advancing the reader, including the terminal step. These client-observed wall intervals may include server and network waits and overlap server timings. Consume-and-sink includes Arrow projection, JS conversion, ordering checks, hash updates, and full NDJSON flushes. The final partial NDJSON flush is part of total wall time, outside the batch phase. Close covers statement.close. Medians for phases are independent and need not sum to the median total.",
        connectorArrowMethodology: compareConnectorArrow
          ? "The public Effect connector session uses execute and indexed Arrow batch access, projecting each record to named keys for the common ordered checksum. A second public Effect mode uses the same session through the generic SqlClient, with query for one row and stream for the two 20,000-row workloads. Its named rows feed the same checksum as the other drivers. The indexed execute phase includes HTTP, envelope and IPC parsing; consume-and-sink includes cell access, record projection and verification. Two direct-fetch text-only prototypes share a session, inline Arrow bytes and the same projection as direct native ADBC. The typed workload uses native ADBC, both public Effect connector modes and the public SQL API. Warmups exclude session startup. The benchmark requires exactly one HTTP request for each warmed Effect connector query. Text workloads use twelve blocks per mode; typed uses eight. Phase medians are independent."
          : undefined,
        connectorNullCheckRows,
        exportNdjson,
        manifest: manifest(
          comparisonSuite(),
          wireReplay ? "wire-replay" : "live-fakesnow"
        ),
        methodology: wireReplay
          ? "Warmed local HTTP wire replay. Fakesnow executed the same seeded-table queries once per mode during warmup. Timing uses captured status, headers, and HTTP bodies unchanged, including gzip SQL API partitions, inline Arrow from native ADBC, and reused response handles. Requests use loopback HTTP and both clients decode their native result formats. Driver order is counterbalanced within each workload. Query execution, serialization, and server-side compression are excluded from timed samples. Wall time includes ordered row and SHA-256 validation."
          : "Same seeded table for each comparison. One warmup per mode and query shape, then blocks with counterbalanced order. CPU is process-wide user + system time per query. Server handler wall time ends at emission of the final body; async work can continue between requests. Poll gap is elapsed from pending GET response headers until the next request starts. Response bytes count HTTP response bodies. Wall time includes ordered row and SHA-256 validation.",
        mode: wireReplay ? "wire-replay" : "live-fakesnow",
        namesMethodology: compareNames
          ? "Same SQL and nine VARCHAR columns using the public Effect SqlClient streams over the connector and SQL API, and direct native ADBC Arrow. All paths materialize named JS objects and validate property order and the independently generated ordered payload checksum. Mapped paths transform the source labels to camelCase once per column per statement. Original-label paths check unmodified keys and zero mapper calls. Connector warmups confirm inline Arrow and measured connector queries each use one POST. Twelve counterbalanced blocks per mode, two queries per block. SQL identifiers are unchanged. The separate body/decoder/sink profile is specific to the mapped SQL API path."
          : undefined,
        ndjsonMethodology: exportNdjson
          ? "One UTF-8 JSON array per line, positional text columns ID and PAYLOAD, no header. SQL API uses raw wire cells and validates its column metadata. Direct ADBC reads Arrow text vectors and builds equivalent arrays. Both encode chunks of 1024 rows to the same in-memory SHA-256 sink. No file or downstream network writes are timed. Ordered output and exact byte length are verified against independently constructed lines."
          : undefined,
        results,
        runtime: {
          arch,
          node: version,
          platform,
          streamPartitionConcurrency,
          ...JSON.parse(process.env.BENCH_PACKAGE_VERSIONS),
        },
        typedMethodology:
          "The typed workload compares direct ADBC and synchronous SQL API. Direct ADBC converts exact Arrow integer/decimal representations to BigInt and scale-preserving text in the measured loop. Both paths validate row order, encode bytes as hex, and compare an ordered checksum to independently generated expected integer, decimal, nullable text, and binary values.",
      },
      null,
      2
    )
  );
} finally {
  await mappedConnector?.close();
  await effectConnector?.close();
  globalThis.fetch = hostFetch;
  await Promise.all(Object.values(drivers).map((runtime) => runtime.dispose()));
  await connectorArrow?.close();
  await nativeConnection.close();
  await nativeDb.close();
}
