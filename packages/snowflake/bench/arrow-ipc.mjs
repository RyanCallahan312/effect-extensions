import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { arch, cpuUsage, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { Effect, Layer, ManagedRuntime, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { SnowflakeTypes } from "../../effect-snowflake/dist/index.js";
import { layerWithHttpClient, streamArrowIpc } from "../dist/session.js";
import { deliveryTimer, measure, summarize, verifyPair } from "./measure.mjs";
import { manifest } from "./report.mjs";
import { observeRequest } from "./response.mjs";
import {
  exactIntegerReader,
  typedArrowRow,
  typedChecksum,
  typedPayload,
  typedSql,
} from "./typed.mjs";

const host = `127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
const origin = `http://${host}`;
const replay = process.env.BENCH_WIRE_REPLAY === "1";
const rowCount = 20_000;
const baseId = 9_007_199_254_740_992n;

const workloads = [
  {
    columns: ["ID", "EXACT_INT"],
    name: "narrow-exact-integer",
    rows: rowCount,
    sql: "SELECT ID, EXACT_INT FROM BENCH_TYPED_ROWS ORDER BY N",
  },
  {
    columns: ["ID", "EXACT_INT", "EXACT_DECIMAL", "NULLABLE_TEXT", "BYTES"],
    name: "wide-mixed-exact-values",
    rows: rowCount,
    sql: typedSql,
  },
];

const expectedFor = (workload) => {
  if (workload.sql === typedSql) {
    return { rows: workload.rows, sha256: typedChecksum(workload.rows) };
  }

  const hash = createHash("sha256");

  for (let index = 1; index <= workload.rows; index += 1) {
    hash.update(`${baseId + BigInt(index)}\n`);
  }

  return { rows: workload.rows, sha256: hash.digest("hex") };
};

const lowPayload = (row) => {
  assert.ok(row.EXACT_INT === baseId + BigInt(row.ID));

  return row.EXACT_INT.toString();
};

const hostFetch = globalThis.fetch;
let verifyEnvelope = false;
let captured;
let batchTrace;

const fixtureFetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://emulator.snowflakecomputing.com");
  const send = () => hostFetch(origin + url.pathname + url.search, init);

  if (batchTrace) {
    const { trace, start } = batchTrace;
    assert.equal(url.pathname, "/queries/v1/query-request");
    assert.equal(trace.requestMs, undefined);

    return observeRequest(send, trace, {
      onBody: (bytes) => {
        trace.inlineBytes = bytes;
      },
      start,
    });
  }

  const response = await send();

  if (verifyEnvelope && url.pathname === "/queries/v1/query-request") {
    const { data } = await response.clone().json();
    assert.equal(data.queryResultFormat, "arrow");
    assert.ok(!data.chunks?.length);
    assert.ok(data.rowsetBase64);
    captured = {
      bytes: Buffer.from(data.rowsetBase64, "base64"),
      queryId: data.queryId,
    };
  }

  return response;
};

const http = FetchHttpClient.layer.pipe(
  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fixtureFetch))
);

const effect = ManagedRuntime.make(
  layerWithHttpClient({
    account: "emulator",
    database: "BENCH_DB",
    schema: "PUBLIC",
    token: Redacted.make("fake"),
    username: "fake",
  }).pipe(Layer.provide(http))
);

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { RecordBatchReader } = requireAdbc("apache-arrow");

const { AdbcDatabase } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const db = new AdbcDatabase({
  databaseOptions: {
    uri: `fake:fake@${host}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const connection = await db.connect();

const metrics = async () => {
  const response = await hostFetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const consumeBatch = (workload, batch, accept) => {
  assert.deepEqual(
    batch.schema.fields.map(({ name }) => name),
    workload.columns
  );

  if (workload.sql === typedSql) {
    typedArrowRow(batch, accept, SnowflakeTypes.formatDecimal);

    return;
  }

  const ids = batch.getChild("ID");
  const integer = exactIntegerReader(batch.getChild("EXACT_INT"));

  for (let row = 0; row < batch.numRows; row += 1) {
    accept({ EXACT_INT: integer(row), ID: ids.get(row) });
  }
};

const consumeArrow = async (reader, onBatch, phases) => {
  let pullStart = performance.now();
  let rows = 0;

  for await (const batch of reader) {
    const consumeStart = performance.now();
    phases.pullMs += consumeStart - pullStart;
    phases.batches += 1;
    rows += batch.numRows;
    onBatch(batch);
    pullStart = performance.now();
    phases.projectionAndSinkMs += pullStart - consumeStart;
  }

  phases.pullMs += performance.now() - pullStart;

  return rows;
};

const directAdbc = async (workload, onBatch, phases) => {
  const start = performance.now();
  const statement = await connection.createStatement();

  try {
    await statement.setSqlQuery(workload.sql);
    const executeStart = performance.now();
    phases.setupMs = executeStart - start;
    const reader = await statement.executeQuery();
    phases.executeToReaderMs = performance.now() - executeStart;
    assert.equal(await consumeArrow(reader, onBatch, phases), workload.rows);
  } finally {
    const closeStart = performance.now();
    await statement.close();
    phases.closeMs = performance.now() - closeStart;
  }
};

const publicArrowIpc = async (workload, onBatch, phases) => {
  const start = performance.now();
  let rows = 0;
  phases.parts = 0;
  phases.ipcBytes = 0;
  phases.openReaderMs = 0;
  await effect.runPromise(
    Stream.runForEach(streamArrowIpc(workload.sql), (part) =>
      Effect.promise(async () => {
        const received = performance.now();
        phases.firstIpcPartMs ??= received - start;
        assert.deepEqual(
          part.columns.map(({ name }) => name),
          workload.columns
        );
        assert.ok(part.queryId);
        assert.ok(part.bytes instanceof Uint8Array);

        if (verifyEnvelope) {
          assert.equal(part.queryId, captured.queryId);
          assert.ok(
            Buffer.from(
              part.bytes.buffer,
              part.bytes.byteOffset,
              part.bytes.byteLength
            ).equals(captured.bytes)
          );
        }

        phases.parts += 1;
        phases.ipcBytes += part.bytes.byteLength;
        const readerStart = performance.now();
        const reader = RecordBatchReader.from(part.bytes);
        phases.openReaderMs += performance.now() - readerStart;
        const readRows = await consumeArrow(reader, onBatch, phases);
        assert.equal(readRows, part.rowCount);
        rows += readRows;
      })
    ),
    { signal: AbortSignal.timeout(30_000) }
  );
  assert.equal(phases.parts, 1, "expected one inline IPC part");
  assert.equal(rows, workload.rows);
};

const modes = { directAdbc, publicArrowIpc };

const measureRows = async (name, workload, expected, warming = false) => {
  const before = await metrics();
  const phases = { batches: 0, projectionAndSinkMs: 0, pullMs: 0 };
  verifyEnvelope = warming && name === "publicArrowIpc";
  let result;

  try {
    result = await measure(
      workload,
      (accept) =>
        modes[name](
          workload,
          (batch) => consumeBatch(workload, batch, accept),
          phases
        ),
      workload.sql === typedSql ? typedPayload : lowPayload
    );
  } finally {
    verifyEnvelope = false;
    captured = undefined;
  }

  verifyPair(result, expected);
  const after = await metrics();
  const requests = after.requests - before.requests;
  const replayedRequests = after.replayedRequests - before.replayedRequests;
  assert.equal(after.queryRequests - before.queryRequests, 1);

  if (!warming) {
    assert.equal(requests, 1);
    assert.equal(replayedRequests, replay ? 1 : 0);
  }

  return {
    ...result,
    ...phases,
    replayedRequests,
    requests,
    responseBytes: after.bytes - before.bytes,
    serverHandlerMs: after.handlerMs - before.handlerMs,
  };
};

const range = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = sorted.length / 2;

  return {
    max: sorted.at(-1),
    median: (sorted[middle - 1] + sorted[middle]) / 2,
    min: sorted[0],
  };
};

const elapsedCpuMs = (start) => {
  const { user, system } = cpuUsage(start);

  return (user + system) / 1000;
};

// Keep the native reader and session lifetimes identical to the row benchmark.
// Holding batches lets us verify every value after stopping the delivery timer.
const measureBatchDelivery = async (name, workload, expected) => {
  const before = await metrics();
  const batches = [];
  const phases = { batches: 0, projectionAndSinkMs: 0, pullMs: 0 };
  const cpuStart = cpuUsage();
  const trace = {};
  const delivery = deliveryTimer();

  if (name === "publicArrowIpc") {
    batchTrace = { start: delivery.start, trace };
  }

  try {
    await modes[name](
      workload,
      (batch) => {
        delivery.markFirst();
        batches.push(batch);
      },
      phases
    );
  } finally {
    batchTrace = undefined;
  }

  const deliveryMs = delivery.elapsed();

  if (name === "publicArrowIpc") {
    assert.ok(trace.bodyMs <= delivery.firstMs && trace.inlineBytes > 0);
    trace.bodyToBatchMs = delivery.firstMs - trace.bodyMs;
    trace.openReaderMs = phases.openReaderMs;
    trace.ipcBytes = phases.ipcBytes;
  }

  const deliveryCpuMs = elapsedCpuMs(cpuStart);
  assert.ok(batches.length > 0);
  let verificationCpuMs;

  const verified = await measure(
    workload,
    (accept) => {
      const verifyCpuStart = cpuUsage();

      for (const batch of batches) {
        consumeBatch(workload, batch, accept);
      }

      verificationCpuMs = elapsedCpuMs(verifyCpuStart);
    },
    workload.sql === typedSql ? typedPayload : lowPayload
  );

  verifyPair(verified, expected);
  const after = await metrics();
  assert.equal(after.queryRequests - before.queryRequests, 1);
  assert.equal(after.requests - before.requests, 1);
  assert.equal(
    after.replayedRequests - before.replayedRequests,
    replay ? 1 : 0
  );

  return {
    ...trace,
    batches: batches.length,
    deliveryCpuMs,
    deliveryMs,
    firstBatchMs: delivery.firstMs,
    name,
    responseBytes: after.bytes - before.bytes,
    rows: verified.rows,
    serverHandlerMs: after.handlerMs - before.handlerMs,
    sha256: verified.sha256,
    verificationCpuMs,
    verificationMs: verified.totalMs,
  };
};

const profileBatchDelivery = async (names, workload, expected) => {
  const samples = [];

  for (let pair = 0; pair < 12; pair += 1) {
    const order = pair % 2 === 0 ? names : names.toReversed();

    for (const name of order) {
      // oxlint-disable-next-line no-await-in-loop -- Keep process CPU attribution isolated.
      samples.push(await measureBatchDelivery(name, workload, expected));
    }
  }

  const summary = Object.fromEntries(
    names.map((name) => {
      const measured = samples.filter((sample) => sample.name === name);

      const average = (field) =>
        measured.reduce((sum, sample) => sum + sample[field], 0) /
        measured.length;

      return [
        name,
        {
          deliveryCpuMeanMs: average("deliveryCpuMs"),
          deliveryMs: range(measured.map((sample) => sample.deliveryMs)),
          firstBatchMs: range(measured.map((sample) => sample.firstBatchMs)),
          serverHandlerMs: range(
            measured.map((sample) => sample.serverHandlerMs)
          ),
          verificationCpuMeanMs: average("verificationCpuMs"),
          verificationMs: range(
            measured.map((sample) => sample.verificationMs)
          ),
        },
      ];
    })
  );

  return { samples, summary };
};

try {
  const results = [];
  const names = Object.keys(modes);

  for (const workload of workloads) {
    const expected = expectedFor(workload);
    const warmups = {};

    for (const name of names) {
      // oxlint-disable-next-line no-await-in-loop -- Warm each statement/connection before timing.
      warmups[name] = await measureRows(name, workload, expected, true);
    }

    const blocks = [];

    for (let index = 0; index < 12; index += 1) {
      const order = index % 2 === 0 ? names : names.toReversed();
      const block = [];

      for (const name of order) {
        // oxlint-disable-next-line no-await-in-loop -- Benchmark one query at a time.
        block.push({ name, ...(await measureRows(name, workload, expected)) });
      }

      blocks.push(block);
    }

    const summary = Object.fromEntries(
      names.map((name) => {
        const samples = blocks.flat().filter((row) => row.name === name);

        const phases = Object.keys(samples[0]).filter(
          (key) =>
            key.endsWith("Ms") && key !== "totalMs" && key !== "firstRowMs"
        );

        return [
          name,
          {
            ...summarize(samples),
            phases: Object.fromEntries(
              phases.map((key) => [key, range(samples.map((row) => row[key]))])
            ),
            responseBytes: range(samples.map((row) => row.responseBytes)),
          },
        ];
      })
    );

    // oxlint-disable-next-line no-await-in-loop -- Finish diagnostics before changing the projection.
    const batchDelivery = await profileBatchDelivery(names, workload, expected);
    results.push({
      batchDelivery,
      blocks,
      expected,
      summary,
      warmups,
      workload,
    });
  }

  console.log(
    JSON.stringify(
      {
        batchDeliveryMethodology:
          "After the row benchmark, 12 alternating pairs retain all Arrow JS record batches, release the statement and stop the delivery timer. The same projection, order check and SHA-256 sink then verify all retained rows in a separate interval. Process CPU covers every thread in Node, including native ADBC and garbage collection. CPU summaries use arithmetic means because individual samples are subject to OS timer granularity. The Fakesnow server runs in a separate process.",
        manifest: manifest(
          "arrow-ipc",
          replay ? "wire-replay" : "live-fakesnow"
        ),
        methodology:
          "Same 20k ordered rows from the same Fakesnow table. A narrow projection reads text row IDs and exact integers; the five-column projection adds scale-preserving Decimal128, nullable UTF-8, and binary. The public Effect stream yields validated inline Arrow IPC bytes and Apache Arrow JS opens them. Native ADBC executes through its native Snowflake driver and Node driver manager, exposing Arrow JS record batches after native conversion. One shared projection and independent digest verify both. The public bytes are compared to the query envelope's decoded base64 during warmup only. ADBC does not expose its original Snowflake IPC byte stream, and response byte counts do not establish equality of either client's internal representations. Warmup and authentication excluded; 12 counterbalanced samples. Observer phases overlap server activity and independent phase medians are non-additive. In replay, the capture server reuses actual response status, headers and bytes, with no SQL execution or server-side result serialization during measured samples.",
        mode: replay ? "wire-replay" : "live-fakesnow",
        results,
        runtime: {
          arch,
          node: version,
          platform,
          ...JSON.parse(process.env.BENCH_PACKAGE_VERSIONS),
        },
      },
      null,
      2
    )
  );
} finally {
  await effect.dispose();
  await connection.close();
  await db.close();
}
