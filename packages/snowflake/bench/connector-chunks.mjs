import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";

import { Effect, ManagedRuntime, Predicate, Redacted, Stream } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

import { SnowflakeTypes } from "../../effect-snowflake/dist/index.js";
import { layer } from "../dist/session-sql.js";
import { ConnectorSession, streamArrowIpc } from "../dist/session.js";
import { measure, summarize, verifyPair } from "./measure.mjs";
import { decimal128Reader } from "./typed.mjs";

const url = new URL(process.env.CHUNKS_SNOWFLAKE_ORIGIN);

assert.equal(url.hostname, "127.0.0.1");

const hostFetch = globalThis.fetch;
const baseId = 9_007_199_254_740_992n;
const workload = { rows: 20_000, sql: "SELECT TYPED_CHUNKS" };
const storageLatencyMs = Number(process.env.CHUNKS_STORAGE_LATENCY_MS ?? 0);
const fields = ["ID", "AMOUNT", "NOTE", "BYTES"];
const sortedFields = fields.toSorted();
let trace;

const metrics = async () => {
  const response = await hostFetch(new URL("/__metrics", url));
  assert.ok(response.ok);
  const { data } = await response.json();

  return data;
};

const completedMetrics = async (before) => {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    // oxlint-disable-next-line no-await-in-loop -- Allow the server to record the final write after the client receives it.
    const after = await metrics();
    const sample = after.lastQuery;

    if (
      after.queries === before.queries + 1 &&
      sample?.manifestSendEndMs !== undefined &&
      sample?.chunks.length === 4 &&
      sample.active === 0
    ) {
      return after;
    }

    // oxlint-disable-next-line no-await-in-loop -- Read the terminal server timeline outside the sample timer.
    await delay(1);
  }

  assert.fail(
    "expected exactly one complete manifest and its four storage GETs"
  );
};

const describeServer = ({ lastQuery: sample }) => {
  const ordered = sample.chunks.toSorted((a, b) => a.arrivalMs - b.arrivalMs);
  assert.deepEqual(ordered.map(({ index }) => index).toSorted(), [0, 1, 2, 3]);
  assert.ok(sample.peak >= 1 && sample.peak <= ordered.length);
  const firstGet = ordered[0].arrivalMs;
  const lastGet = ordered.at(-1).arrivalMs;
  const lastSend = Math.max(...ordered.map((entry) => entry.sendEndMs));

  for (const { arrivalMs, sendStartMs, sendEndMs } of ordered) {
    assert.ok(arrivalMs <= sendStartMs && sendStartMs <= sendEndMs);
    assert.ok(sendStartMs - arrivalMs >= storageLatencyMs - 0.5);
  }

  return {
    ...sample,
    firstGetToLastArrivalMs: lastGet - firstGet,
    firstGetToLastSendMs: lastSend - firstGet,
    manifestSendToFirstGetMs: firstGet - sample.manifestSendEndMs,
    queryToFirstGetMs: firstGet,
    queryToLastSendMs: lastSend,
  };
};

globalThis.fetch = async (input, init) => {
  const target = new URL(input);
  assert.equal(target.host, url.host);

  if (target.protocol === "https:") {
    target.protocol = "http:";
  }

  const current = trace;
  const manifest = target.pathname === "/queries/v1/query-request";
  const chunk = target.pathname.startsWith("/chunk/");

  if (current === undefined || !(manifest || chunk)) {
    return hostFetch(target, init);
  }

  const mark = {
    path: target.pathname,
    requestMs: performance.now() - current.start,
    sampleId: target.searchParams.get("sample"),
  };

  current.requests.push(mark);
  const response = await hostFetch(target, init);
  mark.headersMs = performance.now() - current.start;

  if (manifest) {
    const arrayBuffer = response.arrayBuffer.bind(response);
    response.arrayBuffer = async () => {
      const bytes = await arrayBuffer();
      mark.bodyMs = performance.now() - current.start;

      return bytes;
    };

    return response;
  }

  assert.ok(response.body);

  const body = response.body.pipeThrough(
    new TransformStream({
      flush() {
        mark.bodyMs = performance.now() - current.start;
      },
      transform(bytes, controller) {
        controller.enqueue(bytes);
      },
    })
  );

  Object.defineProperty(response, "body", { value: body });

  return response;
};

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { RecordBatchReader } = requireAdbc("apache-arrow");

const { AdbcDatabase } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const database = new AdbcDatabase({
  databaseOptions: {
    uri: `fake:fake@${url.host}/?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const connection = await database.connect();

const openEffect = (settings) =>
  ManagedRuntime.make(
    layer({
      account: "fixture",
      host: url.host,
      token: Redacted.make("fixture-oauth"),
      username: "fixture-user",
      ...settings,
    })
  );

const effectDefault = openEffect({});
const effectFour = openEffect({ streamChunkConcurrency: 4 });

const checkId = (row, ordinal) => {
  if (ordinal === 1) {
    assert.deepEqual(Object.keys(row).toSorted(), sortedFields);
  }

  assert.equal(row.ID, baseId + BigInt(ordinal));
};

const namedPayload = (row) => {
  assert.ok(Predicate.isString(row.AMOUNT));
  assert.ok(row.NOTE === null || Predicate.isString(row.NOTE));
  assert.ok(row.BYTES instanceof Uint8Array);

  return JSON.stringify([
    row.ID.toString(),
    row.AMOUNT,
    row.NOTE,
    Buffer.from(row.BYTES).toString("hex"),
  ]);
};

const hash = createHash("sha256");

for (let n = 1; n <= workload.rows; n += 1) {
  const bytes = createHash("sha256")
    .update(String(n))
    .digest("hex")
    .slice(0, 16);

  hash.update(
    JSON.stringify([
      String(baseId + BigInt(n)),
      `-123456789012345678901.${String(n % 10_000).padStart(4, "0")}`,
      n % 4 === 0 ? null : `note-${n}-雪`,
      bytes,
    ])
  );
  hash.update("\n");
}

const expected = { rows: workload.rows, sha256: hash.digest("hex") };

const consumeArrowBatch = (batch, accept) => {
  const ids = batch.getChild("ID");
  const amounts = batch.getChild("AMOUNT");
  const notes = batch.getChild("NOTE");
  const bytes = batch.getChild("BYTES");

  const getId =
    ids.type.scale === 0 ? decimal128Reader(ids) : (index) => ids.get(index);

  const getAmount = decimal128Reader(amounts);
  assert.equal(amounts.type.scale, 4);

  for (let index = 0; index < batch.numRows; index += 1) {
    accept({
      AMOUNT: SnowflakeTypes.formatDecimal(getAmount(index), 4),
      BYTES: bytes.get(index),
      ID: getId(index),
      NOTE: notes.get(index),
    });
  }
};

const directAdbc = async (accept, prefetch) => {
  const statement = await connection.createStatement();

  try {
    if (prefetch !== undefined) {
      statement.setOption(
        "adbc.snowflake.rpc.prefetch_concurrency",
        String(prefetch)
      );
    }

    await statement.setSqlQuery(workload.sql);
    const reader = await statement.executeQuery();

    for await (const batch of reader) {
      consumeArrowBatch(batch, accept);
    }
  } finally {
    await statement.close();
  }
};

const namedEffect = (runtime) => (accept) =>
  runtime.runPromise(
    SqlClient.use((sql) =>
      Stream.runForEachArray(sql.unsafe(workload.sql).stream, (rows) =>
        Effect.sync(() => {
          for (const row of rows) {
            accept(row);
          }
        })
      )
    )
  );

const ipcEffect = (runtime) => (accept) =>
  runtime.runPromise(
    Stream.runForEach(streamArrowIpc(workload.sql), ({ bytes, rowCount }) =>
      Effect.sync(() => {
        const reader = RecordBatchReader.from(bytes);
        let rows = 0;

        for (const batch of reader) {
          consumeArrowBatch(batch, accept);
          rows += batch.numRows;
        }

        assert.equal(rows, rowCount);
      })
    )
  );

const drivers = {
  adbcPrefetchFour: (accept) => directAdbc(accept, 4),
  directAdbc,
  effectDefault: namedEffect(effectDefault),
  effectFour: namedEffect(effectFour),
  ipcDefault: ipcEffect(effectDefault),
  ipcFour: ipcEffect(effectFour),
};

const appendIndexedBatch = (batch, accept) => {
  for (let row = 0; row < batch.numRows; row += 1) {
    accept({
      AMOUNT: batch.get(row, 1),
      BYTES: batch.get(row, 3),
      ID: batch.get(row, 0),
      NOTE: batch.get(row, 2),
    });
  }
};

const indexedEffect = (accept) =>
  effectDefault.runPromise(
    ConnectorSession.use((session) =>
      Stream.runForEach(session.streamArrowBatches(workload.sql), (batch) =>
        Effect.sync(() => appendIndexedBatch(batch, accept))
      )
    )
  );

const range = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = sorted.length / 2;

  return {
    max: sorted.at(-1),
    median: (sorted[middle - 1] + sorted[middle]) / 2,
    min: sorted[0],
  };
};

const profileFetch = async (consume) => {
  const before = await metrics();
  const current = { requests: [], start: 0 };
  let rows = 0;
  let firstRowMs;
  let finalRowMs;
  trace = current;

  try {
    const sample = await measure(
      workload,
      (accept) => {
        current.start = performance.now();

        return consume((row) => {
          rows += 1;
          firstRowMs ??= performance.now() - current.start;

          if (rows === workload.rows) {
            finalRowMs = performance.now() - current.start;
          }

          accept(row);
        });
      },
      namedPayload,
      checkId
    );

    verifyPair(sample, expected);
  } finally {
    trace = undefined;
  }

  const [manifest, ...chunks] = current.requests;
  const server = describeServer(await completedMetrics(before));
  assert.equal(manifest.path, "/queries/v1/query-request");
  assert.deepEqual(chunks.map(({ path }) => path).toSorted(), [
    "/chunk/0",
    "/chunk/1",
    "/chunk/2",
    "/chunk/3",
  ]);

  for (const { requestMs, headersMs, bodyMs } of current.requests) {
    assert.ok(requestMs <= headersMs && headersMs <= bodyMs);
  }

  for (const chunk of chunks) {
    assert.equal(chunk.sampleId, server.id);
  }

  return {
    chunks,
    finalRowMs,
    firstChunkBodyMs: Math.min(...chunks.map((chunk) => chunk.bodyMs)),
    firstRowMs,
    lastChunkBodyMs: Math.max(...chunks.map((chunk) => chunk.bodyMs)),
    manifest,
    server,
  };
};

const profileRows = async () => {
  const result = await effectDefault.runPromise(
    ConnectorSession.use((session) => session.execute(workload.sql))
  );

  assert.deepEqual(result.names, fields);
  assert.equal(result.numRows, workload.rows);

  const project = () => {
    const rows = [];

    for (const batch of result.batches) {
      appendIndexedBatch(batch, (row) => rows.push(row));
    }

    return rows;
  };

  const sink = async (rows) => {
    const sample = await measure(
      workload,
      (accept) => {
        for (const row of rows) {
          accept(row);
        }
      },
      namedPayload,
      checkId
    );

    verifyPair(sample, expected);

    return sample.totalMs;
  };

  const fixed = project();
  await sink(fixed);

  const samples = [];

  for (let index = 0; index < 8; index += 1) {
    // oxlint-disable-next-line no-await-in-loop -- Alternate isolated projection and sink measurements.
    const firstSink = index % 2 === 0 ? undefined : await sink(fixed);
    const start = performance.now();
    const rows = project();
    const projectMs = performance.now() - start;
    // oxlint-disable-next-line no-await-in-loop -- Alternate isolated projection and sink measurements.
    const sinkMs = firstSink ?? (await sink(fixed));
    // oxlint-disable-next-line no-await-in-loop -- Each timed materialization is independently verified.
    await sink(rows);

    if (index >= 2) {
      samples.push({ projectMs, sinkMs });
    }
  }

  return {
    projection: range(samples.map(({ projectMs }) => projectMs)),
    samples,
    sink: range(samples.map(({ sinkMs }) => sinkMs)),
  };
};

let referenceNetwork;

const verifySample = async (name, warming = false) => {
  const before = await metrics();

  const sample = await measure(workload, drivers[name], namedPayload, checkId);

  const after = await completedMetrics(before);
  verifyPair(sample, expected);

  const chunks = after.downloads.slice(before.downloads.length).toSorted();
  assert.deepEqual(chunks, [0, 1, 2, 3]);
  const queries = after.queries - before.queries;
  assert.equal(queries, 1);

  const network = {
    chunks: chunks.length,
    manifestBytes: after.manifestBytes - before.manifestBytes,
    queries,
    storageBytes: after.storageBytes - before.storageBytes,
  };

  if (!warming) {
    referenceNetwork ??= network;
    assert.deepEqual(network, referenceNetwork);
  }

  return { ...sample, network, server: describeServer(after) };
};

try {
  const names = Object.keys(drivers);

  for (const name of names) {
    // oxlint-disable-next-line no-await-in-loop -- Warm one scoped session at a time.
    await verifySample(name, true);
  }

  const orders = names.flatMap((_name, index) => {
    const order = [...names.slice(index), ...names.slice(0, index)];

    return [order, order.toReversed()];
  });

  const pairs = [];

  for (const order of orders) {
    const pair = { order };

    for (const name of order) {
      // oxlint-disable-next-line no-await-in-loop -- Keep timings isolated across clients.
      pair[name] = await verifySample(name);
    }

    pairs.push(pair);
  }

  const summary = Object.fromEntries(
    names.map((name) => {
      const samples = pairs.map((pair) => pair[name]);

      return [
        name,
        {
          ...summarize(samples),
          server: {
            firstGetToLastArrivalMs: range(
              samples.map(({ server }) => server.firstGetToLastArrivalMs)
            ),
            firstGetToLastSendMs: range(
              samples.map(({ server }) => server.firstGetToLastSendMs)
            ),
            manifestSendToFirstGetMs: range(
              samples.map(({ server }) => server.manifestSendToFirstGetMs)
            ),
            peakInFlight: range(samples.map(({ server }) => server.peak)),
            queryToFirstGetMs: range(
              samples.map(({ server }) => server.queryToFirstGetMs)
            ),
            queryToLastSendMs: range(
              samples.map(({ server }) => server.queryToLastSendMs)
            ),
          },
        },
      ];
    })
  );

  const modes = {
    effectDefault: drivers.effectDefault,
    effectFour: drivers.effectFour,
    indexedEffect,
    ipcDefault: drivers.ipcDefault,
    ipcFour: drivers.ipcFour,
  };

  const timings = {};

  for (const [name, consume] of Object.entries(modes)) {
    const samples = [];

    for (let index = 0; index < 6; index += 1) {
      // oxlint-disable-next-line no-await-in-loop -- Capture diagnostic timing separately from the benchmark.
      samples.push(await profileFetch(consume));
    }

    timings[name] = {
      ranges: {
        finalRow: range(samples.map((sample) => sample.finalRowMs)),
        firstChunkBody: range(samples.map((sample) => sample.firstChunkBodyMs)),
        firstRow: range(samples.map((sample) => sample.firstRowMs)),
        lastChunkBody: range(samples.map((sample) => sample.lastChunkBodyMs)),
        manifestBodyAfterSubmit: range(
          samples.map(({ manifest }) => manifest.bodyMs - manifest.requestMs)
        ),
        manifestHeadersAfterSubmit: range(
          samples.map(({ manifest }) => manifest.headersMs - manifest.requestMs)
        ),
      },
      samples,
    };
  }

  const projection = await profileRows();

  console.log(
    JSON.stringify(
      {
        diagnostics: {
          methodology:
            "Run after throughput samples. Manifest body completion is the end of Fetch arrayBuffer(), before JSON parsing. Chunk body marks observe stream EOF after Fetch content decoding. Chunk and row marks are cumulative from consumer start; manifest headers/body ranges subtract POST submission. The fixture correlates client chunk paths with their manifest using a run identifier in each object URL. Client and server clocks are independent. Stream observers and per-row marks affect the diagnostic runs. Projection and sink use the same real Arrow results and named output, measured separately after two warmups. These measurements are independent and nonadditive.",
          projection,
          timings,
        },
        expected,
        methodology:
          "Synthetic local Snowflake query manifests and four independent PyArrow IPC object bodies (two physical record batches each, alternating gzip and plain). All modes consume the same fixture through real HTTP. The public Effect IPC stream opens each object's bytes in Apache Arrow JS. It and direct native ADBC pass their batches through one shared projection function. Effect named SQL stream modes produce the same records directly. Timing includes reading, named projection, and the common hash/RSS sink. The connector is measured with default sequential downloads and with streamChunkConcurrency=4. Native ADBC is measured at its default and with the statement option adbc.snowflake.rpc.prefetch_concurrency=4. This option limits native prefetch workers after its first stream is opened. Twelve counterbalanced blocks and one untimed warmup per mode.",
        network: referenceNetwork,
        pairs,
        serverMethodology:
          "Server timestamps are relative to receipt of the query POST. Each storage GET adds the configured delay before response headers. Handler arrival, send start and socket write completion are recorded per object; write completion does not imply client receipt. In-flight tracks concurrent storage handlers, including their simulated delay, on the threaded fixture. Server snapshots are read only after the measured client operation. Each latency run uses one loopback server for all measured modes.",
        storageLatencyMs,
        summary,
      },
      null,
      2
    )
  );
} finally {
  try {
    await Promise.all([effectDefault.dispose(), effectFour.dispose()]);
    await connection.close();
    await database.close();
  } finally {
    globalThis.fetch = hostFetch;
  }
}
