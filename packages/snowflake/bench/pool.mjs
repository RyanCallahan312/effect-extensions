import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { arch, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { Context, Effect, Layer, ManagedRuntime, Pool, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import { poolLayerWithHttpClient } from "../dist/session-sql.js";

const rowsPerQuery = 250;
const queriesPerBatch = 8;
const host = `127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
const origin = `http://${host}`;
const hostFetch = globalThis.fetch;

let connectorTraces;

const localFetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://emulator.snowflakecomputing.com");

  const target = origin + url.pathname + url.search;

  if (
    connectorTraces === undefined ||
    url.pathname !== "/queries/v1/query-request"
  ) {
    return hostFetch(target, init);
  }

  assert.ok(init.body instanceof Uint8Array);
  const { sqlText } = JSON.parse(new TextDecoder().decode(init.body));
  const trace = connectorTraces.get(sqlText);
  assert.ok(trace);
  assert.equal(trace.requestMs, undefined);
  trace.requestId = url.searchParams.get("requestId");
  trace.requestMs = performance.now() - trace.submittedAt;
  const response = await hostFetch(target, init);
  trace.headersMs = performance.now() - trace.submittedAt;
  const arrayBuffer = response.arrayBuffer.bind(response);
  response.arrayBuffer = async () => {
    const bytes = await arrayBuffer();
    trace.bodyMs = performance.now() - trace.submittedAt;

    return bytes;
  };

  return response;
};

const metrics = async (query = "") => {
  const response = await hostFetch(`${origin}/__bench/metrics${query}`);
  assert.ok(response.ok);

  return response.json();
};

const expected = Array.from({ length: queriesPerBatch }, (_value, i) => {
  const first = i * 1000 + 1;
  const last = first + rowsPerQuery - 1;
  const hash = createHash("sha256");

  for (let n = first; n <= last; n += 1) {
    const id = String(n);
    const payload = createHash("sha256").update(id).digest("hex");
    hash.update(`${id}:${payload}\n`);
  }

  return {
    first,
    sha256: hash.digest("hex"),
    sql: `SELECT ID, PAYLOAD FROM BENCH_ROWS WHERE N BETWEEN ${first} AND ${last} ORDER BY N`,
  };
});

const verifyRows = ({ first, sha256 }, rows) => {
  assert.equal(rows.length, rowsPerQuery);
  assert.deepEqual(Object.keys(rows[0]).toSorted(), ["ID", "PAYLOAD"]);
  const hash = createHash("sha256");

  for (let i = 0; i < rows.length; i += 1) {
    const row = rows[i];
    assert.equal(row.ID, String(first + i));
    hash.update(`${row.ID}:${row.PAYLOAD}\n`);
  }

  assert.equal(hash.digest("hex"), sha256);
};

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { AdbcDatabase } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const db = new AdbcDatabase({
  databaseOptions: {
    uri: `fake:fake@${host}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const mark = (trace, field) => {
  if (trace !== undefined) {
    trace[field] = performance.now() - trace.submittedAt;
  }
};

const readNative = async (connection, text, trace) => {
  const statement = await connection.createStatement();

  try {
    await statement.setSqlQuery(text);
    mark(trace, "executeMs");
    const reader = await statement.executeQuery();
    mark(trace, "readerMs");
    const rows = [];

    for await (const batch of reader) {
      const ids = batch.getChild("ID");
      const payload = batch.getChild("PAYLOAD");

      for (let row = 0; row < batch.numRows; row += 1) {
        rows.push({ ID: ids.get(row), PAYLOAD: payload.get(row) });
      }
    }

    mark(trace, "rowsMs");

    return rows;
  } finally {
    await statement.close();
    mark(trace, "closedMs");
  }
};

const Native = Context.Service("bench/NativePool");
const cleanup = (close) => Effect.promise(close);

const openNative = (size) => {
  const runtime = ManagedRuntime.make(
    Layer.effect(
      Native,
      Pool.make({
        acquire: Effect.acquireRelease(
          Effect.tryPromise(() => db.connect()),
          (conn) => cleanup(() => conn.close())
        ),
        size,
      })
    )
  );

  return {
    close: () => runtime.dispose(),
    query: (text, trace) =>
      runtime.runPromise(
        Native.use((pool) =>
          Effect.scoped(
            Effect.gen(function* executeNative() {
              const connection = yield* Pool.get(pool);
              mark(trace, "acquiredMs");

              return yield* Effect.tryPromise(() =>
                readNative(connection, text, trace)
              );
            })
          )
        )
      ),
  };
};

const http = FetchHttpClient.layer.pipe(
  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, localFetch))
);

const openConnector = (size) => {
  const runtime = ManagedRuntime.make(
    poolLayerWithHttpClient(
      {
        account: "emulator",
        database: "BENCH_DB",
        schema: "PUBLIC",
        token: Redacted.make("fake"),
        username: "fake",
      },
      { maxConnections: size, minConnections: size }
    ).pipe(Layer.provide(http))
  );

  return {
    close: () => runtime.dispose(),
    query: (text) =>
      runtime.runPromise(SqlClient.use((sql) => sql.unsafe(text))),
  };
};

const run = async (client, size, { warming = false, traceKind } = {}) => {
  const before = await metrics(
    traceKind === undefined ? "?resetPoolPeak=1" : "?tracePool=1"
  );

  if (traceKind === "connector") {
    connectorTraces = new Map();
  }

  const start = performance.now();

  const responses = await Promise.all(
    expected.map(async (query) => {
      const queryStart = performance.now();

      const trace =
        traceKind === undefined
          ? undefined
          : {
              dispatchMs: queryStart - start,
              submittedAt: queryStart,
            };

      if (connectorTraces !== undefined) {
        connectorTraces.set(query.sql, trace);
      }

      const rows = await client.query(query.sql, trace);
      const latencyMs = performance.now() - queryStart;
      const result = { firstRowId: query.first, latencyMs, rows: rows.length };

      if (trace !== undefined) {
        result.trace = trace;
        delete trace.submittedAt;
      }

      return { query, result, rows };
    })
  );

  const wallMs = performance.now() - start;

  const queries = responses.map(({ query, result, rows }) => {
    verifyRows(query, rows);

    return result;
  });

  const after = await metrics(
    traceKind === undefined ? "" : "?stopPoolTrace=1"
  );

  connectorTraces = undefined;
  const sqlRequests = after.queryRequests - before.queryRequests;
  const allHttpRequests = after.requests - before.requests;
  const loginRequests = after.loginRequests - before.loginRequests;
  assert.equal(sqlRequests, queriesPerBatch);
  assert.equal(loginRequests, warming ? size : 0);
  const additionalHttpRequests = allHttpRequests - sqlRequests - loginRequests;
  assert.ok(additionalHttpRequests >= 0);

  if (!warming) {
    assert.equal(
      additionalHttpRequests,
      0,
      "no extra HTTP requests after warmup"
    );
  }

  assert.ok(after.peakQueries >= 1 && after.peakQueries <= size);

  const result = {
    additionalHttpRequests,
    allHttpRequests,
    loginRequests,
    peakInFlightServerHandlers: after.peakQueries,
    queries,
    responseBytes: after.bytes - before.bytes,
    serverHandlerMs: after.handlerMs - before.handlerMs,
    sqlRequests,
    wallMs,
  };

  if (traceKind !== undefined) {
    assert.equal(after.poolTrace.length, queriesPerBatch);
    result.serverQueryHandlerMs = after.poolTrace.map(
      (entry) => entry.handlerMs
    );

    if (traceKind === "connector") {
      const handlers = new Map(
        after.poolTrace.map(({ requestId, handlerMs }) => [
          requestId,
          handlerMs,
        ])
      );

      for (const { latencyMs, trace } of queries) {
        assert.ok(
          trace.requestMs <= trace.headersMs &&
            trace.headersMs <= trace.bodyMs &&
            trace.bodyMs <= latencyMs
        );
        trace.serverHandlerMs = handlers.get(trace.requestId);
        assert.ok(trace.serverHandlerMs > 0);
        delete trace.requestId;
      }
    }
  }

  return result;
};

const describe = (samples) => {
  const sorted = samples.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);

  return {
    max: sorted.at(-1),
    median:
      sorted.length % 2
        ? sorted[middle]
        : (sorted[middle - 1] + sorted[middle]) / 2,
    min: sorted[0],
    p95: sorted[Math.ceil(sorted.length * 0.95) - 1],
  };
};

const connectorPhases = ({ latencyMs, trace }) => ({
  admissionToRequestMs: trace.requestMs,
  bodyToResultMs: latencyMs - trace.bodyMs,
  headersToBodyMs: trace.bodyMs - trace.headersMs,
  requestToHeadersMs: trace.headersMs - trace.requestMs,
  serverHandlerMs: trace.serverHandlerMs,
});

const nativePhases = ({ latencyMs, trace }) => {
  const { acquiredMs, closedMs, executeMs, readerMs, rowsMs } = trace;
  assert.ok(
    acquiredMs <= executeMs && executeMs <= readerMs && readerMs <= rowsMs
  );
  assert.ok(rowsMs <= closedMs && closedMs <= latencyMs);

  return {
    admissionToLeaseMs: acquiredMs,
    closeToResultMs: latencyMs - closedMs,
    executeToReaderMs: readerMs - executeMs,
    leaseToExecuteMs: executeMs - acquiredMs,
    readerToRowsMs: rowsMs - readerMs,
    rowsToCloseMs: closedMs - rowsMs,
  };
};

const summarizeTrace = (samples, project) => {
  const phases = samples.flatMap(({ queries }) => queries.map(project));

  return Object.fromEntries(
    Object.keys(phases[0]).map((name) => [
      name,
      describe(phases.map((sample) => sample[name])),
    ])
  );
};

const orders = [
  [0, 1, 3, 2],
  [1, 2, 0, 3],
  [2, 3, 1, 0],
  [3, 0, 2, 1],
];

const modes = [
  {
    client: openConnector(1),
    name: "connector1",
    size: 1,
    traceKind: "connector",
  },
  {
    client: openConnector(4),
    name: "connector4",
    size: 4,
    traceKind: "connector",
  },
  { client: openNative(1), name: "nativeAdbc1", size: 1, traceKind: "native" },
  { client: openNative(4), name: "nativeAdbc4", size: 4, traceKind: "native" },
];

try {
  const warmups = {};

  for (const mode of modes) {
    // oxlint-disable-next-line no-await-in-loop -- Establish every session before timed batches.
    warmups[mode.name] = await run(mode.client, mode.size, { warming: true });
  }

  const blocks = [];

  for (const order of [...orders, ...orders.toReversed()]) {
    const samples = [];

    for (const index of order) {
      const { client, name, size } = modes[index];
      // oxlint-disable-next-line no-await-in-loop -- Do not overlap competing pool batches.
      samples.push({ name, ...(await run(client, size)) });
    }

    blocks.push(samples);
  }

  const results = Object.fromEntries(
    modes.map(({ name, size }) => {
      const samples = blocks.flat().filter((sample) => sample.name === name);

      return [
        name,
        {
          batchWallMs: describe(samples.map((sample) => sample.wallMs)),
          connections: size,
          peakInFlightServerHandlers: describe(
            samples.map((sample) => sample.peakInFlightServerHandlers)
          ),
          queryLatencyMs: describe(
            samples.flatMap((sample) =>
              sample.queries.map((query) => query.latencyMs)
            )
          ),
          responseBytes: describe(
            samples.map((sample) => sample.responseBytes)
          ),
          serverHandlerMs: describe(
            samples.map((sample) => sample.serverHandlerMs)
          ),
          sqlRequests: describe(samples.map((sample) => sample.sqlRequests)),
        },
      ];
    })
  );

  const traceBlocks = [];

  for (const order of orders) {
    const samples = [];

    for (const index of order) {
      const { client, name, size, traceKind } = modes[index];
      // oxlint-disable-next-line no-await-in-loop -- Trace each pool separately from throughput.
      samples.push({ name, ...(await run(client, size, { traceKind })) });
    }

    traceBlocks.push(samples);
  }

  const diagnostics = Object.fromEntries(
    modes.map(({ name, traceKind }) => {
      const samples = traceBlocks
        .flat()
        .filter((sample) => sample.name === name);

      return [
        name,
        {
          phases: summarizeTrace(
            samples,
            traceKind === "connector" ? connectorPhases : nativePhases
          ),
          serverQueryHandlerMs: describe(
            samples.flatMap((sample) => sample.serverQueryHandlerMs)
          ),
        },
      ];
    })
  );

  console.log(
    JSON.stringify(
      {
        blocks,
        diagnostics: {
          methodology:
            "Four counterbalanced traced batches per mode after throughput. Time starts at each query's submission to the client, before it waits for a lease. Connector request arrival at Fetch includes compilation/session work before HTTP and diagnostic SQL-body lookup. Headers and body completion use native Fetch and the consumed arrayBuffer before JSON/IPC parsing. Body-to-result includes materialization and lease release. Native ADBC exposes acquire/setup/execute-to-reader/pull-and-project/close boundaries; the execute and pull phases can include network and server work. Server wall ends at response emission, overlaps client timings, and is correlated by request only for the connector. Per-query phases overlap across queries; aggregate medians neither add to batch wall nor isolate CPU.",
          results: diagnostics,
          traceBlocks,
        },
        expected,
        methodology:
          "Eight concurrent independent SELECTs use the public generic Effect SqlClient connector pool or a fixed-size Effect pool of direct native ADBC connections. Both fully materialize the same 250 ordered text records per query and verify against independent checksums after timing. Each fixed-size pool logs in exactly once per connection during warmup. Eight counterbalanced blocks per mode, no mode overlap. Query latency includes connection wait and named row materialization. Checksums and metrics calls are outside batch timing. Fakesnow handler counts measure overlapping HTTP handlers, not independent execution of DuckDB query work. This is local emulator throughput.",
        queriesPerBatch,
        results,
        rowsPerQuery,
        runtime: {
          arch,
          node: version,
          platform,
          ...JSON.parse(process.env.BENCH_PACKAGE_VERSIONS),
        },
        warmups,
      },
      null,
      2
    )
  );
} finally {
  await Promise.all(modes.map(({ client }) => client.close()));
  await db.close();
}
