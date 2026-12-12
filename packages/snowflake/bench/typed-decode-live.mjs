import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { cpus } from "node:os";
import path from "node:path";
import { arch, cpuUsage, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import {
  Effect,
  Layer,
  ManagedRuntime,
  Predicate,
  Redacted,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";

import { SnowflakeTypes } from "../../effect-snowflake/dist/index.js";
import { ConnectorSession, layerWithHttpClient } from "../dist/session.js";
import { collectColumn, verifyProjection } from "./column-projection.mjs";
import { profileIntervals } from "./interval-profile.mjs";
import { profileJsonChunks } from "./json-chunks-profile.mjs";
import { verify } from "./typed-decode-fixture.mjs";
import { profileTypedResult } from "./typed-result-profile.mjs";
import { decimal128Reader } from "./typed.mjs";

const fixture = JSON.parse(
  await readFile(path.resolve(process.argv[2], "manifest.json"), "utf-8")
);

const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const vectorReplay = process.env.BENCH_VECTORS === "1";
const intervalReplay = process.env.BENCH_INTERVALS === "1";
const uuidReplay = process.env.BENCH_UUIDS === "1";
const externalJson = process.env.BENCH_JSON_CHUNKS === "1";
const positional = process.env.BENCH_POSITIONAL === "1";
const storedResult = process.env.BENCH_STORED_RESULT === "1";

const columnProjection = JSON.parse(
  process.env.BENCH_COLUMN_PROJECTION ?? "null"
);

const executedArrow =
  !vectorReplay && !intervalReplay && !uuidReplay && !externalJson;

const liveMixedProfile = executedArrow && !columnProjection;
const packageVersions = JSON.parse(process.env.BENCH_PACKAGE_VERSIONS);
const baselinePath = process.env.BENCH_BASELINE_DIST;

const baselineModule = baselinePath
  ? await import(pathToFileURL(path.join(baselinePath, "session.js")).href)
  : undefined;

const measuredModules = [
  "session.js",
  "values.js",
  ...(intervalReplay || executedArrow
    ? ["internal/arrow.js", "internal/arrow-types.js"]
    : []),
  ...(executedArrow ? ["internal/session-transport.js"] : []),
];

const digestBuild = async (moduleDirectory) =>
  Object.fromEntries(
    await Promise.all(
      measuredModules.map(async (file) => [
        file,
        createHash("sha256")
          .update(await readFile(new URL(file, moduleDirectory)))
          .digest("hex"),
      ])
    )
  );

const digestJavaScriptTree = async (directory) => {
  const files = await readdir(directory, { recursive: true });

  const entries = await Promise.all(
    files
      .filter((name) => name.endsWith(".js"))
      .toSorted()
      .map(async (name) => [
        name.split(path.sep).join("/"),
        createHash("sha256")
          .update(await readFile(path.join(directory, name)))
          .digest("hex"),
      ])
  );

  return {
    files: Object.fromEntries(entries),
    treeSha256: createHash("sha256")
      .update(JSON.stringify(entries))
      .digest("hex"),
  };
};

const controlOrigin = externalJson
  ? `https://127.0.0.1:${port}`
  : "https://varied.snowflakecomputing.com";

const work = fixture.workloads
  .filter((entry) => !columnProjection || entry.name === "mixed")
  .map((entry) => {
    const names = entry.rowtype.map(({ name }) => name);
    assert.ok(
      names.every((name) =>
        [
          "ID",
          "AMOUNT",
          "BYTES",
          "NOTE",
          "EMBEDDING",
          "MONTHS",
          "NANOS",
          "WIDE_NANOS",
          "UUID_VALUE",
        ].includes(name)
      )
    );

    return {
      ...entry,
      ...(columnProjection && {
        columnProjection: {
          ...columnProjection,
          ordinals: columnProjection.names.map((name) => {
            const ordinal = names.indexOf(name);
            assert.ok(ordinal !== -1);

            return ordinal;
          }),
        },
      }),
      names,
      query:
        entry.query ??
        `SELECT ${names.join(", ")} FROM BENCH_VARIED ORDER BY N`,
    };
  });

let trace;

const localFetch = async (input, init) => {
  const url = new URL(input);
  const current = trace;

  const storage =
    externalJson && url.pathname.startsWith("/__bench/json-chunks/");

  assert.equal(url.origin, storage ? origin : controlOrigin);

  if (current !== undefined && storage) {
    const mark = { start: performance.now() };
    current.objects.push(mark);
    const response = await fetch(url, init);
    assert.ok(response.body);

    const body = response.body.pipeThrough(
      new TransformStream({
        flush() {
          mark.end = performance.now();
        },
      })
    );

    Object.defineProperty(response, "body", { value: body });

    return response;
  }

  const sqlSubmit = url.pathname === "/queries/v1/query-request";
  const resultGet = storedResult && url.pathname.endsWith("/result");

  if (current === undefined || !(sqlSubmit || resultGet)) {
    return fetch(origin + url.pathname + url.search, init);
  }

  if (storedResult) {
    current.routes.push([init.method, url.pathname]);
  }

  current.requestAt = performance.now();
  const response = await fetch(origin + url.pathname + url.search, init);
  current.headersAt = performance.now();
  const read = response.arrayBuffer.bind(response);
  response.arrayBuffer = async () => {
    const bytes = await read();
    current.bodyAt = performance.now();
    current.capture?.(bytes);

    return bytes;
  };

  return response;
};

const http = FetchHttpClient.layer.pipe(
  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, localFetch))
);

const runtimeFor = (makeLayer, binaryMode) =>
  ManagedRuntime.make(
    makeLayer({
      account: "varied",
      ...(binaryMode && { binaryMode }),
      database: "BENCH_DB",
      ...(externalJson && { host: `127.0.0.1:${port}`, resultFormat: "json" }),
      schema: "PUBLIC",
      token: Redacted.make("fixture"),
      username: "fixture",
    }).pipe(Layer.provide(http))
  );

const effect = runtimeFor(layerWithHttpClient);
const effectView = executedArrow && runtimeFor(layerWithHttpClient, "view");

const baseline =
  baselineModule && runtimeFor(baselineModule.layerWithHttpClient);

const baselineView =
  executedArrow &&
  baselineModule &&
  runtimeFor(baselineModule.layerWithHttpClient, "view");

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { AdbcDatabase, InfoCode } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const db = new AdbcDatabase({
  databaseOptions: {
    uri: `fake:fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const connection = await db.connect();

const semver = /^v?\d+\.\d+\.\d+(?:-[\da-z.-]+)?(?:\+[\da-z.-]+)?$/iu;

const readDriverInfo = async () => {
  const requestedVersion = packageVersions.adbcNativeVersion;

  const table = await connection
    .getInfo([InfoCode.DriverName, InfoCode.DriverVersion])
    .catch(() => {
      /* Some development drivers omit optional ADBC metadata. */
    });

  const entries = new Map(
    table?.toArray().map(({ info_name, info_value }) => [info_name, info_value])
  );

  const name = entries.get(InfoCode.DriverName);
  const reportedVersion = entries.get(InfoCode.DriverVersion);

  const versionVerified =
    Predicate.isString(reportedVersion) && semver.test(reportedVersion);

  if (versionVerified) {
    assert.equal(
      reportedVersion.replace(/^v/u, ""),
      requestedVersion.trim().replace(/^v/u, ""),
      "Native ADBC driver version does not match the requested version"
    );
  }

  return {
    name: Predicate.isString(name) ? name : null,
    reportedVersion: Predicate.isString(reportedVersion)
      ? reportedVersion
      : null,
    requestedVersion,
    versionVerified,
  };
};

let nativeDriverInfo;

const vectorReader = (vector, workload) => {
  const width = workload.dimension;
  assert.equal(vector.type.listSize, width);
  const values = vector.getChildAt(0).toArray();
  assert.equal(values.length, vector.length * width);
  assert.ok(
    workload.elementType === "int32"
      ? values instanceof Int32Array
      : values instanceof Float32Array
  );

  return (row) => {
    if (!vector.isValid(row)) {
      return null;
    }

    const start = row * width;
    const numbers = [];

    for (let index = 0; index < width; index += 1) {
      numbers.push(values[start + index]);
    }

    return numbers;
  };
};

const intervalInt64Reader = (vector) => {
  assert.ok(vector.type.isSigned && vector.type.bitWidth === 64);
  const [data] = vector.data;

  if (vector.data.length !== 1 || !(data.values instanceof BigInt64Array)) {
    return (index) => vector.get(index)?.toString() ?? null;
  }

  // Arrow slices the values view but retains the offset into the validity bitmap.
  const { nullBitmap, nullCount, offset, values } = data;

  if (nullCount === 0) {
    return (index) => values[index].toString();
  }

  return (index) => {
    const bit = offset + index;

    // oxlint-disable-next-line no-bitwise -- Arrow stores one validity bit per row.
    return (nullBitmap[bit >> 3] & (1 << (bit & 7))) === 0
      ? null
      : values[index].toString();
  };
};

let nativeUuidRepresentation;

const uuidReader = (vector, field) => {
  const arrowType = String(vector.type);
  const extensionName = field.metadata.get("ARROW:extension:name") ?? null;

  if (nativeUuidRepresentation === undefined) {
    nativeUuidRepresentation = { arrowType, extensionName };
  }

  if (vector.type.byteWidth === undefined) {
    assert.match(arrowType, /^Utf8$/u);
    assert.notEqual(
      nativeDriverInfo.reportedVersion?.replace(/^v/u, ""),
      "1.16.0"
    );

    return (index) => vector.get(index);
  }

  assert.equal(vector.type.byteWidth, 16);
  assert.equal(extensionName, "arrow.uuid");
  const [data] = vector.data;
  assert.ok(
    vector.data.length === 1 &&
      data.values instanceof Uint8Array &&
      data.stride === 16
  );

  const bytes = Buffer.from(
    data.values.buffer,
    data.values.byteOffset,
    data.values.byteLength
  );

  return (index) => {
    if (!vector.isValid(index)) {
      return null;
    }

    const start = index * 16;
    const hex = bytes.toString("hex", start, start + 16);

    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  };
};

const nativeCellReader = (vector, name, ownBytes) => {
  if (name === "BYTES" && ownBytes) {
    return (index) => {
      const value = vector.get(index);

      return value === null ? null : new Uint8Array(value);
    };
  }

  if (name !== "AMOUNT") {
    return (index) => vector.get(index);
  }

  assert.equal(vector.type.scale, 4);
  const read = decimal128Reader(vector, true);

  return (index) => {
    const value = read(index);

    return value === null ? null : SnowflakeTypes.formatDecimal(value, 4);
  };
};

const nativeBatch = (batch, workload, rows, ownBytes) => {
  assert.deepEqual(
    batch.schema.fields.map(({ name }) => name),
    workload.names
  );

  const readers = workload.names.map((name) => {
    const vector = batch.getChild(name);
    assert.ok(vector);

    if (name === "EMBEDDING") {
      return vectorReader(vector, workload);
    }

    if (name === "UUID_VALUE") {
      return uuidReader(vector, batch.schema.fields[1]);
    }

    if (name === "MONTHS" || name === "NANOS") {
      return intervalInt64Reader(vector);
    }

    if (name === "WIDE_NANOS") {
      assert.equal(vector.type.scale, 0);
      const read = decimal128Reader(vector, true);

      return (index) => read(index)?.toString() ?? null;
    }

    return nativeCellReader(vector, name, ownBytes);
  });

  if (positional) {
    for (let row = 0; row < batch.numRows; row += 1) {
      // oxlint-disable-next-line unicorn/no-new-array -- Match the driver's fixed-width positional allocation.
      const record = new Array(readers.length);

      for (let column = 0; column < readers.length; column += 1) {
        record[column] = readers[column](row);
      }

      rows.push(record);
    }

    return;
  }

  for (let row = 0; row < batch.numRows; row += 1) {
    const record = {};

    for (let column = 0; column < readers.length; column += 1) {
      record[workload.names[column]] = readers[column](row);
    }

    rows.push(record);
  }
};

const projectNativeColumns = (batch, workload, ownBytes) => {
  assert.deepEqual(
    batch.schema.fields.map(({ name }) => name),
    workload.names
  );

  return workload.columnProjection.ordinals.map((column) => {
    const source = batch.getChildAt(column);
    assert.ok(source);

    return collectColumn(
      batch.numRows,
      nativeCellReader(source, workload.names[column], ownBytes)
    );
  });
};

const native = async (workload, phases, ownBytes = false) => {
  const start = performance.now();
  const statement = await connection.createStatement();

  try {
    await statement.setSqlQuery(workload.query);
    const execute = performance.now();
    phases.setupMs = execute - start;
    const reader = await statement.executeQuery();
    const ready = performance.now();
    phases.executeToReaderMs = ready - execute;
    const rows = [];
    let extractionMs = 0;

    for await (const batch of reader) {
      if (columnProjection) {
        const extract = performance.now();
        rows.push(projectNativeColumns(batch, workload, ownBytes));
        extractionMs += performance.now() - extract;
      } else {
        nativeBatch(batch, workload, rows, ownBytes);
      }
    }

    if (columnProjection) {
      phases.readerToColumnsMs = performance.now() - ready;
      phases.columnExtractionMs = extractionMs;
    } else {
      phases[positional ? "readerToPositionalRowsMs" : "readerToNamedRowsMs"] =
        performance.now() - ready;
    }

    return rows;
  } finally {
    const close = performance.now();
    await statement.close();
    phases.closeMs = performance.now() - close;
  }
};

const extractConnectorColumns = (batch, workload, indexed) =>
  workload.columnProjection.ordinals.map((column) => {
    if (indexed) {
      return collectColumn(batch.numRows, (row) => batch.get(row, column));
    }

    assert.ok(
      batch.getColumn,
      "benchmark requires a built-in physical Arrow batch"
    );

    return batch.getColumn(column);
  });

const collectConnectorColumns = (session, workload, phases, indexed) => {
  const batches = [];
  let extractionMs = 0;

  return Stream.runForEach(
    session.streamArrowBatches(workload.query),
    (batch) =>
      Effect.sync(() => {
        const extract = performance.now();
        assert.deepEqual(batch.names, workload.names);
        batches.push(extractConnectorColumns(batch, workload, indexed));
        extractionMs += performance.now() - extract;
      })
  ).pipe(
    Effect.map(() => {
      phases.columnExtractionMs = extractionMs;

      return batches;
    })
  );
};

const storedIds = new Map();

const connector = async (
  runtime,
  service,
  workload,
  phases,
  capture,
  indexed = false,
  restore = false
) => {
  const start = performance.now();
  const queryId = restore ? storedIds.get(runtime) : undefined;
  const current = { capture, objects: [], routes: [] };
  trace = current;

  try {
    const rows = await runtime.runPromise(
      service.use((session) => {
        if (storedResult) {
          const result = restore
            ? session.getResultsFromQueryId(queryId)
            : session.execute(workload.query);

          return result.pipe(
            Effect.map((arrow) => {
              assert.equal(arrow.format, "arrow");
              assert.deepEqual(arrow.names, workload.names);

              if (restore) {
                assert.equal(arrow.queryId, queryId);
              }

              const extract = performance.now();

              const batches = arrow.batches.map((batch) =>
                extractConnectorColumns(batch, workload, false)
              );

              phases.columnExtractionMs = performance.now() - extract;

              return batches;
            })
          );
        }

        if (columnProjection) {
          return collectConnectorColumns(session, workload, phases, indexed);
        }

        return positional
          ? session.queryValues(workload.query)
          : session.query(workload.query);
      }),
      { signal: AbortSignal.timeout(30_000) }
    );

    const complete = performance.now();

    if (storedResult) {
      assert.deepEqual(
        current.routes,
        restore
          ? [["GET", `/queries/${queryId}/result`]]
          : [["POST", "/queries/v1/query-request"]]
      );
    }

    assert.ok(
      current.requestAt <= current.headersAt &&
        current.headersAt <= current.bodyAt &&
        current.bodyAt <= complete
    );
    phases.admissionToFetchMs = current.requestAt - start;
    phases.fetchToHeadersMs = current.headersAt - current.requestAt;
    phases.headersToBodyMs = current.bodyAt - current.headersAt;

    if (externalJson) {
      assert.equal(current.objects.length, workload.remoteChunks);

      const firstGet = Math.min(
        ...current.objects.map((request) => request.start)
      );

      const lastBody = Math.max(
        ...current.objects.map((request) => request.end)
      );

      assert.ok(
        current.bodyAt <= firstGet &&
          firstGet <= lastBody &&
          lastBody <= complete
      );
      phases.manifestBodyToFirstGetMs = firstGet - current.bodyAt;
      phases.firstGetToLastObjectBodyMs = lastBody - firstGet;
      phases.lastObjectBodyToNamedRowsMs = complete - lastBody;
    } else if (columnProjection) {
      phases.bodyToColumnsMs = complete - current.bodyAt;
    } else {
      phases[positional ? "bodyToPositionalRowsMs" : "bodyToNamedRowsMs"] =
        complete - current.bodyAt;
    }

    return rows;
  } finally {
    trace = undefined;
  }
};

const drivers = {
  connector: (workload, phases) =>
    connector(effect, ConnectorSession, workload, phases),
  ...(baseline && {
    connectorBaseline: (workload, phases) =>
      connector(baseline, baselineModule.ConnectorSession, workload, phases),
  }),
  ...(baselineView && {
    connectorBaselineView: (workload, phases) =>
      connector(
        baselineView,
        baselineModule.ConnectorSession,
        workload,
        phases
      ),
  }),
  ...(effectView && {
    connectorView: (workload, phases) =>
      connector(effectView, ConnectorSession, workload, phases),
  }),
  ...(columnProjection &&
    !storedResult && {
      connectorIndexed: (workload, phases) =>
        connector(effect, ConnectorSession, workload, phases, undefined, true),
      connectorIndexedView: (workload, phases) =>
        connector(
          effectView,
          ConnectorSession,
          workload,
          phases,
          undefined,
          true
        ),
    }),
  ...(storedResult && {
    connectorStored: (workload, phases) =>
      connector(
        effect,
        ConnectorSession,
        workload,
        phases,
        undefined,
        false,
        true
      ),
    connectorStoredView: (workload, phases) =>
      connector(
        effectView,
        ConnectorSession,
        workload,
        phases,
        undefined,
        false,
        true
      ),
  }),
  nativeAdbc: native,
  nativeAdbcOwned: (workload, phases) => native(workload, phases, true),
};

const verifyOwned = (rows, binaryColumn) => {
  const views = rows
    .map((row) => row[binaryColumn])
    .filter((bytes) => bytes !== null);

  assert.equal(new Set(views.map((view) => view.buffer)).size, views.length);
};

const verifyBorrowed = (rows, binaryColumn) => {
  const buffers = new Set();
  let nonemptyCells = 0;

  for (const row of rows) {
    const BYTES = row[binaryColumn];

    if (BYTES === null) {
      continue;
    }

    assert.ok(BYTES.byteOffset + BYTES.byteLength <= BYTES.buffer.byteLength);

    if (BYTES.byteLength > 0) {
      nonemptyCells += 1;
      buffers.add(BYTES.buffer);
    }
  }

  assert.ok(
    buffers.size < nonemptyCells,
    "expected shared backing among nonempty BINARY cells"
  );

  return { distinctBackings: buffers.size, nonemptyCells };
};

const metrics = async () => {
  const response = await fetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const storedDriverNames = new Set(["connectorStored", "connectorStoredView"]);

const sample = async (name, workload, warming = false) => {
  const before = await metrics();
  const phases = {};
  globalThis.gc();
  const cpu = cpuUsage();
  const start = performance.now();
  const rows = await drivers[name](workload, phases);
  const wallMs = performance.now() - start;
  const { user, system } = cpuUsage(cpu);
  const after = await metrics();

  let binarySharing;

  if (columnProjection) {
    binarySharing = verifyProjection(
      rows,
      workload,
      name === "nativeAdbc" || name.endsWith("View")
    );
  } else {
    verify(rows, workload, positional);

    if (workload.names.includes("BYTES")) {
      const binaryColumn = positional
        ? workload.names.indexOf("BYTES")
        : "BYTES";

      if (
        name === "connectorView" ||
        name === "connectorBaselineView" ||
        (executedArrow && name === "nativeAdbc")
      ) {
        binarySharing = verifyBorrowed(rows, binaryColumn);
      } else if (name !== "nativeAdbc") {
        verifyOwned(rows, binaryColumn);
      }
    }
  }

  const sqlRequests = after.queryRequests - before.queryRequests;
  const resultGetRequests = after.resultGetRequests - before.resultGetRequests;
  const allRequests = after.requests - before.requests;
  const restoring = storedDriverNames.has(name);

  if (storedResult) {
    assert.equal(resultGetRequests, Number(restoring));
  }

  assert.equal(sqlRequests, restoring ? 0 : 1);
  const replayed = after.replayedRequests - before.replayedRequests;
  const expectedRequests = 1 + (workload.remoteChunks ?? 0);
  const replay = vectorReplay || intervalReplay || uuidReplay || externalJson;
  assert.equal(replayed, replay ? expectedRequests : 0);
  const responseBytes = after.bytes - before.bytes;

  if (!warming) {
    assert.equal(allRequests, expectedRequests);

    if (replay) {
      assert.equal(responseBytes, workload.responseBytes);
    }
  }

  return {
    allRequests,
    binarySharing,
    clientCpuMs: (user + system) / 1000,
    name,
    phases,
    replayed,
    responseBytes,
    resultGetRequests,
    rowsPerSecond: (workload.rows * 1000) / wallMs,
    serverHandlerMs: after.handlerMs - before.handlerMs,
    sqlRequests,
    wallMs,
  };
};

const describeWorkload = () => {
  if (storedResult) {
    return "Each connector session executes the same ordered four-column SELECT before timing to establish an existing query ID. The two public connector paths use execute for fresh SQL or getResultsFromQueryId for a same-session stored result, then use identical physical getColumn extraction for AMOUNT and BYTES only. Direct native ADBC executes fresh SQL and projects the same columns. Owned bytes and borrowed views are checked separately. Fresh paths send one submit and stored reads send one result GET and zero submits, with real Fakesnow responses. Every sample verifies the independent ordered digest and ownership. Handler and client wall intervals overlap. Native execute-to-reader includes server and network time. No ADBC result-ID lookup is measured.";
  }

  if (columnProjection) {
    return "All six paths execute the same four-column ordered SELECT against the same live Fakesnow table. For each batch they make fresh JavaScript arrays only for AMOUNT and BYTES. Connector paths use the public streamArrowBatches with getColumn or a known-width indexed get loop. Native ADBC projects only the same Arrow columns and converts exact scale-4 decimals to the same string representation. Each driver has copy and view modes; ordered values, NULLs and binary ownership are verified outside timing against an independent Python fixture digest. Each path issues one query request. Twelve counterbalanced blocks follow warmup. Column extraction includes getters and array allocations and runs at batch boundaries; wall time includes transport and stream or reader work. Physical batch grouping can differ while total ordered values match.";
  }

  if (externalJson) {
    return "Both clients log into the same Fakesnow server. A prepared JSON manifest and four storage objects are served over loopback HTTP for the same ordered query. Two objects have HTTP gzip encoding. All modes read every row and produce the same named JavaScript values. Native ADBC is timed with ordinary binary views and separately owned byte arrays. Each sample checks the Python fixture digest, row order, exact request count and response bytes. Twelve counterbalanced blocks follow warmup. The Effect object-transfer interval includes concurrent decoding of earlier objects. The ADBC execute and reader intervals include native I/O and conversion. These elapsed intervals measure latency, not exclusive CPU time.";
  }

  if (vectorReplay) {
    return "Both drivers log into the same local Fakesnow server. A fixture serves identical precomputed PyArrow results for the vector SELECTs. Each timed request is checked for replay and exact response size. Both drivers fully materialize fresh JavaScript number arrays in named rows. ADBC reads contiguous typed children with the parent validity bitmap. Each sample's row order, numeric values and independent Python digest are checked after timing. Twelve counterbalanced blocks follow warmup. Server SQL execution is excluded.";
  }

  if (intervalReplay) {
    return "Both drivers log into the same local Fakesnow server and receive the same precomputed PyArrow result for an identical ordered query. Both materialize named rows with exact signed month and nanosecond count strings. Native ADBC reads contiguous Int64 data using Arrow's validity bitmap and converts scale-zero Decimal128 exactly. Each warmed sample verifies the independent Python digest, row order, one replayed request, and identical response bytes. Twelve counterbalanced blocks. The prepared response excludes server SQL execution.";
  }

  if (uuidReplay) {
    return "Both drivers log into the same Fakesnow server and execute identical SQL against one prepared response. The wire uses Snowflake's UUID discriminator: TEXT length zero with Arrow Utf8 and byteLength 16. Effect returns its source strings. Native ADBC either returns Utf8 directly or converts the wire data to the Arrow UUID extension; this benchmark formats any returned fixed-size binary UUID as canonical lowercase text to match the named JavaScript output. Each sample validates ordered rows and NULLs against an independent Python UUID digest and checks one replayed request and identical response bytes. Twelve balanced blocks follow warmup. The replay excludes SQL execution. Client phases overlap server and network time.";
  }

  const connectorBuilds = baseline
    ? "Candidate and baseline Effect builds use the same public method and equivalent session settings."
    : "The Effect build uses the public client.";

  const output = positional
    ? "Effect uses queryValues and native ADBC directly materializes arrays in SELECT order."
    : "Effect uses query and native ADBC materializes named rows.";

  return `A PyArrow fixture seeds one temporary Fakesnow table. Each projection executes identical ordered SQL. ${output} ${connectorBuilds} ADBC converts Decimal128 to exact scale-4 text. On binary projections both clients are timed with owned cells and with borrowed views. Every sample verifies shape, order, exact values and NULLs against independent fixture digests. Borrowed modes check byte bounds and shared backing among nonempty cells. Owned modes require independent backing for each non-null cell. Twelve counterbalanced blocks follow one warmup per mode and workload, with twenty blocks for five modes and GC before each timer. The emulator records request counts, response sizes and handler time. Handler time overlaps the client wall timings. ADBC execute-to-reader includes network and native decoding. Effect body-to-rows includes the response envelope, IPC and row materialization. The mixed clientProfile hashes and replays an actual response from an additional default candidate query. Workload IPC hashes identify the source PyArrow fixture.`;
};

const range = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const mid = sorted.length / 2;

  return {
    max: sorted.at(-1),
    median: (sorted[mid - 1] + sorted[mid]) / 2,
    min: sorted[0],
  };
};

try {
  nativeDriverInfo = await readDriverInfo();
  const reports = [];

  for (const workload of work) {
    const names = Object.keys(drivers).filter(
      (name) =>
        (name !== "nativeAdbcOwned" &&
          name !== "connectorView" &&
          name !== "connectorBaselineView") ||
        workload.names.includes("BYTES")
    );

    const warmups = [];

    if (storedResult) {
      for (const runtime of [effect, effectView]) {
        // oxlint-disable-next-line no-await-in-loop -- Seed the result cache in each already-opened physical session.
        const original = await runtime.runPromise(
          ConnectorSession.use((session) => session.execute(workload.query))
        );

        assert.equal(original.numRows, workload.rows);
        storedIds.set(runtime, original.queryId);
      }
    }

    for (const name of names) {
      // oxlint-disable-next-line no-await-in-loop -- Warm all eligible modes before paired samples.
      warmups.push(await sample(name, workload, true));
    }

    const blocks = [];

    const trialCount = names.length === 5 ? 20 : 12;

    for (let trial = 0; trial < trialCount; trial += 1) {
      const rotation = Math.floor(trial / 2) % names.length;
      const rotated = [...names.slice(rotation), ...names.slice(0, rotation)];
      let order = trial % 2 === 0 ? rotated : rotated.toReversed();

      if (names.length === 4) {
        order = [0, 1, 3, 2].map(
          (index) => names[(trial + index) % names.length]
        );
      }

      if (names.length === 5) {
        order = [0, 1, 4, 2, 3].map(
          (index) => names[(Math.floor(trial / 2) + index) % names.length]
        );

        if (trial % 2 !== 0) {
          order.reverse();
        }
      }

      if (names.length === 6) {
        order = [0, 1, 5, 2, 4, 3].map(
          (index) => names[(trial + index) % names.length]
        );
      }

      const pair = { order };

      for (const name of order) {
        // oxlint-disable-next-line no-await-in-loop -- Measure one statement at a time.
        pair[name] = await sample(name, workload);
      }

      blocks.push(pair);
    }

    const results = Object.fromEntries(
      names.map((name) => {
        const series = blocks.map((block) => block[name]);

        return [
          name,
          {
            clientCpuMs: range(series.map((entry) => entry.clientCpuMs)),
            phases: Object.fromEntries(
              Object.keys(series[0].phases).map((key) => [
                key,
                range(series.map((entry) => entry.phases[key])),
              ])
            ),
            responseBytes: range(series.map((entry) => entry.responseBytes)),
            ...(storedResult && {
              allRequests: range(series.map((entry) => entry.allRequests)),
              resultGetRequests: range(
                series.map((entry) => entry.resultGetRequests)
              ),
            }),
            rowsPerSecond: range(series.map((entry) => entry.rowsPerSecond)),
            serverHandlerMs: range(
              series.map((entry) => entry.serverHandlerMs)
            ),
            sqlRequests: range(series.map((entry) => entry.sqlRequests)),
            wallMs: range(series.map((entry) => entry.wallMs)),
          },
        ];
      })
    );

    reports.push({
      blocks,
      connectorMinusBaselineMs: baseline
        ? range(
            blocks.map(
              (pair) => pair.connector.wallMs - pair.connectorBaseline.wallMs
            )
          )
        : undefined,
      connectorMinusNativeMs: range(
        blocks.map((pair) => pair.connector.wallMs - pair.nativeAdbc.wallMs)
      ),
      connectorMinusNativeOwnedMs: workload.names.includes("BYTES")
        ? range(
            blocks.map(
              (pair) => pair.connector.wallMs - pair.nativeAdbcOwned.wallMs
            )
          )
        : undefined,
      connectorViewMinusBaselineViewMs: names.includes("connectorBaselineView")
        ? range(
            blocks.map(
              (pair) =>
                pair.connectorView.wallMs - pair.connectorBaselineView.wallMs
            )
          )
        : undefined,
      connectorViewMinusCopyMs: names.includes("connectorView")
        ? range(
            blocks.map(
              (pair) => pair.connectorView.wallMs - pair.connector.wallMs
            )
          )
        : undefined,
      connectorViewMinusNativeMs: names.includes("connectorView")
        ? range(
            blocks.map(
              (pair) => pair.connectorView.wallMs - pair.nativeAdbc.wallMs
            )
          )
        : undefined,
      nativeUuidRepresentation: uuidReplay
        ? nativeUuidRepresentation
        : undefined,
      pairedColumnProjectionMs:
        columnProjection && !storedResult
          ? Object.fromEntries(
              [
                ["getColumnMinusIndexedCopy", "connector", "connectorIndexed"],
                [
                  "getColumnMinusIndexedView",
                  "connectorView",
                  "connectorIndexedView",
                ],
                ["getColumnMinusNativeCopy", "connector", "nativeAdbcOwned"],
                ["getColumnMinusNativeView", "connectorView", "nativeAdbc"],
              ].map(([label, left, right]) => [
                label,
                {
                  columnExtractionMs: range(
                    blocks.map(
                      (pair) =>
                        pair[left].phases.columnExtractionMs -
                        pair[right].phases.columnExtractionMs
                    )
                  ),
                  wallMs: range(
                    blocks.map((pair) => pair[left].wallMs - pair[right].wallMs)
                  ),
                },
              ])
            )
          : undefined,
      pairedStoredResultMs: storedResult
        ? Object.fromEntries(
            [
              ["storedMinusFreshCopy", "connectorStored", "connector"],
              ["storedMinusFreshView", "connectorStoredView", "connectorView"],
              [
                "storedMinusNativeFreshCopy",
                "connectorStored",
                "nativeAdbcOwned",
              ],
              [
                "storedMinusNativeFreshView",
                "connectorStoredView",
                "nativeAdbc",
              ],
            ].map(([label, left, right]) => [
              label,
              {
                columnExtractionMs: range(
                  blocks.map(
                    (pair) =>
                      pair[left].phases.columnExtractionMs -
                      pair[right].phases.columnExtractionMs
                  )
                ),
                serverHandlerMs: range(
                  blocks.map(
                    (pair) =>
                      pair[left].serverHandlerMs - pair[right].serverHandlerMs
                  )
                ),
                wallMs: range(
                  blocks.map((pair) => pair[left].wallMs - pair[right].wallMs)
                ),
              },
            ])
          )
        : undefined,
      results,
      warmups,
      workload,
    });
  }

  if (externalJson) {
    assert.equal(reports.length, 1);
    reports[0].clientProfile = await profileJsonChunks(
      process.argv[2],
      reports[0].workload,
      baselinePath
    );
  }

  if (intervalReplay) {
    assert.equal(reports.length, 1);
    reports[0].clientProfile = await profileIntervals(
      process.argv[2],
      reports[0].workload
    );
  }

  if (liveMixedProfile) {
    const mixed = reports.find(({ workload }) => workload.name === "mixed");
    assert.ok(mixed);

    let body;

    const captured = await connector(
      effect,
      ConnectorSession,
      mixed.workload,
      {},
      (bytes) => {
        assert.equal(body, undefined);
        body = bytes;
      }
    );

    assert.ok(body);
    verify(captured, mixed.workload, positional);
    mixed.clientProfile = await profileTypedResult(
      body,
      mixed.workload,
      baselineModule,
      positional
    );
  }

  const pairedBuilds = baselinePath
    ? await Promise.all([
        digestJavaScriptTree(baselinePath),
        digestJavaScriptTree(path.join(import.meta.dirname, "..", "dist")),
      ])
    : undefined;

  console.log(
    JSON.stringify(
      {
        baselineDist: baselinePath || undefined,
        buildEntrySha256: {
          baseline: baselinePath
            ? await digestBuild(pathToFileURL(baselinePath + path.sep))
            : undefined,
          candidate: await digestBuild(new URL("../dist/", import.meta.url)),
        },
        distribution: fixture.distribution,
        methodology: describeWorkload(),
        pairedJavaScriptBuilds: pairedBuilds && {
          baseline: pairedBuilds[0],
          candidate: pairedBuilds[1],
        },
        reports,
        ...(columnProjection && { rowFormat: "column arrays" }),
        ...(positional && { rowFormat: "positional" }),
        runtime: {
          arch,
          cpu: cpus()[0]?.model.trim(),
          node: version,
          platform,
          ...packageVersions,
          adbcNativeDriver: nativeDriverInfo,
        },
      },
      null,
      2
    )
  );
} finally {
  await effect.dispose();

  if (effectView) {
    await effectView.dispose();
  }

  await baseline?.dispose();

  if (baselineView) {
    await baselineView.dispose();
  }

  await connection.close();
  await db.close();
}
