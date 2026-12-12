import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { cpuUsage, versions } from "node:process";
import { fileURLToPath, pathToFileURL } from "node:url";

import { Effect, Layer, ManagedRuntime, Predicate, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";

import { SnowflakeTypes } from "../../effect-snowflake/dist/index.js";
import * as candidate from "../dist/session.js";
import { profileStructuredClient } from "./structured-client-profile.mjs";
import { decimal128Reader } from "./typed.mjs";

const [fixture] = process.argv.slice(2);
const text = await readFile(path.join(fixture, "manifest.json"), "utf-8");
const workload = JSON.parse(text);
const bytes = await readFile(path.join(fixture, "body.json"));
const sha256 = (value) => createHash("sha256").update(value).digest("hex");

assert.equal(sha256(bytes), workload.bodySha256);

const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { AdbcDatabase, InfoCode } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

let current;

const localFetch = async (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://fixture.snowflakecomputing.com");
  const target = origin + url.pathname + url.search;
  const marks = current;

  if (!marks || url.pathname !== "/queries/v1/query-request") {
    return fetch(target, init);
  }

  marks.requestAt = performance.now();

  const response = marks.replay
    ? new Response(bytes)
    : await fetch(target, init);

  marks.headersAt = performance.now();
  const read = response.arrayBuffer.bind(response);
  response.arrayBuffer = async () => {
    const body = await read();
    marks.bodyAt = performance.now();
    marks.body = body;

    return body;
  };

  return response;
};

const http = FetchHttpClient.layer.pipe(
  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, localFetch))
);

const runtimeFor = (module) =>
  ManagedRuntime.make(
    module
      .layerWithHttpClient({
        account: "fixture",
        database: "BENCH_DB",
        schema: "PUBLIC",
        token: Redacted.make("fixture"),
        username: "fixture",
      })
      .pipe(Layer.provide(http))
  );

const runtime = runtimeFor(candidate);

const db = new AdbcDatabase({
  databaseOptions: {
    uri: `fake:fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const connector = (module, driver) =>
  driver.runPromise(
    module.ConnectorSession.use((session) => session.query(workload.sql))
  );

const readList = (vector) => {
  const [data] = vector.data;
  assert.equal(vector.data.length, 1);
  const item = vector.getChildAt(0);
  assert.equal(item.type.scale, 4);
  const at = decimal128Reader(item, true);
  const offsets = data.valueOffsets;

  return (row) => {
    if (!vector.isValid(row)) {
      return null;
    }

    const list = [];

    for (let i = offsets[row]; i < offsets[row + 1]; i += 1) {
      const value = at(i);
      list.push(value === null ? null : SnowflakeTypes.formatDecimal(value, 4));
    }

    return list;
  };
};

const readObject = (vector) => {
  const list = readList(vector.getChildAt(0));
  const number = vector.getChildAt(1);
  const proto = vector.getChildAt(2);

  return (row) =>
    vector.isValid(row)
      ? {
          'Quoted "Label"': list(row),
          SIGNED: number.get(row),
          ["__proto__"]: proto.get(row),
        }
      : null;
};

const readMap = (vector) => {
  const [data] = vector.data;
  assert.equal(vector.data.length, 1);
  const entries = vector.getChildAt(0);
  const keys = entries.getChildAt(0);
  const values = entries.getChildAt(1);
  const offsets = data.valueOffsets;

  return (row) => {
    if (!vector.isValid(row)) {
      return null;
    }

    const map = new Map();

    for (let i = offsets[row]; i < offsets[row + 1]; i += 1) {
      map.set(keys.get(i), values.get(i));
    }

    return map;
  };
};

const native = async (connection, phases) => {
  const started = performance.now();
  const statement = await connection.createStatement();
  const rows = [];
  let schema;

  try {
    await statement.setSqlQuery(workload.sql);
    const executeAt = performance.now();
    phases.setupMs = executeAt - started;
    const reader = await statement.executeQuery();
    const readerAt = performance.now();
    phases.executeToReaderMs = readerAt - executeAt;
    let projectRowsMs = 0;

    for await (const batch of reader) {
      const batchAt = performance.now();
      schema ??= batch.schema.fields.map((field) => ({
        arrowType: String(field.type),
        metadata: Object.fromEntries(field.metadata),
        name: field.name,
      }));
      const array = readList(batch.getChildAt(0));
      const object = readObject(batch.getChildAt(1));
      const map = readMap(batch.getChildAt(2));

      for (let row = 0; row < batch.numRows; row += 1) {
        // oxlint-disable-next-line sort-keys -- Keep the connector wire column order.
        rows.push({
          ARRAY_VALUE: array(row),
          OBJECT_VALUE: object(row),
          MAP_VALUE: map(row),
        });
      }

      projectRowsMs += performance.now() - batchAt;
    }

    phases.readerToRowsMs = performance.now() - readerAt;
    phases.projectRowsMs = projectRowsMs;
  } finally {
    const closing = performance.now();
    await statement.close();
    phases.closeMs = performance.now() - closing;
  }

  return { rows, schema };
};

const verify = (rows) => {
  assert.equal(rows.length, workload.rows);
  const digest = createHash("sha256");
  const containers = new Set();

  for (const [index, row] of rows.entries()) {
    assert.deepEqual(Object.keys(row), workload.names);
    const { ARRAY_VALUE: list, OBJECT_VALUE: object, MAP_VALUE: map } = row;

    for (const value of [list, object, map, object?.['Quoted "Label"']]) {
      if (value !== null && value !== undefined) {
        assert.ok(!containers.has(value), "expected independent containers");
        containers.add(value);
      }
    }

    if (list !== null) {
      assert.ok(Array.isArray(list));
    }

    if (object !== null) {
      assert.equal(Object.getPrototypeOf(object), Object.prototype);
      assert.ok(Object.hasOwn(object, "__proto__"));
      assert.ok(Array.isArray(object['Quoted "Label"']));
      assert.ok(Predicate.isBigInt(object.SIGNED));
    }

    if (map !== null) {
      assert.ok(map instanceof Map);
      assert.ok(
        [...map.values()].every(
          (value) => value === null || Predicate.isBigInt(value)
        )
      );
    }

    const normalized = [
      list,
      object === null ? null : { ...object, SIGNED: String(object.SIGNED) },
      map === null
        ? null
        : [...map].map(([key, value]) => [
            key,
            value === null ? null : String(value),
          ]),
    ];

    assert.deepEqual(
      normalized,
      workload.expectedCycle[index % workload.expectedCycle.length]
    );
    digest.update(`${JSON.stringify(normalized)}\n`);
  }

  assert.equal(digest.digest("hex"), workload.orderedSha256);
};

const metrics = async () => {
  const response = await fetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const summarize = (values) => {
  const ordered = values.toSorted((a, b) => a - b);
  const middle = ordered.length / 2;

  return {
    max: ordered.at(-1),
    median: (ordered[middle - 1] + ordered[middle]) / 2,
    min: ordered[0],
  };
};

const buildHash = async (directory) =>
  Object.fromEntries(
    await Promise.all(
      ["session.js", "internal/arrow.js", "internal/arrow-types.js"].map(
        async (name) => [
          name,
          sha256(await readFile(path.join(directory, name))),
        ]
      )
    )
  );

const rounds = 12;
const warmups = 4;
const blocks = [];
let connection;
let baseline;
let baselineState;
let nativeSchema;
let driverInfo;

try {
  connection = await db.connect();

  const info = await connection.getInfo([
    InfoCode.DriverName,
    InfoCode.DriverVersion,
  ]);

  const byCode = new Map(
    info.toArray().map((row) => [row.info_name, row.info_value])
  );

  const version = byCode.get(InfoCode.DriverVersion);
  assert.equal(version, process.env.BENCH_ADBC_VERSION);
  driverInfo = {
    name: byCode.get(InfoCode.DriverName),
    sha256: process.env.BENCH_ADBC_SHA256,
    version,
  };
  await runtime.runPromise(candidate.ConnectorSession);

  const baselinePath = process.env.BENCH_BASELINE_DIST;

  if (baselinePath) {
    const frozen = await import(
      pathToFileURL(path.join(baselinePath, "session.js")).href
    );

    baseline = runtimeFor(frozen);
    await baseline.runPromise(frozen.ConnectorSession);

    const error = await baseline.runPromise(
      frozen.ConnectorSession.use((session) =>
        Effect.flip(session.query(workload.sql))
      )
    );

    assert.equal(error.operation, "decode");
    baselineState = {
      buildSha256: await buildHash(baselinePath),
      kind: error.kind,
      message: error.message,
      operation: error.operation,
    };
  }

  const sample = async (mode, warming) => {
    const before = await metrics();
    const phases = {};
    const marks = { replay: mode === "effectReplay" };
    globalThis.gc();
    const cpu = cpuUsage();
    const start = performance.now();
    let rows;

    if (mode === "nativeAdbc") {
      const result = await native(connection, phases);
      ({ rows } = result);
      nativeSchema = result.schema;
    } else {
      current = marks;

      try {
        rows = await connector(candidate, runtime);
      } finally {
        current = undefined;
      }
    }

    const end = performance.now();
    const { user, system } = cpuUsage(cpu);

    if (mode !== "nativeAdbc") {
      phases.admissionToFetchMs = marks.requestAt - start;
      phases.fetchToHeadersMs = marks.headersAt - marks.requestAt;
      phases.headersToBodyMs = marks.bodyAt - marks.headersAt;
      phases.bodyToRowsMs = end - marks.bodyAt;
      assert.equal(sha256(Buffer.from(marks.body)), workload.bodySha256);
    }

    const after = await metrics();
    const requests = after.queryRequests - before.queryRequests;
    const expected = marks.replay ? 0 : 1;
    assert.equal(requests, expected);
    assert.equal(after.replayedRequests - before.replayedRequests, expected);
    const responseBytes = after.bytes - before.bytes;

    if (!warming) {
      assert.equal(after.requests - before.requests, expected);
      assert.equal(responseBytes, expected * workload.responseBytes);
    }

    verify(rows);

    return {
      clientCpuMs: (user + system) / 1000,
      phases,
      requests,
      responseBytes,
      wallMs: end - start,
    };
  };

  const drivers = ["effect", "nativeAdbc", "effectReplay"];

  for (let index = 0; index < rounds + warmups; index += 1) {
    const offset = Math.floor(index / 2) % drivers.length;
    const rotation = [...drivers.slice(offset), ...drivers.slice(0, offset)];
    const order = index % 2 === 0 ? rotation : rotation.toReversed();
    const samples = {};

    for (const mode of order) {
      // oxlint-disable-next-line no-await-in-loop -- The drivers must share the same emulator without contention.
      samples[mode] = await sample(mode, index < warmups);
    }

    if (index >= warmups) {
      blocks.push({ ...samples, order });
    }
  }

  const summaries = Object.fromEntries(
    drivers.map((mode) => [
      mode,
      {
        phases: Object.fromEntries(
          Object.keys(blocks[0][mode].phases).map((phase) => [
            phase,
            summarize(blocks.map((block) => block[mode].phases[phase])),
          ])
        ),
        wallMs: summarize(blocks.map((block) => block[mode].wallMs)),
      },
    ])
  );

  console.log(
    JSON.stringify(
      {
        baselineUnsupported: baselineState,
        blocks,
        buildSha256: await buildHash(
          fileURLToPath(new URL("../dist/", import.meta.url))
        ),
        clientProfile: profileStructuredClient(bytes, workload, verify),
        methodology:
          "Same Fakesnow-hosted PyArrow response and ordered result, with fresh arrays, plain objects, and ordered Maps on each public Effect read and Node ADBC read. Native integer and decimal values are converted exactly to the same logical outputs. Effect replay returns those exact bytes through in-memory Fetch and is diagnostic only. Native ExecuteToReader includes transport and native processing; the subsequent Arrow JS projection uses physical vectors. The baseline cannot decode this layout and is an untimed capability check.",
        nativeSchema,
        pairedEffectMinusNativeMs: summarize(
          blocks.map(
            ({ effect, nativeAdbc }) => effect.wallMs - nativeAdbc.wallMs
          )
        ),
        rounds,
        runtime: { nativeAdbc: driverInfo, node: versions.node },
        summaries,
        warmups,
        workload,
      },
      null,
      2
    )
  );
} finally {
  await Promise.all([runtime.dispose(), baseline?.dispose()]);

  try {
    await connection?.close();
  } finally {
    await db.close();
  }
}
