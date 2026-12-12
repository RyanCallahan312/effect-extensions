import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { arch, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { Layer, ManagedRuntime, Predicate, Redacted, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { readSnowflakeArrow } from "../dist/internal/arrow.js";
import {
  ConnectorSession,
  layerWithHttpClient,
  streamArrowIpc,
} from "../dist/session.js";
import { verify } from "./typed-decode-fixture.mjs";

const [directory] = process.argv.slice(2);

const fixtures = JSON.parse(
  await readFile(path.join(directory, "manifest.json"), "utf-8")
);

const probeOnly = process.env.BENCH_DICTIONARY_PROBE_ONLY === "1";
const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const native = JSON.parse(process.env.BENCH_VERSIONS);

const baselineDist = process.env.BENCH_BASELINE
  ? pathToFileURL(path.resolve(process.env.BENCH_BASELINE) + path.sep)
  : undefined;

const baseline = baselineDist
  ? await import(new URL("session.js", baselineDist))
  : undefined;

const candidateDist = new URL("../dist/", import.meta.url);
const sha256 = (bytes) => createHash("sha256").update(bytes).digest("hex");

const buildHash = async (dir) =>
  Object.fromEntries(
    await Promise.all(
      [
        "session.js",
        "internal/arrow.js",
        "internal/arrow-types.js",
        "internal/arrow-dictionary.js",
      ].map(async (file) => {
        try {
          return [file, sha256(await readFile(new URL(file, dir)))];
        } catch (error) {
          if (
            file !== "internal/arrow-dictionary.js" ||
            error.code !== "ENOENT"
          ) {
            throw error;
          }

          return [file, null];
        }
      })
    )
  );

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { DataType, tableFromIPC } = requireAdbc("apache-arrow");

const { AdbcDatabase, InfoCode } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const db = new AdbcDatabase({
  databaseOptions: {
    "adbc.snowflake.sql.client_option.request_timeout": "5s",
    uri: `fake:fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const connection = await db.connect();
const details = await connection.getInfo([InfoCode.DriverVersion]);

const adbcVersion = details
  .toArray()
  .find(({ info_name }) => info_name === InfoCode.DriverVersion)?.info_value;

assert.equal(
  adbcVersion?.replace(/^v/u, ""),
  process.env.BENCH_ADBC_VERSION.replace(/^v/u, "")
);

let trace;

const localFetch = async (input, init) => {
  const url = new URL(input);
  const current = trace;
  assert.equal(url.origin, "https://dictionary-fixture.snowflakecomputing.com");
  const response = await fetch(origin + url.pathname + url.search, init);

  if (current && url.pathname === "/queries/v1/query-request") {
    const read = response.arrayBuffer.bind(response);
    response.arrayBuffer = async () => {
      const bytes = await read();
      current.bodyAt = performance.now();

      return bytes;
    };
  }

  return response;
};

const http = FetchHttpClient.layer.pipe(
  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, localFetch))
);

const runtimeFor = (makeLayer) =>
  ManagedRuntime.make(
    makeLayer({
      account: "dictionary-fixture",
      database: "BENCH_DB",
      schema: "PUBLIC",
      token: Redacted.make("fixture"),
      username: "fixture",
    }).pipe(Layer.provide(http))
  );

const candidate = runtimeFor(layerWithHttpClient);
const previous = baseline && runtimeFor(baseline.layerWithHttpClient);
const requestOptions = () => ({ signal: AbortSignal.timeout(30_000) });

const collectEffect = async (runtime, service, workload, phases) => {
  const context = {};
  trace = context;

  try {
    const values = await runtime.runPromise(
      service.use((session) => session.query(workload.query)),
      requestOptions()
    );

    assert.ok(context.bodyAt !== undefined);
    phases.bodyToNamedMs = performance.now() - context.bodyAt;

    return values;
  } finally {
    trace = undefined;
  }
};

const collectNative = async (workload, phases) => {
  const statement = await connection.createStatement();

  try {
    await statement.setSqlQuery(workload.query);
    const execute = performance.now();
    const reader = await statement.executeQuery();
    const ready = performance.now();
    phases.executeToReaderMs = ready - execute;
    const values = [];
    let projectMs = 0;

    for await (const batch of reader) {
      const start = performance.now();
      assert.deepEqual(
        batch.schema.fields.map(({ name }) => name),
        fixtures.names
      );
      const id = batch.getChild("ID");
      const label = batch.getChild("LABEL");
      assert.ok(id && label);
      phases.nativeLabelType = String(label.type);
      phases.nativeDictionary = DataType.isDictionary(label.type);

      for (let index = 0; index < batch.numRows; index += 1) {
        values.push({ ID: id.get(index), LABEL: label.get(index) });
      }

      projectMs += performance.now() - start;
    }

    phases.readerAndProjectionMs = performance.now() - ready;
    phases.projectionMs = projectMs;

    return values;
  } finally {
    await statement.close();
  }
};

const metrics = async () => {
  const response = await fetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const routes = {
  candidate: (workload, phases) =>
    collectEffect(candidate, ConnectorSession, workload, phases),
  native: collectNative,
};

if (previous) {
  routes.baseline = (workload, phases) =>
    collectEffect(previous, baseline.ConnectorSession, workload, phases);
}

const verifyRows = (rows) => {
  verify(rows, fixtures);
  assert.equal(
    rows.filter(({ LABEL }) => LABEL === null).length,
    fixtures.nulls
  );
};

const observe = async (route, workload, optional = false) => {
  const before = await metrics();
  const phases = {};
  const start = performance.now();
  let rows;
  let failure;

  try {
    rows = await routes[route](workload, phases);
  } catch (error) {
    if (!optional || error instanceof assert.AssertionError) {
      throw new Error(`${route} failed for ${workload.name}`, { cause: error });
    }

    failure = { message: error.message, name: error.name };
  }

  const wallMs = performance.now() - start;
  const after = await metrics();
  const requests = after.requests - before.requests;
  const responseBytes = after.bytes - before.bytes;
  const replayed = after.replayedRequests - before.replayedRequests;
  assert.equal(requests, 1);
  assert.equal(after.queryRequests - before.queryRequests, 1);
  assert.equal(replayed, Number(workload.prepared));

  if (workload.prepared) {
    assert.equal(responseBytes, workload.responseBytes);
  }

  if (!failure) {
    verifyRows(rows);
  }

  return { ...phases, failure, replayed, requests, responseBytes, wallMs };
};

const stats = (values) => {
  const order = values.toSorted((left, right) => left - right);
  const middle = Math.floor(order.length / 2);

  return {
    max: order.at(-1),
    median:
      order.length % 2 === 0
        ? (order[middle - 1] + order[middle]) / 2
        : order[middle],
    min: order[0],
  };
};

const project = (opened) => {
  const rows = [];

  for (const batch of opened.batches) {
    for (let index = 0; index < batch.numRows; index += 1) {
      rows.push({ ID: batch.get(index, 0), LABEL: batch.get(index, 1) });
    }
  }

  return rows;
};

const projectionTime = (opened, timed) => {
  const start = performance.now();
  const result = project(opened);
  const wallMs = performance.now() - start;
  verifyRows(result);

  return timed ? wallMs : undefined;
};

const profile = (bytes) => {
  const rowtype = [
    { name: "ID", nullable: false, type: "TEXT" },
    { name: "LABEL", nullable: true, type: "TEXT" },
  ];

  const open = () => readSnowflakeArrow(bytes, rowtype);
  const cached = open();

  const operations = {
    firstIndexedNamedProjectionMs: (timed) => projectionTime(open(), timed),
    ipcOpenMs: (timed) => {
      const start = performance.now();
      const result = open();
      const wallMs = performance.now() - start;
      assert.equal(result.numRows, fixtures.rows);
      assert.deepEqual(result.names, fixtures.names);

      return timed ? wallMs : undefined;
    },
    openedIpcIndexedNamedProjectionMs: (timed) => projectionTime(cached, timed),
  };

  const runs = Object.keys(operations);
  const samples = [];

  for (let index = 0; index < 16; index += 1) {
    const offset = Math.floor(index / 2) % runs.length;
    const rotation = [...runs.slice(offset), ...runs.slice(0, offset)];
    const order = index % 2 === 0 ? rotation : rotation.toReversed();

    const values = Object.fromEntries(
      order.map((name) => [name, operations[name](index >= 4)])
    );

    if (index >= 4) {
      samples.push(values);
    }
  }

  return {
    methodology:
      "Independent in-process phases on the exact IPC. Opening validates framing and builds getters. The first indexed projection opens a fresh result before each timer. The repeated projection reuses one opened result and can use its memoized values. Digest checks are outside timing. Rotate and reverse phase order across twelve samples after four warmups. Indexed projection is a proxy for named materialization.",
    samples,
    summary: Object.fromEntries(
      runs.map((name) => [name, stats(samples.map((sample) => sample[name]))])
    ),
  };
};

try {
  await candidate.runPromise(ConnectorSession);
  await previous?.runPromise(baseline.ConnectorSession);
  const reports = [];
  const captured = new Map();

  for (const workload of fixtures.workloads) {
    // oxlint-disable-next-line no-await-in-loop -- Capture the executed physical encoding outside timing.
    const [chunk] = await candidate.runPromise(
      Stream.runCollect(streamArrowIpc(workload.query))
    );

    assert.equal(chunk.rowCount, fixtures.rows);
    const { bytes } = chunk;
    captured.set(workload.name, bytes);
    const physical = tableFromIPC(bytes);
    const label = physical.getChild("LABEL");
    assert.ok(label);
    const wireDictionary = DataType.isDictionary(label.type);

    if (workload.prepared) {
      assert.equal(sha256(bytes), workload.ipcSha256);
      assert.equal(wireDictionary, workload.name === "dictionary");
    }

    const capabilities = {};

    for (const route of Object.keys(routes)) {
      // oxlint-disable-next-line no-await-in-loop -- Verify the public clients serially.
      capabilities[route] = await observe(
        route,
        workload,
        workload.name === "dictionary" && (probeOnly || route !== "candidate")
      );
    }

    const report = {
      ...workload,
      capabilities,
      wire: {
        bytes: bytes.byteLength,
        dictionary: wireDictionary,
        labelType: String(label.type),
        sha256: sha256(bytes),
      },
    };

    reports.push(report);
  }

  const workloadOrders = [];

  if (!probeOnly) {
    const results = new Map(reports.map((report) => [report.name, []]));

    for (let index = 0; index < 12; index += 1) {
      const workloadOffset = Math.floor(index / 2) % reports.length;

      const rotation = [
        ...reports.slice(workloadOffset),
        ...reports.slice(0, workloadOffset),
      ];

      const trialWorkloads = index % 2 === 0 ? rotation : rotation.toReversed();

      workloadOrders.push(trialWorkloads.map(({ name }) => name));

      for (const workload of trialWorkloads) {
        const names = Object.keys(routes).filter(
          (name) => !workload.capabilities[name].failure
        );

        const offset = Math.floor(index / 2) % names.length;

        const rotated = [...names.slice(offset), ...names.slice(0, offset)];
        const order = index % 2 === 0 ? rotated : rotated.toReversed();
        const samples = {};

        for (const route of order) {
          // oxlint-disable-next-line no-await-in-loop -- Counterbalanced sequential trials.
          samples[route] = await observe(route, workload);
        }

        results.get(workload.name).push({ order, samples });
      }
    }

    for (const report of reports) {
      const blocks = results.get(report.name);

      const comparisons = ["baseline", "native"].filter(
        (name) => blocks[0].samples[name]
      );

      const paired = Object.fromEntries(
        comparisons.map((name) => [
          name,
          stats(
            blocks.map(
              ({ samples }) => samples.candidate.wallMs - samples[name].wallMs
            )
          ),
        ])
      );

      Object.assign(report, {
        blocks,
        isolatedCandidateProfile: profile(captured.get(report.name)),
        pairedCandidateMinusWallMs: paired,
        summary: Object.fromEntries(
          Object.keys(blocks[0].samples).map((name) => {
            const samples = blocks.map((block) => block.samples[name]);

            const keys = Object.keys(samples[0]).filter((key) =>
              Predicate.isNumber(samples[0][key])
            );

            return [
              name,
              Object.fromEntries(
                keys.map((key) => [
                  key,
                  stats(samples.map((sample) => sample[key])),
                ])
              ),
            ];
          })
        ),
      });
    }
  }

  process.stdout.write(
    `${JSON.stringify(
      {
        adbc: {
          reportedVersion: adbcVersion,
          sha256: process.env.BENCH_ADBC_SHA256,
        },
        builds: {
          baseline: baselineDist ? await buildHash(baselineDist) : null,
          candidate: await buildHash(candidateDist),
        },
        cardinality: fixtures.cardinality,
        methodology:
          "Executed Fakesnow SELECT and two PyArrow prepared representations of the same values over the same loopback server. Prepared SELECTs bypass SQL execution. Warmup verifies each route once; failed dictionary capabilities are excluded from timing. Every sample verifies ordered named rows against an independent Python digest and checks one request. Native ADBC wall includes statement creation and close. Native execute-to-reader includes network and server time, while native projection time covers JS rows made from already yielded batches. Effect body-to-named includes envelope decode, Arrow and materialization.",
        node: { arch, platform, version },
        nulls: fixtures.nulls,
        orderedSha256: fixtures.orderedSha256,
        reports,
        rows: fixtures.rows,
        versions: native,
        workloadOrders,
      },
      null,
      2
    )}\n`
  );
} finally {
  await Promise.all([
    candidate.dispose(),
    previous?.dispose(),
    connection.close(),
  ]);
  await db.close();
}
