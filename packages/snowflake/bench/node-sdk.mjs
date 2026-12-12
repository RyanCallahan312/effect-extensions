import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { arch, cpuUsage, env, platform, version } from "node:process";
import { promisify } from "node:util";

import { verifyPair } from "./measure.mjs";
import { manifest, memorySampler } from "./report.mjs";
import { observeRequest } from "./response.mjs";

const sdkVersion = process.argv[3] ?? "2.3.1";
const requireSdk = createRequire(path.join(process.argv[2], "package.json"));

assert.equal(requireSdk("snowflake-sdk/package.json").version, sdkVersion);

const sdk = requireSdk("snowflake-sdk");

sdk.configure({ disableOCSPChecks: true, logLevel: "OFF" });

const port = Number(env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const originalFetch = globalThis.fetch;

const inputs = {
  account: "fixture",
  database: "BENCH_DB",
  schema: "PUBLIC",
  token: "offline-fixture-token",
  username: "fake",
};

const { openSession } = await import("../dist/session-js.js");

const connection = sdk.createConnection({
  ...inputs,
  accessUrl: origin,
  authenticator: "OAUTH",
  clientSessionKeepAlive: false,
  retryTimeout: 3000,
  sessionParameters: {
    CLIENT_OUT_OF_BAND_TELEMETRY_ENABLED: false,
    USE_CACHED_RESULT: false,
  },
  timeout: 5000,
});

const select = "SELECT ID, PAYLOAD FROM BENCH_ROWS";

const workloads = [
  {
    binds: ["100"],
    name: "bound point read",
    rows: 1,
    sqlText: `${select} WHERE N = TO_NUMBER(?)`,
  },
  {
    binds: [],
    name: "mixed projected rows",
    rows: 4000,
    sqlText:
      "SELECT ID, TO_VARCHAR(EXACT_INT) AS EXACT_INT, TO_VARCHAR(EXACT_DECIMAL) AS EXACT_DECIMAL, NULLABLE_TEXT FROM BENCH_TYPED_ROWS WHERE N <= 4000 ORDER BY N",
    verify: (row, n) => {
      assert.equal(row.EXACT_INT, String(9_007_199_254_740_992n + BigInt(n)));
      assert.equal(
        row.EXACT_DECIMAL,
        `12345678901234567890.${String(n % 100).padStart(2, "0")}`
      );
      assert.equal(row.NULLABLE_TEXT, n % 4 === 0 ? null : `tag-${n}`);
    },
  },
  {
    binds: [],
    name: "ordered text stream",
    rows: 20_000,
    sqlText: `${select} ORDER BY N`,
    streaming: true,
  },
];

const officialExecute = promisify(({ binds, sqlText, streaming }, done) => {
  connection.execute({
    binds,
    complete: (error, statement, rows) => {
      if (error) {
        done(error);

        return;
      }

      done(null, streaming ? statement.streamRows() : rows);
    },
    sqlText,
    streamResult: streaming ?? false,
  });
});

const metrics = async () => {
  const response = await originalFetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const validate = async (execute, workload) => {
  const result = await execute(workload);
  const hash = createHash("sha256");
  let rows = 0;

  // Async iteration handles the SDK stream and collected row arrays alike.
  for await (const row of result) {
    rows += 1;
    const n = workload.rows === 1 ? 100 : rows;
    assert.equal(row.ID, String(n));

    if (workload.verify) {
      workload.verify(row, n);
    } else {
      assert.equal(
        row.PAYLOAD,
        createHash("sha256").update(String(n)).digest("hex")
      );
    }

    hash.update(JSON.stringify(row)).update("\n");
  }

  assert.equal(rows, workload.rows);

  return { rows, sha256: hash.digest("hex") };
};

const measure = async (execute, workload) => {
  const before = await metrics();
  globalThis.gc?.();
  const memory = memorySampler();
  const startCpu = cpuUsage();
  const start = performance.now();
  let firstRowMs;
  let rows = 0;

  try {
    const result = await execute(workload);

    if (workload.streaming) {
      for await (const _row of result) {
        firstRowMs ??= performance.now() - start;
        rows += 1;

        if (rows % 1024 === 0) {
          memory.sample();
        }
      }
    } else {
      rows = result.length;
      firstRowMs = performance.now() - start;
    }
  } finally {
    memory.stop();
  }

  const totalMs = performance.now() - start;
  const used = cpuUsage(startCpu);
  const peaks = memory.deltas();

  const after = await metrics();
  assert.equal(after.queryRequests - before.queryRequests, 1);
  assert.equal(after.requests - before.requests, 1);
  assert.ok(firstRowMs !== undefined);
  assert.equal(rows, workload.rows);

  return {
    firstRowMs,
    ...peaks,
    processCpuMs: (used.user + used.system) / 1000,
    queryRequestBodyBytes: after.queryBodyBytes - before.queryBodyBytes,
    queryRequests: after.queryRequests - before.queryRequests,
    requests: after.requests - before.requests,
    responseBodyBytes: after.bytes - before.bytes,
    rowsPerSecond: (rows * 1000) / totalMs,
    totalMs,
  };
};

const summary = (samples) => {
  const fields = Object.keys(samples[0]);

  return Object.fromEntries(
    fields.map((field) => {
      const values = samples
        .map((sample) => sample[field])
        .toSorted((a, b) => a - b);

      const mid = Math.floor(values.length / 2);

      return [
        field,
        {
          max: values.at(-1),
          min: values[0],
          p50:
            values.length % 2 === 0
              ? (values[mid - 1] + values[mid]) / 2
              : values[mid],
          p95: values[Math.ceil(values.length * 0.95) - 1],
        },
      ];
    })
  );
};

let activeTrace;

const profileStream = async (execute, workload) => {
  const traces = [];

  for (let round = 0; round < 5; round += 1) {
    const trace = {};
    const start = performance.now();
    activeTrace = { start, trace };
    let rows = 0;

    try {
      // oxlint-disable-next-line eslint/no-await-in-loop -- One traced stream at a time.
      for await (const _row of execute(workload)) {
        trace.firstRowMs ??= performance.now() - start;
        rows += 1;
      }
    } finally {
      activeTrace = undefined;
    }

    assert.equal(rows, workload.rows);
    assert.ok(trace.bodyMs <= trace.firstRowMs && trace.inlineBytes > 0);
    trace.bodyToRowMs = trace.firstRowMs - trace.bodyMs;
    traces.push(trace);
  }

  return { samples: traces, summary: summary(traces) };
};

const run = async (driver) => {
  const connectorExecute = ({ binds, sqlText, streaming }) =>
    streaming ? driver.stream(sqlText, binds) : driver.query(sqlText, binds);

  const implementations = {
    connector: connectorExecute,
    official: officialExecute,
  };

  const warmups = Number(env.BENCH_SDK_WARMUPS);
  const samplePairs = Number(env.BENCH_SDK_SAMPLES);
  const results = [];

  for (const [workloadIndex, workload] of workloads.entries()) {
    const pairs = [];

    for (let pair = -warmups; pair < samplePairs; pair += 1) {
      const order =
        (pair + workloadIndex) % 2 === 0
          ? ["connector", "official"]
          : ["official", "connector"];

      const samples = {};

      for (const name of order) {
        // Sequential samples share one server and do not overlap request counts.
        // oxlint-disable-next-line eslint/no-await-in-loop -- Pair order is part of the experiment.
        samples[name] = await measure(implementations[name], workload);
      }

      if (pair >= 0) {
        pairs.push({ order, ...samples });
      }
    }

    // oxlint-disable-next-line eslint/no-await-in-loop -- Keep workloads and server counters isolated.
    const connectorCheck = await validate(connectorExecute, workload);
    // oxlint-disable-next-line eslint/no-await-in-loop -- Check each driver on this workload.
    const officialCheck = await validate(officialExecute, workload);
    verifyPair(connectorCheck, officialCheck);

    const streamProfile = workload.streaming
      ? // oxlint-disable-next-line eslint/no-await-in-loop -- Trace after both timed arms and verification.
        await profileStream(connectorExecute, workload)
      : undefined;

    results.push({
      correctness: connectorCheck,
      pairs,
      streamProfile,
      summary: {
        connector: summary(pairs.map(({ connector }) => connector)),
        official: summary(pairs.map(({ official }) => official)),
        pairedRatio: summary(
          pairs.map(({ connector, official }) => {
            assert.ok(official.totalMs > 0 && official.firstRowMs > 0);

            return {
              firstRowMs: connector.firstRowMs / official.firstRowMs,
              totalMs: connector.totalMs / official.totalMs,
            };
          })
        ),
      },
      workload,
    });
  }

  return { results, samplePairs, warmups };
};

await promisify(connection.connect.bind(connection))();

try {
  const fetch = (input, init) => {
    const url = new URL(input);
    assert.equal(url.origin, "https://fixture.snowflakecomputing.com");

    const send = () => originalFetch(origin + url.pathname + url.search, init);

    if (!activeTrace) {
      return send();
    }

    const { trace, start } = activeTrace;
    assert.equal(url.pathname, "/queries/v1/query-request");
    assert.equal(trace.requestMs, undefined);

    return observeRequest(send, trace, {
      onBody: (bytes) => {
        trace.inlineBytes = bytes;
      },
      start,
    });
  };

  const driver = await openSession({
    ...inputs,
    fetch,
    parameters: { USE_CACHED_RESULT: false },
    resultFormat: "json",
  });

  try {
    console.log(
      JSON.stringify(
        {
          environment: {
            arch,
            node: version,
            platform,
            ...JSON.parse(env.BENCH_PACKAGE_VERSIONS),
            snowflakeSdk: sdkVersion,
          },
          manifest: manifest("node-sdk", "live-fakesnow", {
            packages: { snowflakeSdk: sdkVersion },
            warmups: Number(env.BENCH_SDK_WARMUPS),
          }),
          methodology:
            "Paired warmed queries on one Fakesnow server with the same JSON result renderer; order alternates. Connections and independent row checks are outside timing. First row on collected reads is delivery of the result array. Measured streams count and discard rows. Independent executions validate ordered values and digests for each driver. CPU and sampled RSS/heap deltas are shared Node process measurements; response bytes are HTTP bodies at the server.",
          ...(await run(driver)),
        },
        null,
        2
      )
    );
  } finally {
    await driver.close();
  }
} finally {
  await promisify(connection.destroy.bind(connection))();
}
