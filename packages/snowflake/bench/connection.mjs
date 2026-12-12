import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { arch, cpuUsage, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import {
  Config,
  ConfigProvider,
  Effect,
  Layer,
  ManagedRuntime,
  Predicate,
  Redacted,
} from "effect";
import { FetchHttpClient } from "effect/http";

import {
  ConnectorSession,
  CurrentQueryTag,
  layerConfig,
  layerWithHttpClient,
} from "../dist/session.js";

const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const origin = `http://127.0.0.1:${port}`;
const token = "bench-fakesnow-pat";
const sql = "SELECT 'connected' AS VALUE";
const queryTag = process.env.BENCH_QUERY_TAG || undefined;
const packageVersions = JSON.parse(process.env.BENCH_PACKAGE_VERSIONS);

const localFetch = Layer.succeed(FetchHttpClient.Fetch, (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://fake.snowflakecomputing.com");

  return fetch(origin + url.pathname + url.search, init);
});

const http = FetchHttpClient.layer.pipe(Layer.provide(localFetch));

const effectConfig = {
  account: "fake",
  connectTimeout: "5 seconds",
  database: "BENCH_DB",
  queryTimeout: "5 seconds",
  schema: "PUBLIC",
  token: Redacted.make(token),
  tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
  username: "fake",
};

const effectFromConfig = {
  account: Config.String("account"),
  connectTimeout: Config.Duration("connectTimeout"),
  database: Config.String("database"),
  queryTimeout: Config.Duration("queryTimeout"),
  schema: Config.String("schema"),
  token: Config.Redacted("token"),
  tokenType: Config.Literal("PROGRAMMATIC_ACCESS_TOKEN", "tokenType"),
  username: Config.String("username"),
};

const provider = ConfigProvider.layer(
  ConfigProvider.fromUnknown({ ...effectConfig, token })
);

const openEffect = async (layer) => {
  const runtime = ManagedRuntime.make(layer);

  try {
    const session = await runtime.runPromise(ConnectorSession);

    return {
      close: () => runtime.dispose(),
      read: () =>
        runtime.runPromise(
          queryTag === undefined
            ? session.query(sql)
            : session
                .query(sql)
                .pipe(Effect.provideService(CurrentQueryTag, queryTag))
        ),
    };
  } catch (error) {
    await runtime.dispose();
    throw error;
  }
};

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { AdbcDatabase, InfoCode } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const db = new AdbcDatabase({
  databaseOptions: {
    "adbc.snowflake.sql.client_option.disable_telemetry": "true",
    "adbc.snowflake.sql.client_option.login_timeout": "5s",
    "adbc.snowflake.sql.client_option.request_timeout": "5s",
    uri: `fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http&authenticator=PROGRAMMATIC_ACCESS_TOKEN&token=${token}`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const openNative = async () => {
  const connection = await db.connect();
  let statement;

  return {
    close: async () => {
      try {
        await statement?.close();
      } finally {
        await connection.close();
      }
    },
    read: async () => {
      statement = await connection.createStatement();

      if (queryTag !== undefined) {
        statement.setOption("adbc.snowflake.statement.query_tag", queryTag);
      }

      await statement.setSqlQuery(sql);
      const reader = await statement.executeQuery();
      const rows = [];

      for await (const batch of reader) {
        const values = batch.getChild("VALUE");

        for (let i = 0; i < batch.numRows; i += 1) {
          rows.push({ VALUE: values.get(i) });
        }
      }

      return rows;
    },
  };
};

const readNativeVersion = async () => {
  const connection = await db.connect();

  try {
    const info = await connection
      .getInfo([InfoCode.DriverName, InfoCode.DriverVersion])
      .catch(() => {
        /* Some development builds omit optional driver metadata. */
      });

    const entries = new Map(
      info
        ?.toArray()
        .map(({ info_name, info_value }) => [info_name, info_value])
    );

    const report = entries.get(InfoCode.DriverVersion) ?? null;
    const metadata = packageVersions.nativeAdbc;

    const semver =
      /^v?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/u;

    const verified = Predicate.isString(report) && semver.test(report);

    if (verified) {
      assert.equal(
        report.replace(/^v/u, ""),
        metadata.version.trim().replace(/^v/u, ""),
        "Native ADBC driver version does not match the requested version"
      );
    }

    return {
      ...metadata,
      reportedName: entries.get(InfoCode.DriverName) ?? null,
      reportedVersion: report,
      reportedVersionSource: "ADBC GetInfo (DRIVER_VERSION)",
      versionVerified: verified,
    };
  } finally {
    await connection.close();
  }
};

const metrics = async () => {
  const response = await fetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const sample = async (open) => {
  const before = await metrics();
  const cpuStart = cpuUsage();
  const start = performance.now();
  const session = await open();
  const opened = performance.now();
  let rows;
  let ready;
  let cpuToRows;

  try {
    rows = await session.read();
    ready = performance.now();
    cpuToRows = cpuUsage(cpuStart);
  } finally {
    await session.close();
  }

  const closed = performance.now();
  const cpuTotal = cpuUsage(cpuStart);
  const after = await metrics();
  assert.deepEqual(rows, [{ VALUE: "connected" }]);
  const delta = (field) => after[field] - before[field];

  for (const field of [
    "loginRequests",
    "patLogins",
    "queryRequests",
    "logoutRequests",
    "connectQueries",
    "connectLogouts",
  ]) {
    assert.equal(delta(field), 1, field);
  }

  assert.equal(delta("requests"), 3, "expected only login, query and logout");

  return {
    clientCpuToRowsMs: (cpuToRows.system + cpuToRows.user) / 1000,
    clientCpuTotalMs: (cpuTotal.system + cpuTotal.user) / 1000,
    closeMs: closed - ready,
    firstQueryMs: ready - opened,
    httpRequests: delta("requests"),
    lifecycleMs: closed - start,
    loginHandlerMs: delta("loginHandlerMs"),
    logoutHandlerMs: delta("logoutHandlerMs"),
    openMs: opened - start,
    queryHandlerMs: delta("queryHandlerMs"),
    responseBytes: delta("bytes"),
    serverMs: delta("handlerMs"),
    timeToRowsMs: ready - start,
    validatedLogouts: delta("connectLogouts"),
    validatedPatLogins: delta("patLogins"),
    validatedQueries: delta("connectQueries"),
  };
};

const median = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);

  return (sorted[middle] + sorted[Math.floor((sorted.length - 1) / 2)]) / 2;
};

const open = {
  effect: () =>
    openEffect(layerWithHttpClient(effectConfig).pipe(Layer.provide(http))),
  effectConfig: () =>
    openEffect(
      layerConfig(effectFromConfig).pipe(
        Layer.provide(localFetch),
        Layer.provide(provider)
      )
    ),
  native: openNative,
};

const drivers = Object.keys(open);
const samples = [];
const warmups = 6;
const rounds = 24;
let nativeInfo;

try {
  nativeInfo = await readNativeVersion();

  for (let i = 0; i < warmups + rounds; i += 1) {
    const pair = {};
    const rotation = Math.floor(i / 2) % drivers.length;
    const rotated = [...drivers.slice(rotation), ...drivers.slice(0, rotation)];
    const order = i % 2 === 0 ? rotated : rotated.toReversed();

    for (const driver of order) {
      // oxlint-disable-next-line no-await-in-loop -- Each driver must have exclusive use of the emulator.
      pair[driver] = await sample(open[driver]);
    }

    if (i >= warmups) {
      samples.push({ ...pair, order });
    }
  }
} finally {
  await db.close();
}

const summaries = Object.fromEntries(
  Object.keys(open).map((driver) => [
    driver,
    Object.fromEntries(
      Object.keys(samples[0][driver]).map((key) => [
        key,
        median(samples.map((pair) => pair[driver][key])),
      ])
    ),
  ])
);

const differences = samples.map(
  ({ native, effect }) => native.timeToRowsMs - effect.timeToRowsMs
);

const stages = [
  "openMs",
  "firstQueryMs",
  "closeMs",
  "timeToRowsMs",
  "lifecycleMs",
];

const paired = (left, right) =>
  Object.fromEntries(
    stages.map((stage) => {
      const changes = samples.map(
        (block) => block[left][stage] - block[right][stage]
      );

      return [
        stage,
        {
          leftFaster: changes.filter((change) => change < 0).length,
          max: Math.max(...changes),
          median: median(changes),
          min: Math.min(...changes),
        },
      ];
    })
  );

process.stdout.write(
  `${JSON.stringify(
    {
      methodology:
        "One loopback Fakesnow server. Six warmup blocks then 24 counterbalanced three-driver blocks. Effect uses a resolved fixture or resolves matching values through the public Config-backed layer with a fixture ConfigProvider. Each sample opens a fresh PAT-authenticated physical session, executes identical SQL, materializes one named row, and closes. Tagged runs apply the same statement-level query tag on both clients and the server checks it on the query POST. Node and the native database handle are warmed. A separate ADBC connection checks the library via GetInfo before warmup. Close includes statement disposal for ADBC. Metrics checks and row verification are outside wall and whole-process client CPU timers. On Windows, the CPU clock can report zero for these short samples. Server handler intervals overlap wall time. The server verifies three requests per sample: explicit PAT login, matching query and session-token logout.",
      pairedStageDeltasMs: {
        configMinusResolved: paired("effectConfig", "effect"),
        nativeMinusConfig: paired("native", "effectConfig"),
        nativeMinusResolved: paired("native", "effect"),
      },
      pairedTimeToRows: {
        effectFaster: differences.filter((difference) => difference > 0).length,
        medianNativeMinusEffectMs: median(differences),
        pairs: samples.length,
      },
      queryTag: queryTag ?? null,
      runtime: {
        arch,
        nativeAdbc: nativeInfo,
        node: version,
        packages: packageVersions,
        platform,
      },
      samples,
      sql,
      summaries,
    },
    null,
    2
  )}\n`
);
