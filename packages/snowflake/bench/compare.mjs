import assert from "node:assert/strict";
import { arch, platform, version } from "node:process";

import {
  Context,
  Effect,
  Layer,
  ManagedRuntime,
  Redacted,
  Stream,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { Connection } from "effect/sql/SqlConnection";

import { isAccountIdentifier, snowflakeOrigin } from "../dist/account.js";
import { readSettings } from "../e2e/settings.mjs";
import {
  consumeEffect,
  consumeJs,
  measure,
  summarize,
  verifyPair,
} from "./measure.mjs";

const integerSetting = (name, fallback, minimum, maximum) => {
  const value = Number(process.env[name] ?? fallback);

  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(
      `${name} must be an integer between ${minimum} and ${maximum}`
    );
  }

  return value;
};

const generatedQuery = (rows, payload) =>
  `WITH generated AS (
  SELECT ROW_NUMBER() OVER (ORDER BY SEQ8()) AS N FROM TABLE(GENERATOR(ROWCOUNT => ${rows}))
)
SELECT TO_VARCHAR(N) AS "ID", ${payload} AS "PAYLOAD"
FROM generated ORDER BY N`;

const transport = process.env.SNOWFLAKE_BENCH_TRANSPORT ?? "sql-api";

if (transport !== "sql-api" && transport !== "connector") {
  throw new Error("SNOWFLAKE_BENCH_TRANSPORT must be sql-api or connector");
}

const config = readSettings();

const adbcOrigin = isAccountIdentifier(config.account)
  ? snowflakeOrigin(config.account)
  : undefined;

if (adbcOrigin === undefined) {
  throw new Error("SNOWFLAKE_ACCOUNT must be a valid account identifier");
}

// The Node ADBC manager can treat a drive-qualified Windows library path as a
// URI and pass an empty DSN. The driver parses this credential-free bootstrap
// before applying the explicit authenticator and redacted token.
const adbcUri = `@${new URL(adbcOrigin).host}?authenticator=oauth`;

const username =
  (transport === "connector"
    ? process.env.SNOWFLAKE_USERNAME?.trim()
    : process.env.SNOWFLAKE_USERNAME) || undefined;

if (transport === "connector" && !username) {
  throw new Error("Connector comparison requires SNOWFLAKE_USERNAME");
}

if (config.tokenType === "KEYPAIR_JWT") {
  throw new Error(
    "The comparison requires the same OAUTH or PROGRAMMATIC_ACCESS_TOKEN for both drivers"
  );
}

const trials = integerSetting("SNOWFLAKE_BENCH_TRIALS", 6, 2, 20);

const streamPartitionConcurrency = integerSetting(
  "SNOWFLAKE_BENCH_STREAM_CONCURRENCY",
  1,
  1,
  64
);

const asyncExecution = integerSetting("SNOWFLAKE_BENCH_ASYNC", 0, 0, 1) === 1;
const path = process.env.SNOWFLAKE_BENCH_PATH ?? "effect";

if (transport === "connector" && asyncExecution) {
  throw new Error(
    "SNOWFLAKE_BENCH_ASYNC applies only to the SQL API comparison"
  );
}

if (path !== "effect" && path !== "js") {
  throw new Error("SNOWFLAKE_BENCH_PATH must be effect or js");
}

const streamRows = integerSetting(
  "SNOWFLAKE_BENCH_ROWS",
  100_000,
  1000,
  500_000
);

// Independently hashed blocks resist compression and exercise result partition transfer.
const payload = Array.from(
  { length: 8 },
  (_, index) => `SHA2(TO_VARCHAR(N) || ':${index}', 256)`
).join(" || ");

const workloads = [
  {
    name: "short-query",
    rows: 1,
    sql: `SELECT '1' AS "ID", 'snowflake-benchmark' AS "PAYLOAD"`,
    streamed: false,
  },
  {
    name: "large-stream",
    rows: streamRows,
    sql: generatedQuery(streamRows, payload),
    streamed: true,
  },
];

// Resolve the built workspace package directly so the benchmark adds no dependency to snowflake.
const { SnowflakeClient: AdbcClient } =
  await import("../../effect-snowflake/dist/index.js");

const sqlApiSettings = {
  ...config,
  asyncExecution,
  streamPartitionConcurrency,
  timeout: 60,
};

const sessionSettings = {
  ...config,
  parameters: { STATEMENT_TIMEOUT_IN_SECONDS: 60, USE_CACHED_RESULT: false },
  streamChunkConcurrency: streamPartitionConcurrency,
  username,
};

const reservedConnection = Layer.effect(
  Connection,
  Effect.gen(function* reserveAdbc() {
    const sql = yield* SqlClient;
    const connection = yield* sql.reserve;
    yield* connection.execute(
      "ALTER SESSION SET USE_CACHED_RESULT = FALSE, STATEMENT_TIMEOUT_IN_SECONDS = 60",
      []
    );

    return connection;
  })
).pipe(
  Layer.provide(
    AdbcClient.layer({
      account: config.account,
      authenticator: config.tokenType === "OAUTH" ? "auth_oauth" : "auth_pat",
      database: config.database,
      databaseOptions: {
        "adbc.snowflake.sql.client_option.login_timeout": Redacted.make("30s"),
        "adbc.snowflake.sql.client_option.request_timeout":
          Redacted.make("60s"),
        uri: Redacted.make(adbcUri),
      },
      driver: process.env.SNOWFLAKE_ADBC_DRIVER || undefined,
      maxConnections: 1,
      role: config.role,
      schema: config.schema,
      token: Redacted.make(config.token),
      username,
      warehouse: config.warehouse,
    })
  )
);

const adbcRuntime = ManagedRuntime.make(reservedConnection);

const adbcDriver = (connection) => ({
  query: (text) => connection.execute(text, []),
  stream: (text) => connection.executeStream(text, []),
});

const deadline = 90_000;

const runEffect = (runtime, service, adapt) => {
  const query = (text) =>
    runtime.runPromise(
      service.pipe(Effect.flatMap((driver) => adapt(driver).query(text))),
      { signal: AbortSignal.timeout(deadline) }
    );

  const consume = (workload, accept) =>
    runtime.runPromise(
      service.pipe(
        Effect.flatMap((driver) =>
          consumeEffect(workload, adapt(driver), accept)
        )
      ),
      { signal: AbortSignal.timeout(deadline) }
    );

  return { consume, query };
};

const nativeEffect = async () => {
  if (transport === "connector") {
    const { layer } = await import("../dist/session-sql.js");

    const runtime = ManagedRuntime.make(
      layer({ ...sessionSettings, token: Redacted.make(config.token) })
    );

    return {
      ...runEffect(runtime, SqlClient, (sql) => ({
        query: (text) => sql.unsafe(text),
        stream: (text) => sql.unsafe(text).stream,
      })),
      close: () => runtime.dispose(),
    };
  }

  const { layer, SnowflakeClient } = await import("../dist/client.js");

  const runtime = ManagedRuntime.make(
    layer({ ...sqlApiSettings, token: Redacted.make(config.token) })
  );

  return {
    ...runEffect(runtime, SnowflakeClient, (driver) => driver),
    close: () => runtime.dispose(),
  };
};

const openNativeJs = async () => {
  if (transport === "connector") {
    const { openSession } = await import("../dist/session-js.js");

    return openSession(sessionSettings, {
      signal: AbortSignal.timeout(deadline),
    });
  }

  const { createClient } = await import("../dist/js.js");

  return createClient(sqlApiSettings);
};

const nativeJs = async () => {
  const client = await openNativeJs();

  const query = (text) =>
    client.query(text, undefined, { signal: AbortSignal.timeout(deadline) });

  const stream = (text) =>
    client.stream(text, undefined, { signal: AbortSignal.timeout(deadline) });

  return {
    close: client.close,
    consume: (workload, accept) =>
      consumeJs(workload, { query, stream }, accept),
    query,
  };
};

const identitySql = `SELECT CURRENT_ACCOUNT() AS "ACCOUNT", CURRENT_USER() AS "USERNAME",
CURRENT_ROLE() AS "ROLE", CURRENT_WAREHOUSE() AS "WAREHOUSE",
CURRENT_DATABASE() AS "DATABASE", CURRENT_SCHEMA() AS "SCHEMA"`;

const adbcEffect = runEffect(adbcRuntime, Connection, adbcDriver);

const streamAdbcJs = (text) =>
  Stream.toAsyncIterable(
    Stream.unwrap(
      adbcRuntime.contextEffect.pipe(
        Effect.map((context) =>
          adbcDriver(Context.get(context, Connection)).stream(text)
        )
      )
    ).pipe(
      Stream.interruptWhen(
        Effect.delay(
          Effect.fail(new Error("ADBC stream exceeded the benchmark deadline")),
          deadline
        )
      )
    )
  );

const runAdbc =
  path === "effect"
    ? adbcEffect.consume
    : (workload, accept) =>
        consumeJs(
          workload,
          { query: adbcEffect.query, stream: streamAdbcJs },
          accept
        );

const native = await (path === "effect" ? nativeEffect() : nativeJs());
const runNative = native.consume;
const nativeName = transport === "connector" ? "connector" : "sqlApi";
const drivers = { adbc: runAdbc, [nativeName]: runNative };

const transportMethodology =
  transport === "connector"
    ? {
        resultFormat: "Snowflake connector Arrow IPC",
        statementTimeoutSeconds: 60,
        streamChunkConcurrency: streamPartitionConcurrency,
        transport,
      }
    : { asyncExecution, streamPartitionConcurrency };

try {
  const nativeIdentity = await native.query(identitySql);
  const adbcIdentity = await adbcEffect.query(identitySql);
  assert.deepEqual(
    nativeIdentity,
    adbcIdentity,
    "drivers must target the same account, user, role, warehouse, database, and schema"
  );

  const results = [];

  for (const workload of workloads) {
    // Warm both paths once per workload, then reverse order in every other pair.
    // oxlint-disable-next-line no-await-in-loop -- Only one driver may execute at a time.
    const warmNative = await measure(workload, (accept) =>
      runNative(workload, accept)
    );

    // oxlint-disable-next-line no-await-in-loop -- Only one driver may execute at a time.
    const warmAdbc = await measure(workload, (accept) =>
      runAdbc(workload, accept)
    );

    verifyPair(warmNative, warmAdbc);

    const samples = { adbc: [], [nativeName]: [] };
    const pairs = [];

    for (let trial = 0; trial < trials; trial += 1) {
      const order =
        trial % 2 === 0 ? ["adbc", nativeName] : [nativeName, "adbc"];

      const pair = { order, trial: trial + 1 };

      for (const driver of order) {
        // oxlint-disable-next-line no-await-in-loop -- Keep the measured trials sequential.
        const sample = await measure(workload, (accept) =>
          drivers[driver](workload, accept)
        );

        samples[driver].push(sample);
        pair[driver] = sample;
      }

      verifyPair(pair.adbc, pair[nativeName]);
      verifyPair(pair[nativeName], warmNative);
      pairs.push(pair);
    }

    results.push({
      adbc: summarize(samples.adbc),
      pairs,
      rows: workload.rows,
      [nativeName]: summarize(samples[nativeName]),
      workload: workload.name,
    });
  }

  console.log(
    JSON.stringify(
      {
        methodology: {
          ...transportMethodology,
          cache: "Snowflake persisted result reuse disabled for both drivers",
          includesJsFacadeOverhead: path === "js",
          memory:
            "Sampled peak process RSS above the beginning of each trial. Both drivers share the process and allocator, so this is not isolated driver memory.",
          path,
          streaming:
            path === "effect"
              ? "Both Effect streams use the same chunk consumer"
              : `Both drivers use for-await-of, with the ${transport === "connector" ? "connector" : "SQL API"} JS facade and an ADBC Effect-to-async-iterator adapter`,
          time: "Client wall time including consumption and matching SHA-256 validation work",
          warmup:
            "One execution of each workload per driver, outside reported samples",
        },
        results,
        runtime: {
          arch,
          gcBetweenSamples: globalThis.gc !== undefined,
          node: version,
          platform,
        },
      },
      null,
      2
    )
  );
} finally {
  await Promise.all([native.close(), adbcRuntime.dispose()]);
}
