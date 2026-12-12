import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { performance } from "node:perf_hooks";
import { arch, platform, version } from "node:process";
import { pathToFileURL } from "node:url";

import { ManagedRuntime, Redacted } from "effect";

import { createClient } from "../dist/js.js";

const table = "BENCH_INSERT_SQL";
const columns = ["ID", "PAYLOAD"];
const insert = `INSERT INTO "${table}" ("ID", "PAYLOAD") VALUES `;
const rowCount = Number(process.env.BENCH_INSERT_ROWS ?? 128);
const probeOnly = process.env.BENCH_INSERT_PROBE_ONLY === "1";
const compareConnector = process.env.BENCH_CONNECTOR_ARROW === "1";
const compareArray = process.env.BENCH_INSERT_ARRAY === "1";
const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

assert.ok(
  Number.isInteger(rowCount) && rowCount >= 1 && rowCount <= 200_000,
  "insert rows must be between 1 and 200,000"
);

const expectedRecord = (index) => {
  const id = (compareArray ? 9_007_199_254_740_993n : 1n) + BigInt(index);

  const payload =
    compareArray && index % 7 === 1
      ? null
      : `item '${id}' ${createHash("sha256").update(String(id)).digest("hex")}`;

  return [id, payload];
};

const rows = Array.from({ length: rowCount }, (_row, index) =>
  expectedRecord(index)
);

const literals = () =>
  insert +
  rows
    .map(([id, payload]) => {
      const value =
        payload === null ? "NULL" : `'${payload.replaceAll("'", "''")}'`;

      return `(${id}, ${value})`;
    })
    .join(", ");

const bound = () => insert + rows.map(() => "(?, ?)").join(", ");

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { tableFromArrays } = requireAdbc("apache-arrow");

const { AdbcDatabase, IngestMode } = await import(
  pathToFileURL(requireAdbc.resolve("@apache-arrow/adbc-driver-manager")).href
);

const nativeDb = new AdbcDatabase({
  databaseOptions: {
    "adbc.snowflake.sql.client_option.request_timeout": "5s",
    uri: `fake:fake@127.0.0.1:${port}/BENCH_DB/PUBLIC?account=fake&protocol=http`,
  },
  driver: process.env.BENCH_ADBC_LIBRARY,
});

const native = await nativeDb.connect();

const client = createClient({
  account: "emulator",
  asyncExecution: false,
  database: "BENCH_DB",
  schema: "PUBLIC",
  token: "local",
});

const originalFetch = globalThis.fetch;
const origin = `http://127.0.0.1:${port}`;
let connectorSubmission;

globalThis.fetch = (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://emulator.snowflakecomputing.com");

  if (url.pathname === "/queries/v1/query-request") {
    connectorSubmission = init?.body;
  }

  return originalFetch(origin + url.pathname + url.search, init);
};

const options = () => ({ signal: AbortSignal.timeout(20_000) });

const connectorConfig = {
  account: "emulator",
  database: "BENCH_DB",
  schema: "PUBLIC",
  token: "local",
  username: "fake",
};

const openConnector = async () => {
  if (!compareConnector || probeOnly) {
    return;
  }

  const { openSession } = await import("../dist/session-js.js");

  return openSession(connectorConfig, options());
};

const cleanup = () => client.query(`DELETE FROM ${table}`, [], options());

const readRows = () =>
  client.query(
    `SELECT TO_VARCHAR(ID) AS "ID", PAYLOAD FROM ${table} ORDER BY ${table}.ID`,
    [],
    options()
  );

const verifyRows = (actual) => {
  assert.equal(actual.length, rowCount, "verify the full persisted batch");

  for (let index = 0; index < rowCount; index += 1) {
    const [id, payload] = expectedRecord(index);

    const expected = {
      ID: String(id),
      PAYLOAD: payload,
    };

    assert.deepEqual(actual[index], expected);
  }
};

const arrowRows = () =>
  tableFromArrays({
    ID: BigInt64Array.from(rows, ([id]) => id),
    PAYLOAD: rows.map(([, payload]) => payload),
  });

const nativeBind = () => native.execute(`${insert}(?, ?)`, arrowRows());

const nativeIngest = () =>
  native.ingest(table, arrowRows(), { mode: IngestMode.Append });

const probe = async (prepare) => {
  await cleanup();
  let failureMessage;
  let affected;

  try {
    affected = await prepare();
  } catch (error) {
    failureMessage = String(error);
  }

  const stored = await readRows();

  if (failureMessage !== undefined || stored.length !== rowCount) {
    return {
      affected,
      error: failureMessage,
      persistedRows: stored.length,
      supported: false,
    };
  }

  verifyRows(stored);

  return { affected, persistedRows: stored.length, supported: true };
};

const stat = (values) => {
  const sorted = values.toSorted((left, right) => left - right);
  const mid = Math.floor(sorted.length / 2);

  const median =
    sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;

  return { max: sorted.at(-1), median, min: sorted[0] };
};

const affectedColumn = "number of rows inserted";

const nativeLiteral = async () => {
  const statement = await native.createStatement();

  try {
    await statement.setSqlQuery(literals());

    return await statement.executeUpdate();
  } finally {
    await statement.close();
  }
};

const checkNamedDmlRows = (result) => {
  assert.deepEqual(result, [{ [affectedColumn]: BigInt(rowCount) }]);

  return Number(result[0][affectedColumn]);
};

const checkConnectorEnvelope = (result) => {
  const count = BigInt(rowCount);
  assert.equal(result.format, "json");
  assert.equal(result.statementTypeId, 12_544);
  assert.equal(result.numRows, 1);
  assert.deepEqual(result.names, [affectedColumn]);
  assert.equal(result.batches[0].get(0, 0), count);
  assert.equal(result.rowsAffected, count);

  return Number(result.rowsAffected);
};

const metrics = async () => {
  const response = await originalFetch(`${origin}/__bench/metrics`);
  assert.ok(response.ok);

  return response.json();
};

const run = async ({ execute, readCount }) => {
  await cleanup();
  connectorSubmission = undefined;
  const before = await metrics();
  const start = performance.now();
  const response = await execute();
  const wallMs = performance.now() - start;
  const after = await metrics();
  const result = readCount(response);

  const wire =
    compareArray && after.queryRequests > before.queryRequests
      ? {
          arrayBindRequests: after.arrayBindRequests - before.arrayBindRequests,
          requestBodyBytes: after.queryBodyBytes - before.queryBodyBytes,
          sqlBytes: after.querySqlBytes - before.querySqlBytes,
        }
      : {};

  if (compareArray && connectorSubmission !== undefined) {
    assert.equal(wire.requestBodyBytes, Buffer.byteLength(connectorSubmission));
  }

  verifyRows(await readRows());
  assert.equal(result, rowCount, "affected count must match persisted records");
  const httpRequests = after.requests - before.requests;
  const serverHandlerMs = after.handlerMs - before.handlerMs;
  assert.equal(httpRequests, 1, "one write statement over one HTTP request");
  assert.ok(after.bytes > before.bytes, "expected a write response body");

  return {
    affectedRows: result,
    handlerSubtractedMs: wallMs - serverHandlerMs,
    httpRequests,
    responseBytes: after.bytes - before.bytes,
    rowsPerSecond: (rowCount * 1000) / wallMs,
    serverHandlerMs,
    wallMs,
    ...wire,
  };
};

const benchmark = async (connector, effectArrayInsert) => {
  assert.ok(client.insertRows, "build the SQL API JS insertRows façade first");

  const paths = {
    adbcLiteralValues: {
      execute: nativeLiteral,
      readCount: (count) => count,
    },
    sqlApiBoundValues: {
      execute: () =>
        client.insertRows({ columns, rows, table: [table] }, options()),
      readCount: checkNamedDmlRows,
    },
    sqlApiLiteralValues: {
      execute: () => client.query(literals(), [], options()),
      readCount: checkNamedDmlRows,
    },
  };

  if (connector !== undefined) {
    Object.assign(paths, {
      connectorBoundValues: {
        execute: () =>
          connector.insertRows({ columns, rows, table: [table] }, options()),
        readCount: (response) => {
          const request = JSON.parse(connectorSubmission);
          assert.equal(request.sqlText, bound());
          assert.equal(Object.keys(request.bindings).length, rowCount * 2);

          return checkNamedDmlRows(response);
        },
      },
      connectorLiteralValues: {
        execute: () => connector.execute(literals(), [], options()),
        readCount: checkConnectorEnvelope,
      },
    });
  }

  if (compareArray) {
    const readArrayCount = (response) => {
      const request = JSON.parse(connectorSubmission);
      assert.equal(request.sqlText, `${insert}(?, ?)`);
      assert.deepEqual(request.bindings, {
        1: { type: "FIXED", value: rows.map(([id]) => String(id)) },
        2: { type: "TEXT", value: rows.map(([, payload]) => payload) },
      });

      return checkNamedDmlRows(response);
    };

    const input = { columns, rows, table: [table] };
    Object.assign(paths, {
      connectorArrayEffect: {
        execute: effectArrayInsert,
        readCount: readArrayCount,
      },
      connectorArrayJs: {
        execute: () =>
          connector.insertRows(input, { ...options(), bindingMode: "array" }),
        readCount: readArrayCount,
      },
    });
  }

  const names = Object.keys(paths);

  for (const name of names) {
    // oxlint-disable-next-line no-await-in-loop -- Warm each path separately.
    await run(paths[name]);
  }

  const blocks = [];

  const blockCount = compareArray ? names.length * 2 : 8;

  for (let i = 0; i < blockCount; i += 1) {
    const rotation = i % names.length;
    const rotated = [...names.slice(rotation), ...names.slice(0, rotation)];
    const order = i % 2 === 0 ? rotated : rotated.toReversed();
    const block = [];

    for (const name of order) {
      // oxlint-disable-next-line no-await-in-loop -- Do not overlap writes or their verification.
      block.push({ name, ...(await run(paths[name])) });
    }

    blocks.push(block);
  }

  const results = Object.fromEntries(
    names.map((name) => {
      const samples = blocks.flat().filter((sample) => sample.name === name);

      return [
        name,
        {
          affectedRows: stat(samples.map((sample) => sample.affectedRows)),
          handlerSubtractedMs: stat(
            samples.map((sample) => sample.handlerSubtractedMs)
          ),
          httpRequests: stat(samples.map((sample) => sample.httpRequests)),
          ...(samples.every(
            (sample) => sample.requestBodyBytes !== undefined
          ) && {
            arrayBindRequests: stat(
              samples.map((sample) => sample.arrayBindRequests)
            ),
            requestBodyBytes: stat(
              samples.map((sample) => sample.requestBodyBytes)
            ),
            sqlBytes: stat(samples.map((sample) => sample.sqlBytes)),
          }),
          responseBytes: stat(samples.map((sample) => sample.responseBytes)),
          rowsPerSecond: stat(samples.map((sample) => sample.rowsPerSecond)),
          serverHandlerMs: stat(
            samples.map((sample) => sample.serverHandlerMs)
          ),
          wallMs: stat(samples.map((sample) => sample.wallMs)),
        },
      ];
    })
  );

  if (!compareArray) {
    return { blocks, results };
  }

  const pairWith = (baseline, modes) =>
    Object.fromEntries(
      modes.map((name) => {
        const differences = blocks.map((block) => {
          const reference = block.find((sample) => sample.name === baseline);

          const comparison = block.find((sample) => sample.name === name);
          const wallMs = reference.wallMs - comparison.wallMs;

          return {
            handlerSubtractedMs:
              reference.handlerSubtractedMs - comparison.handlerSubtractedMs,
            wallMs,
          };
        });

        return [
          name,
          {
            handlerSubtractedMs: stat(
              differences.map((sample) => sample.handlerSubtractedMs)
            ),
            wallMs: stat(differences.map((sample) => sample.wallMs)),
          },
        ];
      })
    );

  const arrayModes = ["connectorArrayEffect", "connectorArrayJs"];

  return {
    blocks,
    pairedNativeLiteralMinusConnectorMs: pairWith("adbcLiteralValues", [
      ...arrayModes,
      "connectorBoundValues",
      "connectorLiteralValues",
    ]),
    pairedScalarMinusArrayMs: pairWith("connectorBoundValues", arrayModes),
    results,
  };
};

let connector;
let effectRuntime;

try {
  connector = await openConnector();
  let effectArrayInsert;

  if (compareArray && !probeOnly) {
    const { ConnectorSession, insertRows, layer } =
      await import("../dist/session.js");

    effectRuntime = ManagedRuntime.make(
      layer({ ...connectorConfig, token: Redacted.make(connectorConfig.token) })
    );
    await effectRuntime.runPromise(ConnectorSession, options());
    effectArrayInsert = () =>
      effectRuntime.runPromise(
        insertRows({ columns, rows, table: [table] }, { bindingMode: "array" }),
        options()
      );
  }

  const capabilities = probeOnly
    ? {
        adbcArrowBind: await probe(nativeBind),
        adbcArrowIngest: await probe(nativeIngest),
      }
    : undefined;

  const observations = probeOnly
    ? undefined
    : await benchmark(connector, effectArrayInsert);

  console.log(
    JSON.stringify(
      {
        arrayMethodology: compareArray
          ? "The public connector JS and Effect array paths send one VALUES tuple with column-oriented wire bindings. Fakesnow executes the parameter rows individually inside its array-binding handler. Request body sizes are the observed bytes before decoding and exclude headers. SQL byte counts reflect decoded query text. Fourteen rotated blocks follow warmup. Native Node literal writes include statement creation, SQL assignment, execution and statement close. Native Arrow executemany and single-record flattened scalar binds are separate Python DBAPI references with independent persistence checks. Handler-subtracted wall time is a residual and includes transfer and scheduling effects."
          : undefined,
        capabilities,
        connectorMethodology: compareConnector
          ? "The public connector insertRows builds and sends one quoted scalar-bound multi-row VALUES statement per sample. The emitted SQL and binding count are checked after timing. The public connector execute supplies the matching literal path. Both verify the DML acknowledgement and complete persisted values. Node ADBC uses its native literal update call. The matching native scalar-bound SQL runs as a separate Python ADBC reference."
          : undefined,
        methodology:
          "One pre-existing scratch table and the same integer/text records for each path. All literal paths build identical SQL inside timing, and bind construction is timed. Connections are warm. Order-rotated blocks run one verified write per path. Timing includes statement acknowledgement and client work over local Fakesnow HTTP. Server handler time overlaps client-observed wall time and ends when Fakesnow emits its final response body. Response bytes count HTTP response bodies only. Delete, full row verification, and metrics reads are outside timing. BENCH_INSERT_PROBE_ONLY=1 tests native Arrow paths separately because incompatible native IPC can terminate the process. No replay or real Snowflake account.",
        observations,
        rowCount,
        runtime: {
          arch,
          node: version,
          platform,
          ...JSON.parse(process.env.BENCH_PACKAGE_VERSIONS),
        },
        scalarValuesSql: compareConnector ? bound() : undefined,
      },
      null,
      2
    )
  );
} finally {
  try {
    await cleanup();
  } finally {
    try {
      await connector?.close();
      await effectRuntime?.dispose();
      await client.close();
      await native.close();
      await nativeDb.close();
    } finally {
      globalThis.fetch = originalFetch;
    }
  }
}
