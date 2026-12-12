import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import { verifyBoundIpc } from "./ipc-consumer.mjs";
import { missingSettings, readSettings } from "./settings.mjs";

const missing = missingSettings();
const enabled = process.env.SNOWFLAKE_E2E;

const skip =
  enabled === "0" ||
  (enabled !== "1" && missing.length > 0
    ? `Missing live Snowflake settings: ${missing.join(", ")}`
    : false);

const openClient = async (context, config = readSettings()) => {
  const { createClient } = await import("../dist/js.js");
  const client = createClient({ ...config, timeout: 30 });
  context.after(() => client.close());

  return client;
};

const verifyHandles = (handles) => {
  assert.equal(handles.length, 2);
  assert.equal(new Set(handles).size, 2);

  for (const handle of handles) {
    assert.match(handle, /^[a-z\d-]+$/iu);
  }
};

const readConnectorSettings = () => {
  const config = readSettings();
  const username = process.env.SNOWFLAKE_USERNAME;
  assert.ok(username?.trim(), "Connector login requires SNOWFLAKE_USERNAME");

  return { ...config, username };
};

const columnTypes = (columns) =>
  columns.map(({ name, type, precision, scale }) => [
    name,
    type.toLowerCase(),
    precision,
    scale,
  ]);

const readSessionId = async (connection, signal) => {
  const rows = await connection.queryValues(
    "SELECT CURRENT_SESSION()::VARCHAR",
    undefined,
    { signal }
  );

  assert.equal(rows.length, 1);
  const [[id]] = rows;

  assert.match(id, /^\d+$/u);

  return id;
};

test(
  "geospatial columns retain GeoJSON coordinates and EWKB SRID in Arrow and JSON",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    const { openSession } = await import("../dist/session-js.js");
    const request = { signal: context.signal };

    const parameters = {
      ...config.parameters,
      GEOGRAPHY_OUTPUT_FORMAT: "GeoJSON",
      GEOMETRY_OUTPUT_FORMAT: "EWKB",
    };

    const sql = `
      WITH places AS (SELECT TO_GEOGRAPHY(?) AS G, TO_GEOMETRY(?) AS P)
      SELECT G, P, ST_ASEWKB(P) AS REFERENCE_BYTES, NULL::GEOGRAPHY AS MISSING FROM places
    `;

    const bindings = ["POINT(1.25 -2.5)", "SRID=3857;POINT(1.25 -2.5)"];

    const verify = async (resultFormat) => {
      const session = await openSession(
        { ...config, parameters, resultFormat },
        request
      );

      context.after(session.close);
      const result = await session.execute(sql, bindings, request);
      assert.equal(result.format, resultFormat);
      assert.equal(result.numRows, 1);
      const batch = result.batches.find((item) => item.numRows === 1);
      assert.ok(batch);
      assert.deepEqual(JSON.parse(batch.get(0, 0)), {
        coordinates: [1.25, -2.5],
        type: "Point",
      });
      const bytes = batch.get(0, 1);
      assert.ok(bytes instanceof Uint8Array);
      assert.deepEqual(bytes, batch.get(0, 2));
      assert.equal(bytes.byteLength, 25);

      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength
      );

      const littleEndian = bytes[0] === 1;
      assert.equal(view.getUint32(1, littleEndian), 0x20_00_00_01);
      assert.equal(view.getUint32(5, littleEndian), 3857);
      assert.equal(batch.get(0, 3), null);
      context.diagnostic(
        `${resultFormat} geospatial columns: ${JSON.stringify(result.columns)}`
      );
    };

    await verify("arrow");
    await verify("json");
  }
);

test(
  "UUID casts return the warehouse spelling through Arrow, connector JSON and the SQL API",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    const { openSession } = await import("../dist/session-js.js");
    const request = { signal: context.signal };

    const sql =
      "WITH item AS (SELECT ?::UUID AS U, ?::UUID AS NIL) SELECT U, U::VARCHAR AS DISPLAY, NIL, NULL::UUID AS MISSING FROM item";

    const input = "F353CA91-4FC5-49F2-9B9E-304F83D11914";
    const nil = "00000000-0000-0000-0000-000000000000";
    const bindings = [input, nil];
    const api = await openClient(context, config);
    const apiRows = await api.queryValues(sql, bindings, request);
    assert.equal(apiRows.length, 1);
    const [[value, display, nilValue, nullUuid]] = apiRows;
    assert.equal(value.toLowerCase(), input.toLowerCase());
    assert.equal(value, display);
    assert.equal(nilValue, nil);
    assert.equal(nullUuid, null);

    const check = async (resultFormat) => {
      const session = await openSession({ ...config, resultFormat }, request);
      context.after(session.close);
      const result = await session.execute(sql, bindings, request);
      assert.equal(result.format, resultFormat);
      assert.equal(result.numRows, 1);
      assert.deepEqual(
        result.columns.map((column) => column.name),
        ["U", "DISPLAY", "NIL", "MISSING"]
      );
      context.diagnostic(
        `${resultFormat} UUID result metadata: ${JSON.stringify(result.columns[0])}`
      );

      const rows = result.batches.flatMap((batch) =>
        Array.from({ length: batch.numRows }, (_unused, row) =>
          result.names.map((_name, column) => batch.get(row, column))
        )
      );

      assert.deepEqual(rows, apiRows);
    };

    await check("arrow");
    await check("json");
  }
);

test(
  "the connector and SQL API return numeric vectors from a bound JSON array",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    const { openSession } = await import("../dist/session-js.js");
    const request = { signal: context.signal };
    const session = await openSession(config, request);
    context.after(session.close);
    const api = await openClient(context, config);

    const sql =
      "SELECT PARSE_JSON(?)::VECTOR(INT, 2) AS I, PARSE_JSON(?)::VECTOR(FLOAT, 3) AS F, NULL::VECTOR(INT, 2) AS N";

    const ints = [-2_147_483_648, 2_147_483_647];
    const floats = [-1.25, 0, 1024.5];
    const binds = [JSON.stringify(ints), JSON.stringify(floats)];

    const results = await Promise.all([
      session.queryValues(sql, binds, request),
      api.queryValues(sql, binds, request),
    ]);

    for (const rows of results) {
      assert.deepEqual(rows, [[ints, floats, null]]);
    }
  }
);

test(
  "connector and SQL API DECFLOAT values round-trip exactly through the warehouse",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    const { openSession } = await import("../dist/session-js.js");
    const request = { signal: context.signal };
    const session = await openSession(config, request);
    context.after(session.close);
    const sqlApi = await openClient(context, config);

    const sql =
      "SELECT ?::DECFLOAT AS SMALL_VALUE, ?::DECFLOAT AS LARGE_VALUE, NULL::DECFLOAT AS MISSING";

    const small = "-1.2345678901234567890123456789012345678e-4000";
    const large = "9.8765432109876543210987654321098765432e4000";

    const bindings = [small, large].map((value) => ({
      type: "DECFLOAT",
      value,
    }));

    const [nativeRows, apiRows] = await Promise.all([
      session.queryValues(sql, bindings, request),
      sqlApi.queryValues(sql, bindings, request),
    ]);

    const decimalText = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/iu;

    for (const rows of [nativeRows, apiRows]) {
      assert.equal(rows.length, 1);
      assert.equal(rows[0].length, 3);
      assert.match(rows[0][0], decimalText);
      assert.match(rows[0][1], decimalText);
      assert.equal(rows[0][2], null);
    }

    // Snowflake compares the exact returned values despite textual differences
    // between a connector's Arrow conversion and the SQL API JSON response.
    const equality =
      "SELECT ?::DECFLOAT = ?::DECFLOAT, ?::DECFLOAT = ?::DECFLOAT, ?::DECFLOAT = ?::DECFLOAT, ?::DECFLOAT = ?::DECFLOAT";

    const compare = [
      nativeRows[0][0],
      small,
      nativeRows[0][1],
      large,
      apiRows[0][0],
      small,
      apiRows[0][1],
      large,
    ];

    assert.deepEqual(await sqlApi.queryValues(equality, compare, request), [
      [true, true, true, true],
    ]);
    let recorded = false;

    for await (const chunk of session.streamArrowIpc(sql, bindings, request)) {
      context.diagnostic(
        `Snowflake reported connector column types ${chunk.columns.map((column) => column.type).join(", ")}`
      );
      recorded = true;
    }

    assert.ok(recorded, "expected Arrow metadata for the DECFLOAT projection");
  }
);

test(
  "connector intervals retain exact counts and SQL API intervals preserve their wire text",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const config = readConnectorSettings();
    const request = { signal: context.signal };

    const sql = `SELECT
      CAST(? AS INTERVAL YEAR(2) TO MONTH) AS M,
      INTERVAL '-0 00:00:00.000000001' DAY(2) TO SECOND(9) AS N,
      INTERVAL '400000 00:00:00.000000001' DAY(9) TO SECOND(9) AS W,
      CAST(NULL AS INTERVAL YEAR TO MONTH) AS EMPTY_MONTHS,
      CAST(NULL AS INTERVAL DAY TO SECOND) AS EMPTY_NANOS`;

    const bindings = ["-1-08"];
    const wide = 400_000n * 86_400n * 1_000_000_000n + 1n;
    const expected = ["-20", "-1", String(wide), null, null];
    const api = await openClient(context, config);

    const handle = await api.submitStatement(
      `WITH sample AS (${sql}) SELECT sample.*, M::VARCHAR AS MF, N::VARCHAR AS NF, W::VARCHAR AS WF FROM sample`,
      bindings,
      request
    );

    const batches = await Array.fromAsync(
      api.streamResultBatches(handle, request)
    );

    const raw = batches.flatMap((batch) => batch.rows);
    assert.equal(raw.length, 1);
    assert.deepEqual(await api.getResultValues(handle, request), raw);
    const [row] = raw;

    for (const [index, count] of expected.slice(0, 3).entries()) {
      const formatted = row[index + 5];
      assert.match(formatted, /^[+-]/u);
      assert.ok(row[index] === count || row[index] === formatted);
    }

    assert.deepEqual(row.slice(3, 5), [null, null]);

    const checkFormat = async (resultFormat) => {
      const session = await openSession({ ...config, resultFormat }, request);
      context.after(session.close);
      const result = await session.execute(sql, bindings, request);
      assert.equal(result.format, resultFormat);
      assert.equal(result.numRows, 1);
      assert.deepEqual(result.names, [
        "M",
        "N",
        "W",
        "EMPTY_MONTHS",
        "EMPTY_NANOS",
      ]);
      const batch = result.batches.find((part) => part.numRows > 0);
      assert.ok(batch);
      assert.deepEqual(
        result.names.map((_, column) => batch.get(0, column)),
        expected
      );
    };

    await checkFormat("arrow");
    await checkFormat("json");
  }
);

test(
  "a Snowflake JSON session returns typed booleans and preserves their text aliases",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const request = { signal: context.signal };

    const session = await openSession(
      { ...readConnectorSettings(), resultFormat: "json" },
      request
    );

    context.after(session.close);

    const result = await session.execute(
      "SELECT ?::BOOLEAN AS T, ?::BOOLEAN AS F, NULL::BOOLEAN AS N, '1'::VARCHAR AS S",
      [true, false],
      request
    );

    assert.equal(result.format, "json");
    assert.equal(result.numRows, 1);
    assert.deepEqual(result.names, ["T", "F", "N", "S"]);
    const batch = result.batches.find((part) => part.numRows > 0);
    assert.ok(batch);
    assert.deepEqual(
      result.names.map((_, column) => batch.get(0, column)),
      [true, false, null, "1"]
    );
  }
);

test(
  "the connector session agrees with the SQL API on exact bound values",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    const { openSession } = await import("../dist/session-js.js");
    const request = { signal: context.signal };
    const session = await openSession(config, request);
    context.after(session.close);
    const sqlApi = await openClient(context, config);

    const sql =
      'SELECT ?::NUMBER(38,0) AS "ID", ?::NUMBER(30,4) AS "AMOUNT", ?::BINARY AS "BYTES", NULL::VARCHAR AS "NOTE"';

    const binds = [
      9_007_199_254_740_993n,
      { type: "FIXED", value: "-9876543210123456789.0123" },
      Uint8Array.of(0, 255),
    ];

    const rows = await session.queryValues(sql, binds, request);
    assert.deepEqual(rows, [[binds[0], binds[1].value, binds[2], null]]);
    assert.deepEqual(rows, await sqlApi.queryValues(sql, binds, request));
    await verifyBoundIpc(session, context.signal);

    const temporalSql = `SELECT
      '1969-12-31'::DATE AS D,
      '23:59:59.999999999'::TIME(9) AS T,
      '1969-12-31 23:59:59.999999999'::TIMESTAMP_NTZ(9) AS N,
      TO_TIMESTAMP_LTZ(123456789, 9) AS L,
      '1970-01-01 05:30:00.000000001 +05:30'::TIMESTAMP_TZ(9) AS Z`;

    const temporal = await session.queryValues(temporalSql, undefined, request);
    assert.deepEqual(temporal, [
      [
        "-1",
        "86399.999999999",
        "-0.000000001",
        "0.123456789",
        "0.000000001 1770",
      ],
    ]);
    assert.deepEqual(
      temporal,
      await sqlApi.queryValues(temporalSql, undefined, request)
    );
  }
);

test(
  "completed queries report SUCCESS and retain their tags in warehouse history",
  {
    skip:
      skip ||
      process.env.SNOWFLAKE_E2E_SESSION !== "1" ||
      (!process.env.SNOWFLAKE_DATABASE?.trim() &&
        "Set SNOWFLAKE_DATABASE for INFORMATION_SCHEMA"),
    timeout: 60_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    const { openSession } = await import("../dist/session-js.js");
    const suffix = randomUUID();
    const sessionTag = `effect-e2e-session-${suffix}`;
    const statementTag = `effect-e2e-statement-${suffix}`;
    const request = { signal: context.signal };

    const session = await openSession(
      {
        ...config,
        parameters: { ...config.parameters, QUERY_TAG: sessionTag },
      },
      request
    );

    context.after(session.close);
    const sql = "SELECT 'query tag probe' AS VALUE";

    const tagged = await session.execute(sql, [], {
      ...request,
      queryTag: statementTag,
    });

    const inherited = await session.execute(sql, [], request);
    const ids = [tagged.queryId, inherited.queryId];
    verifyHandles(ids);
    assert.equal(tagged.numRows, 1);
    assert.equal(inherited.numRows, 1);

    const history = `
      SELECT QUERY_ID, QUERY_TAG
      FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(
        RESULT_LIMIT => 100, INCLUDE_CLIENT_GENERATED_STATEMENT => TRUE
      ))
      WHERE QUERY_ID IN (?, ?)`;

    const deadline = AbortSignal.timeout(25_000);
    const signal = AbortSignal.any([context.signal, deadline]);

    try {
      for (;;) {
        // oxlint-disable-next-line no-await-in-loop -- History may become visible after statement completion.
        const rows = await session.query(history, ids, { signal });
        assert.ok(rows.length <= ids.length);

        if (rows.length === ids.length) {
          assert.deepEqual(
            new Map(
              rows.map(({ QUERY_ID, QUERY_TAG }) => [QUERY_ID, QUERY_TAG])
            ),
            new Map([
              [tagged.queryId, statementTag],
              [inherited.queryId, sessionTag],
            ])
          );

          break;
        }

        // oxlint-disable-next-line no-await-in-loop -- Limit warehouse history requests while waiting.
        await delay(500, undefined, { signal });
      }
    } catch (error) {
      if (deadline.aborted && !context.signal.aborted) {
        throw new Error(
          "Both connector query IDs did not appear in session history within 25 seconds",
          { cause: error }
        );
      }

      throw error;
    }

    assert.deepEqual(
      await Promise.all(ids.map((id) => session.getQueryStatus(id, request))),
      ["SUCCESS", "SUCCESS"]
    );
  }
);

test(
  "the warehouse records caller cancellation of a running connector query",
  {
    skip:
      skip ||
      process.env.SNOWFLAKE_E2E_SESSION !== "1" ||
      (!process.env.SNOWFLAKE_DATABASE?.trim() &&
        "Set SNOWFLAKE_DATABASE for INFORMATION_SCHEMA"),
    timeout: 90_000,
  },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const config = readConnectorSettings();
    const observer = await openClient(context, config);

    const signal = AbortSignal.any([
      context.signal,
      AbortSignal.timeout(70_000),
    ]);

    const request = { signal };
    const tag = `effect-cancellation-${randomUUID()}`;

    const session = await openSession(
      {
        ...config,
        parameters: {
          ...config.parameters,
          QUERY_TAG: tag,
          STATEMENT_TIMEOUT_IN_SECONDS: 45,
        },
      },
      request
    );

    context.after(session.close);
    const id = await readSessionId(session, signal);
    const sql = "SELECT COUNT(*) FROM TABLE(GENERATOR(TIMELIMIT => 30))";

    // readSessionId checks that id contains only decimal digits.
    const history = `
      SELECT QUERY_ID, LOWER(EXECUTION_STATUS) AS STATUS, ERROR_MESSAGE
      FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(SESSION_ID => ${id}, RESULT_LIMIT => 100))
      WHERE QUERY_TAG = ? AND QUERY_TEXT = ?`;

    const waitFor = async (accept) => {
      while (true) {
        // oxlint-disable-next-line no-await-in-loop -- Each history read determines whether the next is needed.
        const rows = await observer.query(history, [tag, sql], request);
        assert.ok(
          rows.length <= 1,
          "the connector submitted the statement more than once"
        );
        const [row] = rows;

        if (row && accept(row)) {
          return row.QUERY_ID;
        }

        if (row) {
          assert.ok(
            ["resuming_warehouse", "running", "queued", "blocked"].includes(
              row.STATUS
            ),
            `unexpected terminal query status ${row.STATUS}`
          );
        }

        // oxlint-disable-next-line no-await-in-loop -- Space successive warehouse queries apart.
        await delay(250, undefined, { signal });
      }
    };

    // Establish the observer's database context before starting the timed query.
    assert.deepEqual(await observer.query(history, [tag, sql], request), []);
    const stop = new AbortController();
    const reason = new Error("warehouse cancellation test");

    const completion = Promise.allSettled([
      session.query(sql, undefined, {
        signal: AbortSignal.any([signal, stop.signal]),
      }),
    ]);

    try {
      const queryId = await waitFor((row) => row.STATUS === "running");
      assert.equal(
        await session.getQueryStatus(queryId, {
          signal: AbortSignal.any([signal, AbortSignal.timeout(5000)]),
        }),
        "RUNNING"
      );
      stop.abort(reason);
      const [outcome] = await completion;
      assert.equal(outcome.status, "rejected");
      assert.equal(outcome.reason, reason);

      const cancelledId = await waitFor((row) =>
        /SQL execution cancel[l]?ed/iu.test(row.ERROR_MESSAGE ?? "")
      );

      assert.equal(cancelledId, queryId);
    } finally {
      stop.abort(reason);
      await completion;
    }
  }
);

test(
  "submits a bound SELECT asynchronously and reads its existing result",
  { skip: skip || process.env.SNOWFLAKE_E2E_SESSION !== "1", timeout: 30_000 },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const call = { signal: context.signal };
    const session = await openSession(readConnectorSettings(), call);
    context.after(session.close);

    const id = await session.submitAsync(
      "SELECT ?::NUMBER(38, 0) AS ID, ?::VARCHAR AS LABEL",
      [9_007_199_254_740_993n, "async result"],
      call
    );

    const result = await session.getResultsFromQueryId(id, call);
    assert.equal(await session.getQueryStatus(id, call), "SUCCESS");
    assert.equal(result.queryId, id);
    assert.deepEqual(result.names, ["ID", "LABEL"]);
    assert.equal(result.numRows, 1);
    assert.equal(result.batches[0].get(0, 0), 9_007_199_254_740_993n);
    assert.equal(result.batches[0].get(0, 1), "async result");
  }
);

test(
  "restores a completed SELECT by its existing query ID",
  { skip: skip || process.env.SNOWFLAKE_E2E_SESSION !== "1", timeout: 30_000 },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const call = { signal: context.signal };
    const session = await openSession(readConnectorSettings(), call);
    context.after(session.close);

    const original = await session.execute(
      "SELECT 9007199254740993 AS ID, 'query restore' AS LABEL",
      undefined,
      call
    );

    const restored = await session.getResultsFromQueryId(
      original.queryId,
      call
    );

    assert.equal(restored.queryId, original.queryId);
    assert.equal(restored.numRows, 1);
    assert.deepEqual(restored.names, ["ID", "LABEL"]);
    assert.deepEqual(
      columnTypes(restored.columns),
      columnTypes(original.columns)
    );
    assert.equal(restored.batches[0].get(0, 0), 9_007_199_254_740_993n);
    assert.equal(restored.batches[0].get(0, 1), "query restore");
  }
);

test(
  "describing a bound SELECT preserves the result column order, precision and duplicate labels",
  { skip: skip || process.env.SNOWFLAKE_E2E_SESSION !== "1", timeout: 90_000 },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const call = { signal: context.signal };
    const session = await openSession(readConnectorSettings(), call);
    context.after(session.close);
    const sql = 'SELECT ?::NUMBER(20,4) AS "DUP", ?::VARCHAR AS "DUP"';
    const binds = ["1.5000", "description"];
    const description = await session.describe(sql, binds, call);
    const result = await session.execute(sql, binds, call);

    assert.deepEqual(
      columnTypes(description.columns),
      columnTypes(result.columns)
    );
    assert.deepEqual(
      description.columns.map(({ name }) => name),
      ["DUP", "DUP"]
    );
    assert.equal(description.columns[0].precision, 20);
    assert.equal(description.columns[0].scale, 4);
    assert.ok(description.queryId);

    if (description.numberOfBinds !== undefined) {
      assert.equal(description.numberOfBinds, 2);
    }
  }
);

test(
  "structured OBJECT and MAP fields survive a warehouse describe and JSON query",
  {
    skip: skip || process.env.SNOWFLAKE_E2E_SESSION_STRUCTURED !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const call = { signal: context.signal };
    const config = readConnectorSettings();

    const session = await openSession(
      {
        ...config,
        parameters: {
          ...config.parameters,
          ENABLE_STRUCTURED_TYPES_IN_CLIENT_RESPONSE: true,
        },
        resultFormat: "json",
      },
      call
    );

    context.after(session.close);

    const sql = `SELECT
      PARSE_JSON(?)::OBJECT("Case Sensitive" ARRAY(NUMBER(20,4))) AS PAYLOAD,
      PARSE_JSON(?)::MAP(VARCHAR, NUMBER(20,4)) AS RATES`;

    const binds = ['{"Case Sensitive":[1.25,null]}', '{"a":-4.125}'];
    const description = await session.describe(sql, binds, call);
    const result = await session.execute(sql, binds, call);

    for (const columns of [description.columns, result.columns]) {
      const [object, map] = columns;
      assert.equal(object.name, "PAYLOAD");
      assert.equal(object.fields.length, 1);
      const [array] = object.fields;
      assert.equal(array.name, "Case Sensitive");
      assert.equal(array.type.toUpperCase(), "ARRAY");
      assert.equal(array.fields.length, 1);
      assert.equal(map.name, "RATES");
      assert.equal(map.fields.length, 2);
      assert.match(map.fields[0].type.toUpperCase(), /^(?:TEXT|VARCHAR)$/u);

      for (const decimal of [array.fields[0], map.fields[1]]) {
        assert.equal(decimal.precision, 20);
        assert.equal(decimal.scale, 4);
        assert.ok(Object.isFrozen(decimal));
      }
    }

    assert.equal(result.numRows, 1);
    const [batch] = result.batches;
    assert.deepEqual(JSON.parse(batch.get(0, 0)), {
      "Case Sensitive": [1.25, null],
    });
    assert.deepEqual(JSON.parse(batch.get(0, 1)), { a: -4.125 });
  }
);

test(
  "native Arrow preserves nested decimal scale, integer precision and MAP keys on a warehouse",
  {
    skip: skip || process.env.SNOWFLAKE_E2E_SESSION_STRUCTURED !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const { openSession } = await import("../dist/session-js.js");
    const config = readConnectorSettings();
    const call = { signal: context.signal };

    const session = await openSession(
      {
        ...config,
        parameters: {
          ...config.parameters,
          ENABLE_STRUCTURED_TYPES_IN_CLIENT_RESPONSE: true,
          ENABLE_STRUCTURED_TYPES_NATIVE_ARROW_FORMAT: true,
          FORCE_ENABLE_STRUCTURED_TYPES_NATIVE_ARROW_FORMAT: true,
        },
        resultFormat: "arrow",
      },
      call
    );

    context.after(session.close);

    const result = await session.execute(
      `SELECT
        PARSE_JSON(?)::OBJECT("Case Sensitive" ARRAY(NUMBER(20,4))) AS PAYLOAD,
        PARSE_JSON(?)::MAP(VARCHAR, NUMBER(38,0)) AS COUNTS,
        PARSE_JSON('[]')::ARRAY(VARCHAR) AS EMPTY_LIST,
        NULL::MAP(VARCHAR, NUMBER) AS NULL_MAP`,
      ['{"Case Sensitive":[1.25,null]}', '{"__proto__":9007199254740993}'],
      call
    );

    assert.equal(result.format, "arrow");
    assert.equal(result.numRows, 1);
    const batch = result.batches.find((part) => part.numRows > 0);
    assert.deepEqual(batch.get(0, 0), { "Case Sensitive": ["1.2500", null] });
    assert.deepEqual(
      batch.get(0, 1),
      new Map([["__proto__", 9_007_199_254_740_993n]])
    );
    assert.deepEqual(batch.get(0, 2), []);
    assert.equal(batch.get(0, 3), null);
  }
);

test(
  "the pool reuses idle sessions and keeps simultaneous borrows on distinct Snowflake sessions",
  {
    skip: skip || process.env.SNOWFLAKE_E2E_SESSION !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const { openPool } = await import("../dist/session-js.js");

    const call = {
      signal: AbortSignal.any([context.signal, AbortSignal.timeout(60_000)]),
    };

    const pool = await openPool(
      readConnectorSettings(),
      { maxConnections: 2 },
      call
    );

    context.after(pool.close);
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();

    const reused = await pool.withSession(readSessionId, call);
    assert.equal(await pool.withSession(readSessionId, call), reused);

    const pinned = pool.withSession(async (connection, signal) => {
      const id = await readSessionId(connection, signal);
      entered.resolve(id);
      await release.promise;
      assert.equal(await readSessionId(connection, signal), id);

      return id;
    }, call);

    try {
      const first = await Promise.race([entered.promise, pinned]);

      const other = await pool.withSession(async (connection, signal) => {
        const id = await readSessionId(connection, signal);
        assert.equal(await readSessionId(connection, signal), id);

        return id;
      }, call);

      assert.equal(first, reused);
      assert.notEqual(other, first);
    } finally {
      release.resolve();
      await pinned;
    }
  }
);

test(
  "the connector commits and rolls back bound DML on one temporary table",
  {
    skip:
      enabled === "0" ||
      process.env.SNOWFLAKE_E2E_SESSION !== "1" ||
      process.env.SNOWFLAKE_E2E_DML !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readConnectorSettings();
    assert.ok(
      config.database?.trim() && config.schema?.trim(),
      "Set a scratch database and schema for DML"
    );
    const { openSession } = await import("../dist/session-js.js");
    const call = { signal: context.signal };
    const session = await openSession(config, call);
    context.after(session.close);
    const tableName = `CONNECTOR_TX_${randomUUID().replaceAll("-", "")}`;
    const table = `"${tableName}"`;
    const insert = `INSERT INTO ${table} (ID) VALUES (?)`;
    const select = `SELECT ID FROM ${table} ORDER BY ID`;
    await session.execute(
      `CREATE TEMPORARY TABLE ${table} (ID NUMBER(38,0), "raw bytes" BINARY, AT_TIME TIMESTAMP_NTZ(9), AMOUNT NUMBER(20,4))`,
      [],
      call
    );
    const description = await session.describe(insert, [123n], call);
    assert.ok(description.columns.length > 0);
    assert.deepEqual(await session.queryValues(select, [], call), []);

    const count = await session.transaction(async (tx) => {
      const result = await tx.execute(insert, [9_007_199_254_740_993n]);

      return result.rowsAffected;
    }, call);

    assert.equal(count, 1n);

    const bulk = {
      columns: ["ID", "raw bytes", "AT_TIME", "AMOUNT"],
      rows: [
        [
          9_007_199_254_740_994n,
          Uint8Array.of(0, 255),
          new Date(-1),
          { type: "FIXED", value: "-125.9900" },
        ],
        [9_007_199_254_740_995n, new Uint8Array(0), null, null],
      ],
      table: [tableName],
    };

    const undo = new Error("roll back the second insert");
    await assert.rejects(
      session.transaction(async (tx) => {
        const inserted = await tx.insertRows({
          columns: ["ID"],
          rows: [[2n], [3n]],
          table: [tableName],
        });

        assert.deepEqual(inserted, [{ "number of rows inserted": 2n }]);
        assert.deepEqual(await tx.insertRows(bulk, { bindingMode: "array" }), [
          { "number of rows inserted": 2n },
        ]);
        assert.deepEqual(await tx.queryValues(select), [
          [2n],
          [3n],
          [9_007_199_254_740_993n],
          [9_007_199_254_740_994n],
          [9_007_199_254_740_995n],
        ]);
        throw undo;
      }, call),
      (error) => error === undo
    );
    assert.deepEqual(await session.queryValues(select, [], call), [
      [9_007_199_254_740_993n],
    ]);
    assert.deepEqual(
      await session.insertRows(bulk, { ...call, bindingMode: "array" }),
      [{ "number of rows inserted": 2n }]
    );

    const stored = await session.queryValues(
      `SELECT ID, "raw bytes", TO_CHAR(AT_TIME, 'YYYY-MM-DD HH24:MI:SS.FF9'), AMOUNT
       FROM ${table} WHERE ID > ? ORDER BY ID`,
      [9_007_199_254_740_993n],
      call
    );

    assert.deepEqual(stored, [
      [
        9_007_199_254_740_994n,
        Uint8Array.of(0, 255),
        "1969-12-31 23:59:59.999000000",
        "-125.9900",
      ],
      [9_007_199_254_740_995n, new Uint8Array(0), null, null],
    ]);
  }
);

for (const [format, flag] of [
  ["arrow", "SNOWFLAKE_E2E_SESSION_CHUNKS"],
  ["json", "SNOWFLAKE_E2E_SESSION_JSON_CHUNKS"],
]) {
  test(
    `Snowflake serves external ${format} chunks with the expected ordered rows`,
    {
      skip: enabled === "0" || process.env[flag] !== "1",
      timeout: 180_000,
    },
    async (context) => {
      const config = readConnectorSettings();
      const { openSession } = await import("../dist/session-js.js");
      const nativeFetch = globalThis.fetch;
      let downloads = 0;
      context.mock.method(globalThis, "fetch", (input, options) => {
        if (options?.method === "GET" && options.credentials === "omit") {
          downloads += 1;
        }

        return nativeFetch(input, options);
      });
      const request = { signal: context.signal };

      const session = await openSession(
        {
          ...config,
          parameters: {
            CLIENT_RESULT_CHUNK_SIZE: 16,
            STATEMENT_TIMEOUT_IN_SECONDS: 120,
            USE_CACHED_RESULT: false,
          },
          resultFormat: format,
        },
        request
      );

      context.after(session.close);
      const count = 262_144;

      const sql = `WITH rows_to_hash AS (
      SELECT ROW_NUMBER() OVER (ORDER BY SEQ8()) AS N
      FROM TABLE(GENERATOR(ROWCOUNT => ${count}))
    ) SELECT LOWER(SHA2_HEX(TO_VARCHAR(N), 512)) AS H FROM rows_to_hash ORDER BY N`;

      let seen = 0;

      const verifyBatch = (batch) => {
        for (let row = 0; row < batch.numRows; row += 1) {
          seen += 1;
          assert.equal(
            batch.get(row, 0),
            createHash("sha512").update(String(seen)).digest("hex")
          );
        }
      };

      if (format === "json") {
        const result = await session.execute(sql, undefined, request);
        assert.equal(result.format, "json");
        assert.deepEqual(result.names, ["H"]);
        assert.equal(result.numRows, count);

        for (const batch of result.batches) {
          verifyBatch(batch);
        }
      } else {
        for await (const batch of session.streamArrowBatches(
          sql,
          undefined,
          request
        )) {
          assert.deepEqual(batch.names, ["H"]);
          verifyBatch(batch);
        }
      }

      assert.equal(seen, count);
      assert.ok(
        downloads > 0,
        "The warehouse must return at least one external chunk"
      );
    }
  );
}

test(
  "Snowflake executes, streams, and reports failed statements",
  { skip, timeout: 90_000 },
  async (context) => {
    const client = await openClient(context);
    const options = { signal: context.signal };

    const sql = `WITH generated AS (
  SELECT ROW_NUMBER() OVER (ORDER BY SEQ8()) AS N FROM TABLE(GENERATOR(ROWCOUNT => 4096))
)
SELECT TO_VARCHAR(N) AS "ID" FROM generated ORDER BY N`;

    const result = await client.query(sql, undefined, options);
    assert.deepEqual(
      result.map((row) => row.ID),
      Array.from({ length: 4096 }, (_, index) => String(index + 1))
    );

    const streamed = await Array.fromAsync(
      client.stream(sql, undefined, options)
    );

    assert.deepEqual(streamed, result);

    const duplicateHandle = await client.submitStatement(
      'SELECT ?::NUMBER(38,0) AS "ID", NULL::TEXT AS "ID", ?::TEXT AS "ID"',
      [9_007_199_254_740_993n, "third"],
      options
    );

    assert.deepEqual(
      await Array.fromAsync(
        client.streamResultValues(duplicateHandle, options)
      ),
      [[9_007_199_254_740_993n, null, "third"]]
    );

    await assert.rejects(client.query("SELECT FROM", undefined, options));
    assert.deepEqual(
      await client.query(
        'SELECT ?::VARCHAR AS "VALUE", NULL::VARCHAR AS "MISSING"',
        ["Snowflake SQL API"],
        options
      ),
      [{ MISSING: null, VALUE: "Snowflake SQL API" }]
    );
  }
);

test(
  "Snowflake round-trips exact numbers, nanosecond timestamps, and binary binds",
  { skip, timeout: 90_000 },
  async (context) => {
    const client = await openClient(context);
    const exactInteger = 99_999_999_999_999_999_999_999_999_999_999_999_999n;
    const exactDecimal = "99999999999999999999999999999.123456789";
    const epochNanos = "1616173619123456789";
    const bytes = new Uint8Array([0, 1, 127, 128, 255]);

    const rows = await client.query(
      `SELECT ?::NUMBER(38,0) AS "EXACT_INTEGER",
              ?::NUMBER(38,9) AS "EXACT_DECIMAL",
              ?::TIMESTAMP_NTZ(9) AS "NTZ",
              ?::TIMESTAMP_TZ(9) AS "TZ",
              ?::BINARY AS "BYTES"`,
      [
        exactInteger,
        { type: "FIXED", value: exactDecimal },
        { type: "TIMESTAMP_NTZ", value: epochNanos },
        { type: "TIMESTAMP_TZ", value: `${epochNanos} 1500` },
        bytes,
      ],
      { signal: context.signal }
    );

    assert.deepEqual(rows, [
      {
        BYTES: bytes,
        EXACT_DECIMAL: exactDecimal,
        EXACT_INTEGER: exactInteger,
        NTZ: "1616173619.123456789",
        TZ: "1616173619.123456789 1500",
      },
    ]);
  }
);

test(
  "Snowflake returns distinct handles for a read-only transaction batch",
  { skip, timeout: 90_000 },
  async (context) => {
    const client = await openClient(context);

    const handles = await client.transactionBatch(["SELECT 1", "SELECT 2"], {
      signal: context.signal,
    });

    verifyHandles(handles);

    const rows = await Promise.all(
      handles.map((handle) =>
        client.getResultValues(handle, { signal: context.signal })
      )
    );

    assert.deepEqual(rows, [[[1n]], [[2n]]]);
  }
);

test(
  "a separate client can retrieve a detached statement",
  { skip, timeout: 90_000 },
  async (context) => {
    const submitter = await openClient(context);

    const handle = await submitter.submitStatement(
      'SELECT ?::VARCHAR AS "VALUE"',
      ["detached"],
      {
        signal: context.signal,
      }
    );

    await submitter.close();

    const reader = await openClient(context);
    assert.deepEqual(
      await reader.getResult(handle, { signal: context.signal }),
      [{ VALUE: "detached" }]
    );
  }
);

test(
  "Snowflake commits successful batches and rolls back failed batches",
  {
    skip: enabled === "0" || process.env.SNOWFLAKE_E2E_DML !== "1",
    timeout: 90_000,
  },
  async (context) => {
    const config = readSettings();

    if (!config.database?.trim() || !config.schema?.trim()) {
      throw new Error(
        "DML checks require SNOWFLAKE_DATABASE and SNOWFLAKE_SCHEMA for a scratch schema"
      );
    }

    const client = await openClient(context, config);
    const tableName = `EFFECT_SNOWFLAKE_E2E_${randomUUID().replaceAll("-", "").toUpperCase()}`;
    const table = `"${tableName}"`;
    const options = { signal: context.signal };
    const selectNote = `SELECT NOTE FROM ${table} WHERE ID = ?`;
    await client.query(
      `CREATE TRANSIENT TABLE ${table} (ID NUMBER(38,0), NOTE VARCHAR)`,
      [],
      options
    );

    try {
      const requestId = randomUUID();
      const largeId = 10n ** 38n - 1n;

      const input = {
        columns: ["ID", "NOTE"],
        rows: [
          [1n, "before"],
          [largeId, null],
        ],
        table: [tableName],
      };

      await client.insertRows(input, { ...options, submission: { requestId } });
      await client.insertRows(input, {
        ...options,
        submission: { requestId, retry: true },
      });
      assert.deepEqual(await client.query(selectNote, [largeId], options), [
        { NOTE: null },
      ]);

      const handles = await client.transactionBatch(
        [
          `UPDATE ${table} SET NOTE = 'committed' WHERE ID = 1`,
          `INSERT INTO ${table} (ID, NOTE) VALUES (2, 'invalid numeric data')`,
        ],
        options
      );

      verifyHandles(handles);
      assert.deepEqual(await client.query(selectNote, [1n], options), [
        { NOTE: "committed" },
      ]);
      assert.deepEqual(await client.query(selectNote, [2n], options), [
        { NOTE: "invalid numeric data" },
      ]);

      await assert.rejects(
        client.transactionBatch(
          [
            `UPDATE ${table} SET NOTE = 'should roll back' WHERE ID = 1`,
            `UPDATE ${table} SET ID = TO_NUMBER(NOTE) WHERE ID = 2`,
          ],
          options
        ),
        { status: 422 }
      );
      assert.deepEqual(await client.query(selectNote, [1n], options), [
        { NOTE: "committed" },
      ]);
    } finally {
      await client.query(`DROP TABLE IF EXISTS ${table}`, [], {
        signal: AbortSignal.timeout(15_000),
      });
    }
  }
);
