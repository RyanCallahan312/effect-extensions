import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import process from "node:process";
import { gzipSync } from "node:zlib";

import {
  dictionaryRowsForComparison,
  dictionarySql,
  expectedDictionaryRows,
} from "./dictionary.mjs";
import {
  expectedStructuredRows,
  inspectStructuredRows,
  structuredSql,
} from "./structured.mjs";

const require = createRequire(import.meta.url);
const algorithm = { hash: "SHA-256", name: "RSASSA-PKCS1-v1_5" };

const insertStatement =
  'INSERT INTO "EVENTS" ("AT", "BYTES") VALUES (?, ?), (?, ?)';

const arrayInsertStatement =
  'INSERT INTO "EVENTS" ("AT", "BYTES") VALUES (?, ?)';

const insertRows = {
  columns: ["at", "bytes"],
  rows: [
    [new Date(1), new Uint8Array([0, 1, 2, 3, 127, 128, 129, 254, 255])],
    [null, new Uint8Array()],
  ],
  table: ["events"],
};

const insertBindings = {
  1: { type: "TIMESTAMP_NTZ", value: "1000000" },
  2: { type: "BINARY", value: "000102037f8081feff" },
  3: { type: "TEXT", value: null },
  4: { type: "BINARY", value: "" },
};

const connectorInserts = new Map([
  ["INSERT INTO packed VALUES (?)", { 1: { type: "FIXED", value: "42" } }],
  [insertStatement, insertBindings],
  [
    arrayInsertStatement,
    {
      1: { type: "TIMESTAMP_NTZ", value: ["1000000", null] },
      2: { type: "BINARY", value: ["000102037f8081feff", ""] },
    },
  ],
]);

const currentSessionSql = "SELECT CURRENT_SESSION()::VARCHAR";

const describeSql = `SELECT ?::NUMBER(20,4) AS "DUP", OBJECT_CONSTRUCT('labels', ARRAY_CONSTRUCT(?::VARCHAR))::OBJECT("labels" ARRAY(VARCHAR)) AS "DUP"`;

const describeBindings = ["1.5000", "description"];

const describedColumns = [
  { name: "DUP", precision: 20, scale: 4, type: "fixed" },
  {
    fields: [
      {
        fields: [{ nullable: true, type: "text" }],
        name: "labels",
        type: "array",
      },
    ],
    name: "DUP",
    type: "object",
  },
];

const vectorSql = "SELECT INT2, INT3, FLOAT4 FROM packed_vectors";
const intervalSql = "SELECT MONTHS, NANOS, WIDE_NANOS FROM packed_intervals";
const jsonSql = "SELECT LABEL, N FROM packed_json";
const storageOrigin = "https://storage.example.test";

const jsonStorage = new Map([
  [
    "/json-chunk-gzip",
    {
      compression: "gzip",
      rows: [
        ["snow ☃", "-9007199254740993"],
        ['comma, quote "', "0"],
      ],
    },
  ],
  [
    "/json-chunk-plain",
    {
      compression: undefined,
      rows: [["last", null]],
    },
  ],
]);

const jsonFragments = new Map(
  [...jsonStorage].map(([path, { compression, rows }]) => {
    const fragment = Buffer.from(
      rows.map((row) => JSON.stringify(row)).join(",")
    );

    const body = compression === "gzip" ? gzipSync(fragment) : fragment;

    return [
      path,
      {
        body,
        compression,
        descriptor: {
          compressedSize: body.length,
          rowCount: rows.length,
          uncompressedSize: fragment.length,
          url: storageOrigin + path,
        },
      },
    ];
  })
);

const vectors = [
  [[-2_147_483_648, 2_147_483_647], null, [0.1, -0.2, 1.5, -3.25]],
  [null, [12, -34, 56], null],
  [
    [-1, 0],
    [0, -1, 2],
    [1.25, 0, -8, 2],
  ],
  [null, null, null],
];

const vectorTypes = [
  {
    name: "INT2",
    nullable: true,
    type: "vector",
    vectorDimension: 2,
    vectorElementType: "INT",
  },
  {
    name: "INT3",
    nullable: true,
    type: "vector",
    vectorDimension: 3,
    vectorElementType: "INT",
  },
  {
    name: "FLOAT4",
    nullable: true,
    type: "vector",
    vectorDimension: 4,
    vectorElementType: "FLOAT",
  },
];

const vectorWireColumns = vectorTypes.map(
  ({ vectorElementType, ...column }) => ({
    ...column,
    fields: [
      {
        name: "item",
        nullable: false,
        scale: 0,
        type: vectorElementType === "FLOAT" ? "real" : "fixed",
      },
    ],
  })
);

const vectorColumns = vectorTypes.map((column, index) => ({
  ...column,
  fields: vectorWireColumns[index].fields,
}));

const vectorJson = {
  data: vectors.map((row) =>
    row.map((value) => (value === null ? null : JSON.stringify(value)))
  ),
  resultSetMetaData: {
    partitionInfo: [{ rowCount: vectors.length }],
    rowType: vectorWireColumns,
  },
  statementHandle: "packed-vectors",
};

const poolTokenOf = (authorization) =>
  /^Snowflake Token="(?<token>pool-\d+)"$/u.exec(authorization ?? "")?.groups
    ?.token;

const verifyPool = async (pool) => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const call = { signal: AbortSignal.timeout(5000) };

  const readId = async (connection) => {
    const [[id]] = await connection.queryValues(
      currentSessionSql,
      undefined,
      call
    );

    return id;
  };

  const reused = await pool.withSession(readId, call);
  assert.equal(await pool.withSession(readId, call), reused);

  const pinned = pool.withSession(async (connection) => {
    const id = await readId(connection);
    entered.resolve(id);
    await release.promise;
    assert.equal(await readId(connection), id);

    return id;
  }, call);

  try {
    const first = await Promise.race([entered.promise, pinned]);
    const other = await pool.withSession(readId, call);
    assert.equal(first, reused);
    assert.notEqual(other, first);
  } finally {
    release.resolve();
    await pinned;
  }
};

const result = {
  data: [["fixture-row"]],
  resultSetMetaData: {
    partitionInfo: [{ rowCount: 1 }],
    rowType: [
      {
        byteLength: 128,
        length: 32,
        name: "VALUE",
        nullable: false,
        type: "text",
      },
    ],
  },
  statementHandle: "packed-fixture",
};

const sqlApiResult = (sql) => (sql === vectorSql ? vectorJson : result);

const openLoopback = async (handle, nativeFetch) => {
  const errors = [];

  const respondWeb = async (request) => {
    try {
      return await handle(request);
    } catch (error) {
      errors.push(error);

      return new Response(null, { status: 500 });
    }
  };

  const fetchAt = (port) => (request) => {
    const endpoint = new URL(request.url);

    const url = new URL(
      `${endpoint.pathname}${endpoint.search}`,
      `http://127.0.0.1:${port}`
    );

    return nativeFetch(new Request(url, request));
  };

  if (globalThis.Deno) {
    const server = globalThis.Deno.serve(
      {
        hostname: "127.0.0.1",
        onListen() {
          /* Keep fixture output structured. */
        },
        port: 0,
      },
      respondWeb
    );

    return {
      close: () => server.shutdown(),
      errors,
      fetch: fetchAt(server.addr.port),
    };
  }

  const respond = async (incoming, outgoing) => {
    const chunks = [];

    for await (const chunk of incoming) {
      chunks.push(chunk);
    }

    const request = new Request(new URL(incoming.url, "http://127.0.0.1"), {
      body: chunks.length > 0 ? Buffer.concat(chunks) : undefined,
      headers: incoming.headers,
      method: incoming.method,
    });

    const response = await respondWeb(request);

    outgoing.writeHead(response.status, {
      ...Object.fromEntries(response.headers),
      Connection: "close",
    });
    outgoing.end(Buffer.from(await response.arrayBuffer()));
  };

  const server = createServer(async (incoming, outgoing) => {
    try {
      await respond(incoming, outgoing);
    } catch (error) {
      errors.push(error);
      outgoing.writeHead(500).end();
    }
  });

  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;

  const address = server.address();
  assert.ok(address?.port);

  return {
    close() {
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();

      return closed;
    },
    errors,
    fetch: fetchAt(address.port),
  };
};

export const verifyPacked = async (load, mode) => {
  process.dlopen = () => {
    assert.fail("the packed driver attempted to load a native module");
  };

  const exportedManifest = await load("@rc312/snowflake/package.json", {
    with: { type: "json" },
  });

  const packageManifest = exportedManifest.default ?? exportedManifest;
  assert.equal(packageManifest.name, "@rc312/snowflake");
  await Promise.all(
    Object.keys(packageManifest.exports)
      .filter((key) => key !== "./package.json")
      .map(async (key) => {
        const loaded = await load(`@rc312/snowflake${key.slice(1)}`);
        assert.ok(loaded);
      })
  );

  const driverRequire = createRequire(import.meta.resolve("@rc312/snowflake"));
  assert.equal(driverRequire.resolve("effect"), require.resolve("effect"));

  for (const excluded of [
    "@apache-arrow/adbc-driver-manager",
    "@rc312/effect-snowflake",
    "apache-arrow",
    "snowflake-sdk",
  ]) {
    assert.throws(() => driverRequire.resolve(excluded));
  }

  const { Config, ConfigProvider, Effect, Redacted, Stream } =
    await load("effect");

  const { SqlClient } = await load("effect/sql/SqlClient");
  const { HttpClient, HttpClientResponse } = await load("effect/http");

  const { CurrentQueryTag, layer, layerWithHttpClient } =
    await load("@rc312/snowflake");

  const { createClient } = await load("@rc312/snowflake/js");

  const {
    ConnectorSession,
    CurrentQueryTag: connectorTag,
    describe,
    getQueryStatus,
    getResultsFromQueryId,
    submitAsync,
  } = await load("@rc312/snowflake/session");

  assert.equal(CurrentQueryTag, connectorTag);

  const { openPool, openSession } = await load("@rc312/snowflake/session-js");

  const { layer: connectorSqlLayer, poolLayerConfig } = await load(
    "@rc312/snowflake/session-sql"
  );

  const connectorIpc = await readFile(
    new URL("connector-result.arrow", import.meta.url)
  );

  // One PyArrow batch with the rows from e2e/connector_pending.py's Python reference.
  const decfloatIpc = await readFile(
    new URL("connector-decfloat.arrow", import.meta.url)
  );

  // The independent PyArrow fixed-size-list batch from e2e/connector_pending.py.
  const vectorIpc = await readFile(
    new URL("connector-vector.arrow", import.meta.url)
  );

  const intervalIpc = await readFile(
    new URL("connector-interval.arrow", import.meta.url)
  );

  const nativeStructured = JSON.parse(
    await readFile(new URL("native-structured.json", import.meta.url), "utf-8")
  );

  const dictionary = JSON.parse(
    await readFile(new URL("dictionary.json", import.meta.url), "utf-8")
  );

  const { privateKey, publicKey } = await crypto.subtle.generateKey(
    {
      ...algorithm,
      modulusLength: 2048,
      publicExponent: new Uint8Array([1, 0, 1]),
    },
    true,
    ["sign", "verify"]
  );

  const der = await crypto.subtle.exportKey("pkcs8", privateKey);
  const pem = `-----BEGIN PRIVATE KEY-----\n${Buffer.from(der).toString("base64")}\n-----END PRIVATE KEY-----`;
  const spki = await crypto.subtle.exportKey("spki", publicKey);

  const fingerprint = Buffer.from(
    await crypto.subtle.digest("SHA-256", spki)
  ).toString("base64");

  const requests = [];

  const verifyJwt = async (token) => {
    const [header, claims, signature] = token.split(".");
    assert.deepEqual(
      JSON.parse(Buffer.from(header, "base64url").toString("utf-8")),
      { alg: "RS256", typ: "JWT" }
    );

    const { exp, iat, iss, sub } = JSON.parse(
      Buffer.from(claims, "base64url").toString("utf-8")
    );

    assert.equal(exp - iat, 60);
    assert.equal(sub, "PACKED-TEST.FIXTURE-USER");
    assert.equal(iss, `${sub}.SHA256:${fingerprint}`);
    assert.equal(
      await crypto.subtle.verify(
        algorithm,
        publicKey,
        Buffer.from(signature, "base64url"),
        new TextEncoder().encode(`${header}.${claims}`)
      ),
      true
    );
  };

  const connectorQueryId = "8a4d53a1-a780-4cf2-935a-43e7fd24c5fc";
  const storedQueryId = "013a2d91-dea9-436b-ae52-536b9d844780";
  const asynchronousSql = "SELECT ? AS ID";

  const transactionStatus = {
    queryId: connectorQueryId,
    queryResultFormat: "json",
    rowset: [["Statement executed successfully."]],
    rowtype: [{ name: "status", type: "text" }],
    statementTypeId: 20_480,
  };

  const staticQueries = new Map([
    [structuredSql, nativeStructured.data],
    [dictionarySql, dictionary.data],
    ["BEGIN TRANSACTION", transactionStatus],
    ["COMMIT", transactionStatus],
    [
      "SELECT DYNAMIC FROM packed_decfloat",
      {
        queryId: connectorQueryId,
        queryResultFormat: "arrow",
        rowsetBase64: decfloatIpc.toString("base64"),
        rowtype: [{ name: "DYNAMIC", type: "decfloat" }],
        statementTypeId: 4096,
        total: 12,
      },
    ],
    [
      intervalSql,
      {
        queryId: connectorQueryId,
        queryResultFormat: "arrow",
        rowsetBase64: intervalIpc.toString("base64"),
        rowtype: [
          { name: "MONTHS", type: "interval_year_month" },
          { name: "NANOS", type: "interval_day_time" },
          { name: "WIDE_NANOS", type: "interval_day_time" },
        ],
        statementTypeId: 4096,
        total: 4,
      },
    ],
    [
      vectorSql,
      {
        queryId: connectorQueryId,
        queryResultFormat: "arrow",
        rowsetBase64: vectorIpc.toString("base64"),
        rowtype: vectorWireColumns,
        statementTypeId: 4096,
        total: vectors.length,
      },
    ],
    [
      jsonSql,
      {
        chunks: [...jsonFragments.values()].map(({ descriptor }) => descriptor),
        queryId: connectorQueryId,
        queryResultFormat: "json",
        rowset: [["inline", "9007199254740993"]],
        rowtype: [
          { name: "LABEL", type: "text" },
          { name: "N", scale: 0, type: "fixed" },
        ],
        statementTypeId: 4096,
        total: 4,
      },
    ],
  ]);

  const resultPath = `/queries/${connectorQueryId}/result`;
  const heldQuery = "SELECT 'waiting for acknowledgement'";
  const received = Promise.withResolvers();
  const releaseResponse = Promise.withResolvers();
  let activeToken;
  let pendingResult;
  let poolLogins = 0;
  const poolLogouts = [];

  const login = async (request) => {
    const { data } = await request.json();

    if (data.LOGIN_NAME === "pool-fixture") {
      assert.equal(request.headers.get("Authorization"), null);
      assert.equal(data.AUTHENTICATOR, "PROGRAMMATIC_ACCESS_TOKEN");
      assert.equal(
        data.TOKEN,
        poolLogins === 1 ? "rotated-fixture-pat" : "fixture-pat"
      );
      assert.equal(Object.hasOwn(data, "PASSWORD"), false);
      assert.equal(
        data.SESSION_PARAMETERS.PYTHON_CONNECTOR_QUERY_RESULT_FORMAT,
        "ARROW"
      );
      poolLogins += 1;

      return Response.json({
        data: { token: `pool-${poolLogins}` },
        success: true,
      });
    }

    activeToken = "fixture-session";

    if (data.AUTHENTICATOR === "SNOWFLAKE_JWT") {
      await verifyJwt(data.TOKEN);
      assert.equal(
        data.SESSION_PARAMETERS.PYTHON_CONNECTOR_QUERY_RESULT_FORMAT,
        "JSON"
      );
      requests.push("signed connector login");
    } else {
      assert.equal(data.AUTHENTICATOR, "OAUTH");
      assert.equal(data.TOKEN, "fixture-token");
      assert.equal(
        data.SESSION_PARAMETERS.PYTHON_CONNECTOR_QUERY_RESULT_FORMAT,
        "ARROW"
      );
      requests.push("connector login");
    }

    return Response.json({
      data: { masterToken: "fixture-master", token: activeToken },
      success: true,
    });
  };

  const handlePooled = async (request, pathname, poolToken) => {
    if (pathname === "/session") {
      assert.equal(new URL(request.url).searchParams.get("delete"), "true");
      poolLogouts.push(poolToken);

      return Response.json({ success: true });
    }

    assert.equal(pathname, "/queries/v1/query-request");
    const { sqlText } = await request.json();
    assert.equal(sqlText, currentSessionSql);

    return Response.json({
      data: {
        queryId: connectorQueryId,
        queryResultFormat: "json",
        rowset: [[poolToken]],
        rowtype: [{ name: "ID", type: "text" }],
        statementTypeId: 4096,
        total: 1,
      },
      success: true,
    });
  };

  const handleStorage = (request, pathname) => {
    assert.equal(request.headers.get("Authorization"), null);
    assert.equal(request.headers.get("Cookie"), null);
    assert.equal(request.method, "GET");

    if (pathname === "/arrow-chunk") {
      requests.push("connector chunk");

      return new Response(gzipSync(connectorIpc));
    }

    const fragment = jsonFragments.get(pathname);
    assert.ok(fragment);
    requests.push(pathname);

    return new Response(fragment.body, {
      headers: fragment.compression
        ? { "content-encoding": fragment.compression }
        : undefined,
    });
  };

  const isStoragePath = (path) =>
    path === "/arrow-chunk" || jsonFragments.has(path);

  const handleSubmit = async (request) => {
    const authorization = request.headers.get("Authorization");
    assert.equal(authorization, `Snowflake Token="${activeToken}"`);

    const { asyncExec, sqlText, bindings, describeOnly, parameters } =
      await request.json();

    if (sqlText === asynchronousSql) {
      assert.equal(asyncExec, true);
      assert.equal(parameters.QUERY_TAG, "packed async submit");
      assert.deepEqual(bindings, {
        1: { type: "FIXED", value: "9007199254740993" },
      });
      requests.push("connector async submit");

      return Response.json({
        code: "333334",
        data: { queryId: storedQueryId },
        success: true,
      });
    }

    if (sqlText === describeSql) {
      assert.equal(describeOnly, true);
      assert.equal(parameters.QUERY_TAG, "packed describe");
      assert.deepEqual(bindings, {
        1: { type: "TEXT", value: "1.5000" },
        2: { type: "TEXT", value: "description" },
      });
      requests.push("connector describe");

      return Response.json({
        data: {
          numberOfBinds: 2,
          queryId: connectorQueryId,
          rowset: [],
          rowtype: describedColumns,
          total: 0,
        },
        success: true,
      });
    }

    assert.ok(!describeOnly);

    if (sqlText === heldQuery) {
      const requestId = new URL(request.url).searchParams.get("requestId");
      assert.match(
        requestId,
        /^[a-f\d]{8}-[a-f\d]{4}-4[a-f\d]{3}-[89ab][a-f\d]{3}-[a-f\d]{12}$/iu
      );
      requests.push(heldQuery);
      received.resolve(requestId);
      await releaseResponse.promise;

      return Response.json({ code: "000604", success: false });
    }

    const cannedResult = staticQueries.get(sqlText);

    if (cannedResult !== undefined) {
      requests.push(sqlText);

      return Response.json({ data: cannedResult, success: true });
    }

    const expectedBindings = connectorInserts.get(sqlText);

    if (expectedBindings) {
      assert.deepEqual(bindings, expectedBindings);

      if (sqlText === arrayInsertStatement) {
        assert.equal(parameters.QUERY_TAG, "packed array insert");
      }

      requests.push(sqlText);

      return Response.json({
        data: {
          queryId: connectorQueryId,
          queryResultFormat: "json",
          rowset: [[sqlText === "INSERT INTO packed VALUES (?)" ? "1" : "2"]],
          rowtype: [
            { name: "number of rows inserted", scale: 0, type: "fixed" },
          ],
          statementTypeId: 12_544,
        },
        success: true,
      });
    }

    const external = sqlText === "SELECT chunked WHERE id = ?";
    assert.ok(external || sqlText === "SELECT packed WHERE id = ?");
    assert.deepEqual(bindings, { 1: { type: "FIXED", value: "42" } });
    requests.push("connector query");

    const manifest = {
      data: {
        queryId: connectorQueryId,
        queryResultFormat: "arrow",
        rowsetBase64: connectorIpc.toString("base64"),
        ...(external && {
          chunks: [
            { rowCount: 1, url: "https://storage.example.test/arrow-chunk" },
          ],
        }),
        rowtype: [
          { name: "ID", precision: 38, scale: 0, type: "fixed" },
          { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
          { name: "B", type: "boolean" },
          { name: "OCTETS", type: "binary" },
          { byteLength: 128, length: 32, name: "TXT", type: "text" },
        ],
        total: external ? 2 : 1,
      },
      success: true,
    };

    if (external) {
      pendingResult = manifest;

      return Response.json({
        code: "333333",
        data: { getResultUrl: resultPath, queryId: connectorQueryId },
        success: true,
      });
    }

    return Response.json(manifest);
  };

  const queryLookups = new Map([
    [
      `/queries/${storedQueryId}/result`,
      (poolToken) => ({
        label: "connector stored result",
        response: {
          data: {
            queryId: storedQueryId,
            queryResultFormat: "json",
            rowset: [["9007199254740993", poolToken ?? activeToken]],
            rowtype: [
              { name: "ID", scale: 0, type: "fixed" },
              { name: "PHYSICAL", type: "text" },
            ],
            total: 1,
          },
          success: true,
        },
      }),
    ],
    [
      `/monitoring/queries/${connectorQueryId}`,
      (_poolToken, searchParams) => {
        assert.match(
          searchParams.get("request_guid") ?? "",
          /^[\da-f-]{36}$/iu
        );

        return {
          label: "connector status",
          response: {
            data: { queries: [{ id: connectorQueryId, status: "SUCCESS" }] },
            success: true,
          },
        };
      },
    ],
  ]);

  const handleLookup = (request, lookup, poolToken, searchParams) => {
    assert.equal(request.method, "GET");
    const { label, response } = lookup(poolToken, searchParams);

    if (poolToken === undefined) {
      assert.equal(
        request.headers.get("Authorization"),
        `Snowflake Token="${activeToken}"`
      );
      requests.push(label);
    }

    return Response.json(response);
  };

  const handleRequest = async (request) => {
    const authorization = request.headers.get("Authorization");
    const { pathname, searchParams } = new URL(request.url);

    if (isStoragePath(pathname)) {
      return handleStorage(request, pathname);
    }

    if (pathname === "/session/v1/login-request") {
      assert.equal(
        request.headers.get("client_app_version"),
        packageManifest.version
      );

      return login(request);
    }

    const poolToken = poolTokenOf(authorization);
    const lookup = queryLookups.get(pathname);

    if (lookup !== undefined) {
      return handleLookup(request, lookup, poolToken, searchParams);
    }

    if (poolToken) {
      return handlePooled(request, pathname, poolToken);
    }

    if (pathname === "/session/token-request") {
      assert.equal(authorization, 'Snowflake Token="fixture-master"');
      assert.deepEqual(await request.json(), {
        oldSessionToken: activeToken,
        requestType: "RENEW",
      });
      activeToken = "renewed-session";
      requests.push("connector renewal");

      return Response.json({
        data: { sessionToken: activeToken },
        success: true,
      });
    }

    if (pathname === resultPath) {
      assert.equal(request.method, "GET");
      assert.equal(authorization, `Snowflake Token="${activeToken}"`);
      requests.push("connector poll");

      return Response.json(
        activeToken === "fixture-session"
          ? { code: "390112", success: false }
          : pendingResult
      );
    }

    if (pathname === "/queries/v1/abort-request") {
      assert.equal(request.method, "POST");
      assert.equal(authorization, `Snowflake Token="${activeToken}"`);
      assert.deepEqual(await request.json(), {
        requestId: await received.promise,
      });
      requests.push("cancel by request ID");
      releaseResponse.resolve();

      return Response.json({ success: true });
    }

    if (pathname === "/queries/v1/query-request") {
      return handleSubmit(request);
    }

    if (pathname === "/session") {
      assert.equal(authorization, `Snowflake Token="${activeToken}"`);
      assert.equal(new URL(request.url).searchParams.get("delete"), "true");
      requests.push("connector logout");

      return Response.json({ success: true });
    }

    assert.equal(
      request.headers.get("user-agent"),
      `effect-snowflake/${packageManifest.version}`
    );

    const tokenType = request.headers.get(
      "X-Snowflake-Authorization-Token-Type"
    );

    if (tokenType === "KEYPAIR_JWT") {
      assert.match(authorization, /^Bearer /u);
      await verifyJwt(authorization.slice(7));
    } else {
      assert.equal(tokenType, "OAUTH");
      assert.equal(authorization, "Bearer fixture-token");
    }

    const endpoint = new URL(request.url);
    let payload = result;
    let status = 200;

    if (request.method === "GET") {
      assert.equal(endpoint.pathname, "/api/v2/statements/packed-fixture");
      requests.push(request.method);
    } else {
      assert.equal(endpoint.pathname, "/api/v2/statements");
      assert.equal(request.method, "POST");
      const body = await request.json();
      payload = sqlApiResult(body.statement);
      requests.push(body.statement);

      if (body.statement === "SELECT 'effect' AS \"VALUE\"") {
        assert.equal(body.parameters.query_tag, "effect job");
      }

      if (body.statement === "SELECT 'raw'") {
        assert.equal(body.parameters.query_tag, "stream job");
      }

      if (body.statement === "SELECT 'detached'") {
        assert.equal(body.parameters.query_tag, "");
        status = 202;
        payload = { statementHandle: result.statementHandle };
      }

      if (body.statement === "SELECT 'keypair'") {
        assert.equal(tokenType, "KEYPAIR_JWT");
      }

      if (body.statement === insertStatement) {
        assert.deepEqual(body.bindings, insertBindings);
        payload = {
          data: [["2"]],
          resultSetMetaData: {
            rowType: [
              { name: "number of rows inserted", scale: 0, type: "FIXED" },
            ],
          },
          statementHandle: "packed-insert",
        };
      }
    }

    return Response.json(payload, { status });
  };

  const nativeFetch = globalThis.fetch;

  const loopback = process.argv.includes("--http")
    ? await openLoopback(handleRequest, nativeFetch)
    : undefined;

  // Route the declared test origin to the fixture, retaining native fetch
  // when the optional loopback listener is enabled.
  globalThis.fetch = (url, init) => {
    const request = new Request(url, init);
    const endpoint = new URL(request.url);
    assert.equal(
      endpoint.origin,
      isStoragePath(endpoint.pathname)
        ? storageOrigin
        : "https://packed-test.snowflakecomputing.com"
    );

    return loopback ? loopback.fetch(request) : handleRequest(request);
  };

  const config = { account: "packed-test", tokenType: "OAUTH" };

  const client = createClient({
    ...config,
    token: "fixture-token",
    transformQueryNames: (name) => name.toUpperCase(),
    transformResultNames: (name) => name.toLowerCase(),
  });

  const signed = createClient({
    account: "packed-test",
    privateKey: pem,
    username: "fixture-user",
  });

  try {
    const suppliedHttp = HttpClient.make((request, url) =>
      Effect.sync(() => {
        assert.equal(request.method, "POST");
        assert.equal(url.pathname, "/api/v2/statements");

        return HttpClientResponse.fromWeb(request, Response.json(result));
      })
    );

    const suppliedRows = await Effect.runPromise(
      SqlClient.pipe(
        Effect.flatMap((sql) => sql`SELECT 'custom client' AS VALUE`),
        Effect.provide(
          layerWithHttpClient({
            ...config,
            token: Redacted.make("fixture-token"),
          })
        ),
        Effect.provideService(HttpClient.HttpClient, suppliedHttp)
      )
    );

    assert.deepEqual(suppliedRows, [{ VALUE: "fixture-row" }]);

    const effectRows = await Effect.runPromise(
      SqlClient.pipe(
        Effect.flatMap((sql) => sql.unsafe("SELECT 'effect' AS \"VALUE\"")),
        Effect.provideService(CurrentQueryTag, "effect job"),
        Effect.provide(
          layer({ ...config, token: Redacted.make("fixture-token") })
        )
      )
    );

    assert.deepEqual(effectRows, [{ VALUE: "fixture-row" }]);
    assert.deepEqual(await client.query("SELECT 'javascript' AS \"VALUE\""), [
      { value: "fixture-row" },
    ]);

    const handle = await client.submitStatement("SELECT 'detached'", [], {
      queryTag: "",
    });

    assert.deepEqual(await client.getResultValues(handle), [["fixture-row"]]);
    assert.deepEqual(
      await Array.fromAsync(client.streamResultValueBatches(handle)),
      [[["fixture-row"]]]
    );
    assert.deepEqual(
      await Array.fromAsync(
        client.stream("SELECT 'stream'", undefined, { withoutTransforms: true })
      ),
      [{ VALUE: "fixture-row" }]
    );
    assert.deepEqual(
      await Array.fromAsync(
        client.streamRawBatches("SELECT 'raw'", [], { queryTag: "stream job" })
      ),
      [
        {
          columns: result.resultSetMetaData.rowType,
          partitionCount: 1,
          partitionIndex: 0,
          rows: result.data,
          statementHandle: result.statementHandle,
        },
      ]
    );
    assert.deepEqual(await signed.query("SELECT 'keypair'"), [
      { VALUE: "fixture-row" },
    ]);
    assert.deepEqual(await client.queryValues(vectorSql), vectors);
    assert.deepEqual(
      await Array.fromAsync(client.streamRawBatches(vectorSql)),
      [
        {
          columns: vectorColumns,
          partitionCount: 1,
          partitionIndex: 0,
          rows: vectorJson.data,
          statementHandle: vectorJson.statementHandle,
        },
      ]
    );
    assert.deepEqual(await client.insertRows(insertRows), [
      { "number of rows inserted": 2n },
    ]);

    const expectedDescription = {
      columns: describedColumns,
      numberOfBinds: 2,
      queryId: connectorQueryId,
    };

    const [ownedBatch] = await Effect.runPromise(
      Effect.gen(function* describeAndRead() {
        const metadata = yield* describe(describeSql, describeBindings).pipe(
          Effect.provideService(CurrentQueryTag, "packed describe")
        );

        assert.deepEqual(metadata, expectedDescription);
        assert.equal(yield* getQueryStatus(metadata.queryId), "SUCCESS");

        const id = yield* submitAsync(asynchronousSql, [
          9_007_199_254_740_993n,
        ]).pipe(Effect.provideService(CurrentQueryTag, "packed async submit"));

        assert.equal(id, storedQueryId);
        const stored = yield* getResultsFromQueryId(id);
        assert.deepEqual(stored.names, ["ID", "PHYSICAL"]);
        assert.equal(stored.batches[0].get(0, 0), 9_007_199_254_740_993n);
        const sql = yield* SqlClient;
        const structured = yield* sql.unsafe(structuredSql);
        assert.deepEqual(
          inspectStructuredRows(
            structured.map(({ array_value, object_value, map_value }) => [
              array_value,
              object_value,
              map_value,
            ])
          ),
          expectedStructuredRows
        );
        const effectSession = yield* ConnectorSession;
        const dictionaryRows = yield* effectSession.queryValues(dictionarySql);
        assert.deepEqual(
          dictionaryRowsForComparison(dictionaryRows),
          expectedDictionaryRows
        );

        return yield* Stream.runCollect(
          effectSession.streamArrowBatches("SELECT packed WHERE id = ?", [42n])
        );
      }).pipe(
        Effect.provide(
          connectorSqlLayer({
            ...config,
            token: Redacted.make("fixture-token"),
            transformResultNames: (name) => name.toLowerCase(),
            username: "fixture",
          })
        )
      )
    );

    assert.ok(ownedBatch);
    const [ownedCell] = ownedBatch.getColumn(3);
    ownedCell[0] = 42;
    assert.deepEqual(ownedBatch.getColumn(3), [Uint8Array.of(0, 255)]);

    const session = await openSession({
      ...config,
      binaryMode: "view",
      token: "fixture-token",
      transformQueryNames: (name) => name.toUpperCase(),
      username: "fixture",
    });

    let retained;

    try {
      assert.deepEqual(
        await session.describe(describeSql, describeBindings, {
          queryTag: "packed describe",
        }),
        expectedDescription
      );
      assert.equal(
        await session.getQueryStatus(connectorQueryId, {
          signal: AbortSignal.timeout(5000),
        }),
        "SUCCESS"
      );

      const submitted = await session.submitAsync(
        asynchronousSql,
        [9_007_199_254_740_993n],
        {
          queryTag: "packed async submit",
          signal: AbortSignal.timeout(5000),
        }
      );

      assert.equal(submitted, storedQueryId);

      const stored = await session.getResultsFromQueryId(submitted, {
        signal: AbortSignal.timeout(5000),
      });

      assert.equal(stored.batches[0].get(0, 0), 9_007_199_254_740_993n);

      const [vectorChunk] = await Array.fromAsync(
        session.streamArrowIpc(vectorSql)
      );

      assert.deepEqual(
        inspectStructuredRows(await session.queryValues(structuredSql)),
        expectedStructuredRows
      );
      assert.deepEqual(
        dictionaryRowsForComparison(await session.queryValues(dictionarySql)),
        expectedDictionaryRows
      );
      const pages = await Array.fromAsync(session.streamBatches(structuredSql));
      assert.deepEqual(
        pages.map((page) => page.length),
        [2, 1]
      );
      assert.deepEqual(
        inspectStructuredRows(
          pages.flatMap((page) =>
            page.map((row) => [
              row.ARRAY_VALUE,
              row.OBJECT_VALUE,
              row.MAP_VALUE,
            ])
          )
        ),
        expectedStructuredRows
      );

      assert.deepEqual(Buffer.from(vectorChunk.bytes), vectorIpc);
      assert.deepEqual(vectorChunk.columns, vectorColumns);
      assert.equal(vectorChunk.rowCount, vectors.length);

      const vectorBatches = await Array.fromAsync(
        session.streamArrowBatches(vectorSql)
      );

      assert.ok(vectorBatches.length > 1);

      const expectedColumns = [
        vectors.map(([int2]) => int2),
        vectors.map(([, int3]) => int3),
        vectors.map((row) => row[2]?.map(Math.fround) ?? null),
      ];

      for (const [index, expected] of expectedColumns.entries()) {
        const actual = vectorBatches.flatMap((batch) => {
          const values = batch.getColumn(index);
          assert.equal(values.length, batch.numRows);

          return values;
        });

        assert.deepEqual(actual, expected);
      }

      assert.throws(() => vectorBatches[0].getColumn(-1), RangeError);

      assert.deepEqual(await session.queryValues(intervalSql), [
        ["20", "9007199254740993", "10000000000000000123456"],
        ["-529", "-1", "-10000000000000000123456"],
        ["0", "1234567891", "42"],
        [null, null, null],
      ]);

      const dynamic = await session.queryValues(
        "SELECT DYNAMIC FROM packed_decfloat"
      );

      assert.deepEqual(
        dynamic.map(([value]) => value),
        [
          "1.27e2",
          "1.28e2",
          "-1.28e2",
          "-1.29e2",
          "-1.2300",
          "3.32e5",
          `-9.${"9".repeat(37)}e-3`,
          `9.${"9".repeat(37)}e7037`,
          "1e-16383",
          "-1e16384",
          "0",
          null,
        ]
      );

      const rows = await Array.fromAsync(
        session.streamValues("SELECT packed WHERE id = ?", [42n])
      );

      assert.deepEqual(rows, [
        [
          9_007_199_254_740_993n,
          "-9876543210123456789.0123",
          true,
          Uint8Array.of(0, 255),
          "snow",
        ],
      ]);

      const physical = await Array.fromAsync(
        session.streamArrowBatches("SELECT chunked WHERE id = ?", [42n])
      );

      [retained] = physical;

      assert.deepEqual(
        physical.map((batch) => batch.getColumn(0)),
        [[rows[0][0]], [rows[0][0]]]
      );

      for (const batch of physical) {
        assert.deepEqual(batch.columns[4], {
          byteLength: 128,
          length: 32,
          name: "TXT",
          type: "text",
        });
        assert.equal(batch.columns, physical[0].columns);
        const [value] = batch.getColumn(3);
        assert.deepEqual(value, Uint8Array.of(0, 255));
        assert.equal(value.buffer, batch.get(0, 3).buffer);
        assert.equal(value.buffer.byteLength, connectorIpc.byteLength);
      }

      const written = await session.transaction(async (tx) => {
        const transactionPages = await Array.fromAsync(
          tx.streamValueBatches("SELECT packed WHERE id = ?", [42n])
        );

        assert.deepEqual(transactionPages, [rows]);

        const chunks = await Array.fromAsync(
          tx.streamArrowIpc("SELECT packed WHERE id = ?", [42n])
        );

        assert.equal(chunks.length, 1);
        const [chunk] = chunks;
        assert.ok(chunk.bytes instanceof Uint8Array);
        assert.deepEqual(Buffer.from(chunk.bytes), connectorIpc);
        assert.equal(chunk.rowCount, 1);
        assert.equal(chunk.queryId, connectorQueryId);
        assert.deepEqual(
          chunk.columns.map(({ name }) => name),
          ["ID", "AMOUNT", "B", "OCTETS", "TXT"]
        );
        assert.equal(chunk.columns[4].byteLength, 128);
        assert.equal(chunk.columns[4].length, 32);

        const inserted = await tx.execute("INSERT INTO packed VALUES (?)", [
          42n,
        ]);

        assert.deepEqual(await tx.insertRows(insertRows), [
          { "number of rows inserted": 2n },
        ]);
        assert.deepEqual(
          await tx.insertRows(insertRows, {
            bindingMode: "array",
            queryTag: "packed array insert",
          }),
          [{ "number of rows inserted": 2n }]
        );

        assert.deepEqual(inserted.columns, [
          { name: "number of rows inserted", scale: 0, type: "fixed" },
        ]);

        return inserted.rowsAffected;
      });

      assert.equal(written, 1n);
    } finally {
      await session.close();
    }

    assert.ok(retained);
    assert.deepEqual(retained.getColumn(3), [Uint8Array.of(0, 255)]);

    const signedSession = await openSession({
      account: "packed-test",
      privateKey: pem,
      resultFormat: "json",
      username: "fixture-user",
    });

    try {
      assert.deepEqual(await signedSession.queryValues(jsonSql), [
        ["inline", 9_007_199_254_740_993n],
        ["snow ☃", -9_007_199_254_740_993n],
        ['comma, quote "', 0n],
        ["last", null],
      ]);
      assert.deepEqual(await Array.fromAsync(signedSession.stream(jsonSql)), [
        { LABEL: "inline", N: 9_007_199_254_740_993n },
        { LABEL: "snow ☃", N: -9_007_199_254_740_993n },
        { LABEL: 'comma, quote "', N: 0n },
        { LABEL: "last", N: null },
      ]);
    } finally {
      await signedSession.close();
    }

    const heldSession = await openSession({
      ...config,
      token: "fixture-token",
      username: "fixture",
    });

    try {
      const controller = new AbortController();

      const query = heldSession.query(heldQuery, undefined, {
        signal: controller.signal,
      });

      await Promise.race([received.promise, query]);
      const reason = new Error("stopped by the caller");
      controller.abort(reason);
      await assert.rejects(query, (error) => error === reason);
    } finally {
      releaseResponse.resolve();
      await heldSession.close();
    }

    let patCalls = 0;

    const pool = await openPool(
      {
        ...config,
        token: (signal) => {
          assert.ok(signal instanceof AbortSignal && !signal.aborted);
          patCalls += 1;

          return Promise.resolve(
            patCalls === 1 ? "fixture-pat" : "rotated-fixture-pat"
          );
        },
        tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
        transformResultNames: (name) => name.toLowerCase(),
        username: "pool-fixture",
      },
      { maxConnections: 2 }
    );

    try {
      assert.equal(poolLogins, 0);
      assert.equal(patCalls, 0);
      await verifyPool(pool);
      await pool.withSession(async (connection) => {
        assert.equal(
          await connection.getQueryStatus(connectorQueryId),
          "SUCCESS"
        );
        const [mapped] = await connection.query(currentSessionSql);
        assert.deepEqual(Object.keys(mapped), ["id"]);
        const stored = await connection.getResultsFromQueryId(storedQueryId);
        assert.equal(stored.batches[0].get(0, 1), mapped.id);

        const original = await Array.fromAsync(
          connection.stream(currentSessionSql, undefined, {
            withoutTransforms: true,
          })
        );

        assert.deepEqual(original, [{ ID: mapped.id }]);
      });
      assert.equal(poolLogins, 2);
      assert.equal(patCalls, 2);
    } finally {
      await pool.close();
    }

    assert.deepEqual(poolLogouts.toSorted(), ["pool-1", "pool-2"]);

    const configuredPool = poolLayerConfig(
      {
        account: Config.String("account"),
        connectTimeout: Config.Duration("timeout"),
        token: Config.Redacted("token"),
        tokenType: Config.succeed("PROGRAMMATIC_ACCESS_TOKEN"),
        username: Config.String("username"),
      },
      { maxConnections: Config.Int("size") }
    );

    const provider = ConfigProvider.fromUnknown({
      account: config.account,
      size: "1",
      timeout: "5 seconds",
      token: "fixture-pat",
      username: "pool-fixture",
    });

    const configuredId = await Effect.runPromise(
      SqlClient.use((sql) => sql.unsafe(currentSessionSql).values).pipe(
        Effect.provide(configuredPool),
        Effect.provideService(ConfigProvider.ConfigProvider, provider)
      )
    );

    assert.deepEqual(configuredId, [["pool-3"]]);
    assert.equal(poolLogins, 3);
    assert.deepEqual(poolLogouts.toSorted(), ["pool-1", "pool-2", "pool-3"]);
  } catch (error) {
    if (loopback && loopback.errors.length > 0) {
      throw new AggregateError(
        loopback.errors,
        "Packed Snowflake HTTP fixture failed",
        { cause: error }
      );
    }

    throw error;
  } finally {
    globalThis.fetch = nativeFetch;
    await Promise.all([client.close(), signed.close(), loopback?.close()]);
  }

  assert.deepEqual(requests, [
    "SELECT 'effect' AS \"VALUE\"",
    "SELECT 'javascript' AS \"VALUE\"",
    "SELECT 'detached'",
    "GET",
    "GET",
    "SELECT 'stream'",
    "SELECT 'raw'",
    "SELECT 'keypair'",
    vectorSql,
    vectorSql,
    insertStatement,
    "connector login",
    "connector describe",
    "connector status",
    "connector async submit",
    "connector stored result",
    structuredSql,
    dictionarySql,
    "connector query",
    "connector logout",
    "connector login",
    "connector describe",
    "connector status",
    "connector async submit",
    "connector stored result",
    vectorSql,
    structuredSql,
    dictionarySql,
    structuredSql,
    vectorSql,
    intervalSql,
    "SELECT DYNAMIC FROM packed_decfloat",
    "connector query",
    "connector query",
    "connector poll",
    "connector renewal",
    "connector poll",
    "connector chunk",
    "BEGIN TRANSACTION",
    "connector query",
    "connector query",
    "INSERT INTO packed VALUES (?)",
    insertStatement,
    arrayInsertStatement,
    "COMMIT",
    "connector logout",
    "signed connector login",
    jsonSql,
    "/json-chunk-gzip",
    "/json-chunk-plain",
    jsonSql,
    "/json-chunk-gzip",
    "/json-chunk-plain",
    "connector logout",
    "connector login",
    heldQuery,
    "cancel by request ID",
    "connector logout",
  ]);

  let runtime = `Node ${process.versions.node}`;

  if (process.versions.deno) {
    runtime = `Deno ${process.versions.deno}`;
  } else if (process.versions.bun) {
    runtime = `Bun ${process.versions.bun}`;
  }

  process.stdout.write(
    `Packed Snowflake ${mode} passed Effect, JavaScript, and Web Crypto on ${runtime} (${loopback ? "loopback HTTP" : "in-memory Fetch"}).\n`
  );
};

if (import.meta.main) {
  await verifyPacked((id, options) => import(id, options), "ESM");
}
