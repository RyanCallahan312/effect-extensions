import assert from "node:assert/strict";
import { test } from "node:test";

import { createClient } from "@rc312/snowflake/js";
import { openSession } from "@rc312/snowflake/session-js";

const config = { account: "fixture", token: "fixture", username: "fixture" };
const sql = "SELECT YM, DT FROM sample WHERE LABEL = ?";

const columns = [
  { name: "YM", precision: 9, scale: 2, type: "interval_year_month" },
  { name: "DT", precision: 153, scale: 9, type: "interval_day_time" },
];

test("compiled SQL API and connector clients preserve interval result text and use ordinary parameter binding", async (context) => {
  const apiRows = [
    ["-2-01", "-12345678 01:02:03.123456789"],
    [null, null],
  ];

  const connectorRows = [
    ["-25", "-1066666582923123456789"],
    [null, null],
  ];

  const requests: string[] = [];

  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const { pathname } = new URL(input);
      requests.push(pathname);
      const request = new Request(input, init);

      if (pathname === "/session/v1/login-request") {
        const login = await request.json();
        assert.equal(
          login.data.SESSION_PARAMETERS.PYTHON_CONNECTOR_QUERY_RESULT_FORMAT,
          "JSON"
        );

        return Response.json({
          data: { token: "fixture-session" },
          success: true,
        });
      }

      if (pathname === "/session") {
        return Response.json({ success: true });
      }

      const body = await request.json();
      assert.deepEqual(body.bindings, {
        1: { type: "TEXT", value: "sample interval" },
      });

      if (pathname === "/api/v2/statements") {
        assert.equal(body.statement, sql);

        return Response.json({
          data: apiRows,
          resultSetMetaData: {
            partitionInfo: [{ rowCount: apiRows.length }],
            rowType: columns,
          },
          statementHandle: "api-interval",
        });
      }

      assert.equal(pathname, "/queries/v1/query-request");
      assert.equal(body.sqlText, sql);

      return Response.json({
        data: {
          queryId: "connector-interval",
          queryResultFormat: "json",
          rowset: connectorRows,
          rowtype: columns,
          statementTypeId: 4096,
          total: connectorRows.length,
        },
        success: true,
      });
    }
  );

  const binds = ["sample interval"];
  const api = createClient(config);
  context.after(api.close);
  assert.deepEqual(await api.queryValues(sql, binds), apiRows);
  const apiRaw: unknown[] = [];

  for await (const batch of api.streamRawBatches(sql, binds)) {
    apiRaw.push(batch);
  }

  assert.deepEqual(apiRaw, [
    {
      columns,
      partitionCount: 1,
      partitionIndex: 0,
      rows: apiRows,
      statementHandle: "api-interval",
    },
  ]);

  const connector = await openSession({ ...config, resultFormat: "json" });
  context.after(connector.close);
  assert.deepEqual(await connector.queryValues(sql, binds), connectorRows);
  const indexed = await connector.execute(sql, binds);
  assert.deepEqual(indexed.names, ["YM", "DT"]);
  assert.equal(indexed.batches[0]?.get(0, 0), connectorRows[0]?.[0]);
  assert.equal(indexed.batches[0]?.get(0, 1), connectorRows[0]?.[1]);
  await connector.close();
  assert.deepEqual(requests, [
    "/api/v2/statements",
    "/api/v2/statements",
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});
