import assert from "node:assert/strict";
import { test } from "node:test";

import { openConnectorArrow } from "./connector-arrow.mjs";

const unused = () => assert.fail("unexpectedly produced a batch");

const readFixture = (bytes) => {
  assert.deepEqual([...bytes], [1, 2, 3]);

  return ["batch"];
};

test("requires inline Arrow bytes for every query and reuses the session", async () => {
  const results = [
    { queryResultFormat: "arrow", rowsetBase64: "AQID" },
    { queryResultFormat: "arrow", rowsetBase64: "AQID" },
    { queryResultFormat: "json", rowset: [["different format"]] },
    {
      chunks: [{ url: "https://unused.invalid" }],
      queryResultFormat: "arrow",
      rowsetBase64: "AQID",
    },
  ];

  const paths = [];

  const prototype = await openConnectorArrow(
    "http://127.0.0.1:54321",
    (url, init) => {
      paths.push(url.pathname);

      if (url.pathname === "/session/v1/login-request") {
        return Promise.resolve(
          Response.json({ data: { token: "fixture-token" }, success: true })
        );
      }

      assert.equal(
        init.headers.get("authorization"),
        'Snowflake Token="fixture-token"'
      );

      if (url.pathname === "/session") {
        assert.equal(url.searchParams.get("delete"), "true");

        return Promise.resolve(Response.json({ success: true }));
      }

      const data = results.shift();

      return Promise.resolve(Response.json({ data, success: true }));
    }
  );

  const batches = [];

  const result = await prototype.query("SELECT 1", readFixture, (batch) =>
    batches.push(batch)
  );

  assert.deepEqual(batches, ["batch"]);
  assert.equal(result.connectorBatches, 1);

  const alternative = await prototype.query(
    "SELECT 1",
    (bytes) => {
      assert.deepEqual([...bytes], [1, 2, 3]);

      return ["other reader"];
    },
    (batch) => batches.push(batch)
  );

  assert.equal(alternative.connectorBatches, 1);
  assert.deepEqual(batches, ["batch", "other reader"]);

  await assert.rejects(prototype.query("SELECT 2", unused, unused), /arrow/u);
  await assert.rejects(
    prototype.query("SELECT 3", unused, unused),
    /remote Arrow chunks/u
  );
  await prototype.close();
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});
