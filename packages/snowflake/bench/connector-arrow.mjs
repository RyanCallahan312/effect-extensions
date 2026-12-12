import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";

export const openConnectorArrow = async (origin, fetch) => {
  const endpoint = new URL(origin);
  assert.equal(endpoint.hostname, "127.0.0.1");
  assert.equal(endpoint.protocol, "http:");

  const post = (path, payload, authorization) => {
    const headers = new Headers({
      "accept-encoding": "gzip",
      "content-type": "application/json",
    });

    if (authorization !== undefined) {
      headers.set("authorization", authorization);
    }

    const url = new URL(path, endpoint);
    url.searchParams.set("requestId", randomUUID());

    return fetch(url, {
      body: JSON.stringify(payload),
      headers,
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(30_000),
    });
  };

  const login = await post(
    "/session/v1/login-request?databaseName=BENCH_DB&schemaName=PUBLIC",
    {
      data: {
        ACCOUNT_NAME: "fake",
        LOGIN_NAME: "fake",
        PASSWORD: "fake",
        SESSION_PARAMETERS: {},
      },
    }
  );

  assert.ok(login.ok, "fixture connector login must complete");
  const session = await login.json();
  assert.ok(
    session.success && session.data?.token,
    "fixture connector must return a token"
  );
  const auth = `Snowflake Token="${session.data.token}"`;
  let sequenceId = 0;

  const query = async (sql, readBatches, acceptBatch) => {
    const start = performance.now();
    sequenceId += 1;

    const response = await post(
      "/queries/v1/query-request",
      { sequenceId, sqlText: sql },
      auth
    );

    const headers = performance.now();
    assert.ok(response.ok, "connector query HTTP request failed");
    const body = await response.json();
    const parsed = performance.now();
    assert.ok(body.success, "connector query failed");
    const { chunks, queryResultFormat, rowset, rowsetBase64 } = body.data;
    assert.equal(queryResultFormat, "arrow");
    assert.equal(
      rowset,
      undefined,
      "expected Arrow IPC as the only row source"
    );
    assert.ok(rowsetBase64, "expected nonempty inline Arrow IPC");
    assert.ok(
      !chunks?.length,
      "remote Arrow chunks are outside this prototype"
    );
    const reader = readBatches(Buffer.from(rowsetBase64, "base64"));
    let pullStart = performance.now();
    const connectorBase64AndReaderMs = pullStart - parsed;
    let connectorBatches = 0;
    let connectorConsumeAndSinkMs = 0;
    let connectorPullBatchesMs = 0;

    for (const batch of reader) {
      const consumeStart = performance.now();
      connectorPullBatchesMs += consumeStart - pullStart;
      connectorBatches += 1;
      acceptBatch(batch);
      pullStart = performance.now();
      connectorConsumeAndSinkMs += pullStart - consumeStart;
    }

    connectorPullBatchesMs += performance.now() - pullStart;

    return {
      connectorBase64AndReaderMs,
      connectorBatches,
      connectorBodyAndJsonMs: parsed - headers,
      connectorConsumeAndSinkMs,
      connectorFetchHeadersMs: headers - start,
      connectorPullBatchesMs,
    };
  };

  const close = async () => {
    const response = await post("/session?delete=true", {}, auth);
    assert.ok(response.ok, "fixture connector logout must complete");
    await response.arrayBuffer();
  };

  return { close, query };
};
