import assert from "node:assert/strict";
import path from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";

import { ManagedRuntime, Redacted } from "effect";

const build = process.env.BENCH_DESCRIBE_BUILD;

const entry = (name) =>
  build
    ? pathToFileURL(path.resolve(build, name)).href
    : new URL(`../dist/${name}`, import.meta.url).href;

const { openSession } = await import(entry("session-js.js"));
const { ConnectorSession, describe, layer } = await import(entry("session.js"));

const port = Number(process.env.FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const sql = process.env.BENCH_DESCRIBE_SQL;

assert.ok(sql);

const nativeFetch = globalThis.fetch;
let active;
let capturedBody;

const traceResponse = (response, trace) => {
  trace.headersAt = performance.now();
  const read = response.arrayBuffer.bind(response);
  Object.defineProperty(response, "arrayBuffer", {
    value: async () => {
      trace.readAt = performance.now();
      const bytes = await read();
      trace.bodyAt = performance.now();

      if (trace.mode === "trace") {
        capturedBody = bytes;
      }

      trace.responseBytes = bytes.byteLength;

      return bytes;
    },
  });

  return response;
};

globalThis.fetch = (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://describe-bench.snowflakecomputing.com");

  const destination = `http://127.0.0.1:${port}${url.pathname}${url.search}`;
  const trace = active;

  if (trace === undefined) {
    return nativeFetch(destination, init);
  }

  assert.equal(url.pathname, "/queries/v1/query-request");
  assert.equal(trace.fetchAt, undefined);
  trace.fetchAt = performance.now();

  if (trace.mode === "replay") {
    assert.ok(capturedBody);

    return Promise.resolve(traceResponse(new Response(capturedBody), trace));
  }

  return nativeFetch(destination, init).then((response) =>
    traceResponse(response, trace)
  );
};

const config = {
  account: "describe-bench",
  database: "BENCH_DB",
  schema: "PUBLIC",
  token: "fixture",
  username: "fake",
};

const normalize = ({ fields, name, nullable, precision, scale, type }) => {
  const column = {
    name: name ?? null,
    nullable,
    precision: precision ?? null,
    scale: scale ?? null,
    type: type.toLowerCase(),
  };

  if (fields !== undefined) {
    column.fields = fields.map(normalize);
  }

  return column;
};

const runtime = ManagedRuntime.make(
  layer({ ...config, token: Redacted.make(config.token) })
);

const session = await openSession(config, {
  signal: AbortSignal.timeout(10_000),
});

try {
  await runtime.runPromise(ConnectorSession, {
    signal: AbortSignal.timeout(10_000),
  });
  console.log(
    JSON.stringify({ node: process.version, platform: process.platform })
  );

  const stdin = createInterface({ input: process.stdin, terminal: false });

  for await (const command of stdin) {
    const [prefix, suffix] = command.split("-");
    const mode = suffix ?? prefix;
    assert.ok(mode === "js" || mode === "effect");
    const trace = suffix === undefined ? undefined : { mode: prefix };
    active = trace;
    const options = { signal: AbortSignal.timeout(10_000) };
    const started = performance.now();

    const result =
      mode === "js"
        ? await session.describe(sql, undefined, options)
        : await runtime.runPromise(describe(sql), options);

    const ended = performance.now();
    active = undefined;
    const clientMs = ended - started;

    assert.match(result.queryId, /^[0-9a-f-]+$/iu);
    assert.equal(result.numberOfBinds, 0);

    const columns = result.columns.map(normalize);

    let phases;

    if (trace !== undefined) {
      const { bodyAt, fetchAt, headersAt, readAt, responseBytes } = trace;
      assert.ok(
        started <= fetchAt &&
          fetchAt <= headersAt &&
          headersAt <= readAt &&
          readAt <= bodyAt &&
          bodyAt <= ended
      );
      phases = {
        bodyReadMs: bodyAt - readAt,
        bodyToResultMs: ended - bodyAt,
        fetchToHeadersMs: headersAt - fetchAt,
        headersToReadMs: readAt - headersAt,
        publicToFetchMs: fetchAt - started,
        responseBytes,
      };
    }

    console.log(
      JSON.stringify({ clientMs, columns, phases, queryId: result.queryId })
    );
  }
} finally {
  await Promise.all([session.close(), runtime.dispose()]);
  globalThis.fetch = nativeFetch;
}
