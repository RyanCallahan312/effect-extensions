import assert from "node:assert/strict";
import { createRequire } from "node:module";
import path from "node:path";
import { arch, platform, version } from "node:process";
import { promisify } from "node:util";

import { ManagedRuntime, Redacted } from "effect";

import { openSession } from "../dist/session-js.js";
import { ConnectorSession, getQueryStatus, layer } from "../dist/session.js";

const origin = process.env.STATUS_ORIGIN;
const nativeFetch = globalThis.fetch;

const config = {
  account: "status-fixture",
  token: "fixture-token",
  username: "fixture",
};

globalThis.fetch = (input, init) => {
  const url = new URL(input);
  assert.equal(url.hostname, "status-fixture.snowflakecomputing.com");

  return nativeFetch(origin + url.pathname + url.search, init);
};

const require = createRequire(
  path.join(process.env.SNOWFLAKE_REFERENCE_NODE, "package.json")
);

const sdk = require("snowflake-sdk");
const sdkVersion = require("snowflake-sdk/package.json").version;

assert.equal(sdkVersion, "2.3.1");

sdk.configure({ logLevel: "OFF" });

const official = sdk.createConnection({
  accessUrl: origin,
  account: config.account,
  authenticator: "OAUTH",
  token: config.token,
  username: config.username,
});

const js = await openSession(config);

const runtime = ManagedRuntime.make(
  layer({ ...config, token: Redacted.make(config.token) })
);

const sqlText = "SELECT 'status probe' AS VALUE";

const metrics = async () => {
  const response = await nativeFetch(`${origin}/__status_metrics`);
  assert.ok(response.ok);

  return response.json();
};

const summary = (numbers) => {
  const sorted = numbers.toSorted((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);

  return {
    max: sorted.at(-1),
    median:
      sorted.length % 2 === 0
        ? (sorted[middle - 1] + sorted[middle]) / 2
        : sorted[middle],
    min: sorted[0],
    p95: sorted[Math.ceil(0.95 * sorted.length) - 1],
  };
};

await promisify(official.connect.bind(official))();

try {
  const first = await js.execute(sqlText);

  const second = await runtime.runPromise(
    ConnectorSession.use((session) => session.execute(sqlText))
  );

  const completion = Promise.withResolvers();
  official.execute({
    complete(error, statement, rows) {
      if (error) {
        completion.reject(error);
      } else {
        completion.resolve({ rows, statement });
      }
    },
    sqlText,
  });
  const sdkResult = await completion.promise;
  assert.deepEqual(sdkResult.rows, [{ VALUE: "status probe" }]);

  const ids = {
    effect: second.queryId,
    js: first.queryId,
    officialNode: sdkResult.statement.getQueryId(),
  };

  const routes = {
    effect: () => runtime.runPromise(getQueryStatus(ids.effect)),
    js: () => js.getQueryStatus(ids.js),
    officialNode: () => official.getQueryStatus(ids.officialNode),
  };

  const names = Object.keys(routes);
  const warmupRecords = await metrics();
  const warmupBefore = warmupRecords.statuses.length;

  for (const name of names) {
    for (let trial = 0; trial < 6; trial += 1) {
      // oxlint-disable-next-line no-await-in-loop -- Warm the sessions without overlapping requests.
      assert.equal(await routes[name](), "SUCCESS");
    }
  }

  const beforeRecords = await metrics();
  const before = beforeRecords.statuses.length;
  assert.equal(before - warmupBefore, 18);
  const blocks = [];

  for (let trial = 0; trial < 24; trial += 1) {
    const offset = Math.floor(trial / 2) % names.length;
    const forward = [...names.slice(offset), ...names.slice(0, offset)];
    const order = trial % 2 === 0 ? forward : forward.toReversed();
    const samples = [];

    for (const name of order) {
      const start = performance.now();
      // oxlint-disable-next-line no-await-in-loop -- Compare one public query-status call at a time.
      const status = await routes[name]();
      const wallMs = performance.now() - start;
      assert.equal(status, "SUCCESS");
      samples.push({ name, wallMs });
    }

    blocks.push(samples);
  }

  const serverRecords = await metrics();
  const records = serverRecords.statuses.slice(before);
  assert.equal(records.length, 72);
  assert.equal(serverRecords.requests - beforeRecords.requests, records.length);
  const samples = blocks.flat();

  for (const [index, record] of records.entries()) {
    const sample = samples[index];
    assert.equal(record.path, `/monitoring/queries/${ids[sample.name]}`);
    assert.equal(record.prepared, false);
    assert.deepEqual(record.queries, [{ status: "SUCCESS" }]);
    Object.assign(sample, {
      bodyBytes: record.bodyBytes,
      handlerMs: record.handlerMs,
      handlerSubtractedMs: sample.wallMs - record.handlerMs,
      requests: 1,
    });
  }

  const results = Object.fromEntries(
    names.map((name) => {
      const trials = samples.filter((sample) => sample.name === name);

      return [
        name,
        Object.fromEntries(
          [
            "bodyBytes",
            "handlerMs",
            "handlerSubtractedMs",
            "requests",
            "wallMs",
          ].map((key) => [key, summary(trials.map((sample) => sample[key]))])
        ),
      ];
    })
  );

  const paired = Object.fromEntries(
    ["effect", "js"].map((name) => [
      name,
      {
        officialMinusConnectorWallMs: summary(
          blocks.map(
            (block) =>
              block.find((sample) => sample.name === "officialNode").wallMs -
              block.find((sample) => sample.name === name).wallMs
          )
        ),
      },
    ])
  );

  process.stdout.write(
    `${JSON.stringify(
      {
        blocks,
        methodology:
          "One snapshot GET per sample on a warm session against the actual Fakesnow status handler. Every client first submits the same SQL on its own session, outside timing. The fixture converts only the verified untimed setup Arrow response to JSON for official SDK compatibility. All 72 measured responses have identical SUCCESS status and bytes; no SQL or poll in measured work. The 24 blocks rotate and reverse three clients. Handler-subtracted wall includes transfer, scheduling and client work.",
        node: { arch, platform, version },
        paired,
        results,
        sdkVersion,
      },
      null,
      2
    )}\n`
  );
} finally {
  await Promise.all([
    js.close(),
    runtime.dispose(),
    promisify(official.destroy.bind(official))(),
  ]);
  globalThis.fetch = nativeFetch;
}
