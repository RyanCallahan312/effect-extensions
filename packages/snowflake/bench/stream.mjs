import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { argv, version } from "node:process";
import { setTimeout as delay } from "node:timers/promises";

import { createClient } from "../dist/js.js";

const partitionSize = 4096;
const partitionCount = 16;
const rowCount = partitionSize * partitionCount;
const [latencyFlag, ...extra] = argv.slice(2);
const latencyPattern = /^--latency-ms=(?<ms>\d+)$/u;

const latencyValue =
  latencyFlag === undefined
    ? "0"
    : latencyPattern.exec(latencyFlag)?.groups?.ms;

const latencyMs = Number(latencyValue);

if (extra.length > 0 || !Number.isInteger(latencyMs) || latencyMs > 250) {
  throw new Error("Usage: node bench/stream.mjs [--latency-ms=0..250]");
}

const parts = Array.from({ length: partitionCount }, (_partition, part) =>
  Array.from({ length: partitionSize }, (_, index) => {
    const id = part * partitionSize + index;

    return [String(id), `name-${id}`];
  })
);

const handle = "stream-benchmark";
const expectedRows = parts.flat();

const first = {
  data: parts[0],
  resultSetMetaData: {
    numRows: rowCount,
    partitionInfo: parts.map((rows) => ({ rowCount: rows.length })),
    rowType: [
      { name: "ID", type: "TEXT" },
      { name: "NAME", type: "TEXT" },
    ],
  },
  statementHandle: handle,
};

const encoder = new TextEncoder();

const responses = parts.map((data, index) =>
  encoder.encode(JSON.stringify(index === 0 ? first : { data }))
);

const sql = "SELECT ID, NAME FROM EXPORT ORDER BY ID";

const namedRow = { batched: false, columns: ["ID", "NAME"], method: "stream" };
const namedBatch = { ...namedRow, batched: true, method: "streamBatches" };

const positionalRow = {
  batched: false,
  columns: [0, 1],
  method: "streamValues",
};

const positionalBatch = {
  ...positionalRow,
  batched: true,
  method: "streamValueBatches",
};

const modes =
  latencyFlag === undefined
    ? [
        { ...namedRow, concurrency: 1, name: "named row" },
        { ...namedBatch, concurrency: 1, name: "named batch" },
        { ...positionalRow, concurrency: 1, name: "positional row" },
        { ...positionalBatch, concurrency: 1, name: "positional batch" },
      ]
    : [
        { ...namedBatch, concurrency: 1, name: "serial batches" },
        { ...namedBatch, concurrency: 4, name: "concurrent batches" },
      ];

const trials = modes.map((mode) => ({
  ...mode,
  client: createClient({
    account: "fixture",
    asyncExecution: false,
    streamPartitionConcurrency: mode.concurrency,
    token: "fixture",
  }),
  samples: [],
}));

const originalFetch = globalThis.fetch;
const requests = [];
let activeGets = 0;
let peakGets = 0;

// Serve prebuilt UTF-8 response bodies. Driver parsing, decoding and the
// consumer API are timed. The optional delay models independent partition GETs.
globalThis.fetch = async (url, init) => {
  const target = new URL(url);
  assert.equal(target.origin, "https://fixture.snowflakecomputing.com");
  const index = Number(target.searchParams.get("partition"));
  assert.equal(init.method, index === 0 ? "POST" : "GET");
  assert.equal(
    target.pathname,
    index === 0 ? "/api/v2/statements" : `/api/v2/statements/${handle}`
  );
  assert.ok(responses[index], "partition must exist");
  requests.push(index);

  if (index > 0 && latencyMs > 0) {
    activeGets += 1;
    peakGets = Math.max(peakGets, activeGets);

    try {
      await delay(latencyMs, undefined, { signal: init.signal });
    } finally {
      activeGets -= 1;
    }
  }

  return new Response(responses[index], {
    headers: { "content-type": "application/json" },
  });
};

const measure = async ({
  batched,
  client,
  columns: [id, name],
  concurrency,
  method,
}) => {
  let count = 0;
  requests.length = 0;
  peakGets = 0;
  const start = performance.now();

  const consume = (row) => {
    const expected = expectedRows[count];
    assert.equal(row[id], expected[0]);
    assert.equal(row[name], expected[1]);
    count += 1;
  };

  if (batched) {
    for await (const rows of client[method](sql)) {
      for (const row of rows) {
        consume(row);
      }
    }
  } else {
    for await (const row of client[method](sql)) {
      consume(row);
    }
  }

  const ms = performance.now() - start;
  assert.equal(count, rowCount);
  assert.deepEqual(
    requests.toSorted((left, right) => left - right),
    parts.map((_part, index) => index)
  );

  if (latencyMs > 0) {
    assert.equal(peakGets, concurrency);
  }

  return ms;
};

try {
  for (let trial = 0; trial < 16; trial += 1) {
    const offset = trial % trials.length;
    const order = [...trials.slice(offset), ...trials.slice(0, offset)];

    for (const mode of order) {
      // oxlint-disable-next-line no-await-in-loop -- Measure one consumer at a time.
      const ms = await measure(mode);

      if (trial >= 4) {
        mode.samples.push(ms);
      }
    }
  }

  console.log(
    `${version}: ${rowCount} rows, ${partitionCount} in-memory HTTP responses, 12 paired trials`
  );

  if (latencyFlag !== undefined) {
    console.log(
      `Simulated ${latencyMs} ms per partition GET. No network, warehouse, or gzip cost.`
    );
  }

  for (const { name, samples } of trials) {
    const sorted = samples.toSorted((left, right) => left - right);
    const median = (sorted[5] + sorted[6]) / 2;
    console.log(
      `${name}: ${median.toFixed(2)} ms median (${sorted[0].toFixed(2)}–${sorted.at(-1).toFixed(2)} ms)`
    );
  }
} finally {
  globalThis.fetch = originalFetch;
  await Promise.all(trials.map(({ client }) => client.close()));
}
