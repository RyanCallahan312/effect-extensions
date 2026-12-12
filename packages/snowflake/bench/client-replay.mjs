import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { arch, platform, version } from "node:process";

import { Effect, ManagedRuntime, Redacted } from "effect";

import { layer, SnowflakeClient } from "../dist/client.js";
import { createClient } from "../dist/js.js";
import {
  consumeEffect,
  consumeJs,
  measure,
  summarize,
  verifyPair,
} from "./measure.mjs";

const rowCount = 20_000;
const partitionSize = 10_000;
const warmups = 5;
const trials = 15;
const workload = { rows: rowCount, sql: "SELECT ID, PAYLOAD", streamed: true };
const credentials = { account: "fixture-account", token: "fixture-token" };

const expectedHash = createHash("sha256");

const rows = Array.from({ length: rowCount }, (_, index) => {
  const id = String(index + 1);
  const payload = createHash("sha256").update(id).digest("hex");
  expectedHash.update(payload).update("\n");

  return [id, payload];
});

const expected = { rows: rowCount, sha256: expectedHash.digest("hex") };
const encode = (value) => new TextEncoder().encode(JSON.stringify(value));
const handle = "fixture-statement";
const statements = "/api/v2/statements";

const partitionZero = encode({
  data: rows.slice(0, partitionSize),
  resultSetMetaData: {
    format: "jsonv2",
    numRows: rowCount,
    partitionInfo: [{ rowCount: partitionSize }, { rowCount: partitionSize }],
    rowType: [
      { name: "ID", type: "TEXT" },
      { name: "PAYLOAD", type: "TEXT" },
    ],
  },
  statementHandle: handle,
});

const partitionOne = encode({ data: rows.slice(partitionSize) });
const status = encode({ statementHandle: handle });

const jsonResponse = (body, responseStatus = 200) =>
  new Response(body, {
    headers: { "Content-Type": "application/json" },
    status: responseStatus,
  });

const partitionBodies = [partitionZero, partitionOne];

const parsedPartitions = await Promise.all(
  partitionBodies.map((bytes) => jsonResponse(bytes).json())
);

const consumeWireRows = (data, accept) => {
  for (const [ID, PAYLOAD] of data) {
    accept({ ID, PAYLOAD });
  }
};

const realFetch = globalThis.fetch;
let requests = 0;

globalThis.fetch = (input, init) => {
  const url = new URL(input instanceof Request ? input.url : input);

  const method =
    init?.method ?? (input instanceof Request ? input.method : "GET");

  assert.equal(url.hostname, "fixture-account.snowflakecomputing.com");
  requests += 1;

  if (url.pathname === statements && method === "POST") {
    return Promise.resolve(jsonResponse(status, 202));
  }

  assert.equal(method, "GET");
  assert.equal(url.pathname, `${statements}/${handle}`);
  const partition = url.searchParams.get("partition");
  assert.ok(partition === null || partition === "1");

  return Promise.resolve(
    jsonResponse(partition === null ? partitionZero : partitionOne)
  );
};

const runtime = ManagedRuntime.make(
  layer({
    ...credentials,
    token: Redacted.make(credentials.token),
  })
);

const js = createClient(credentials);

const inputs = [
  {
    label: "Pre-parsed JSON row consumption (no transport validation)",
    requests: 0,
    run: (accept) => {
      for (const { data } of parsedPartitions) {
        consumeWireRows(data, accept);
      }
    },
    samples: [],
  },
  {
    label: "Response.json + row consumption (no transport validation)",
    requests: 0,
    run: async (accept) => {
      for (const bytes of partitionBodies) {
        // oxlint-disable-next-line eslint/no-await-in-loop -- Match sequential partition consumption.
        const { data } = await jsonResponse(bytes).json();

        consumeWireRows(data, accept);
      }
    },
    samples: [],
  },
  {
    label: "Effect chunk consumer",
    requests: 3,
    run: (accept) =>
      runtime.runPromise(
        SnowflakeClient.pipe(
          Effect.flatMap((client) => consumeEffect(workload, client, accept))
        )
      ),
    samples: [],
  },
  {
    label: "JS row iterator",
    requests: 3,
    run: (accept) => consumeJs(workload, js, accept),
    samples: [],
  },
  {
    label: "JS raw batch iterator",
    requests: 3,
    run: async (accept) => {
      for await (const { rows: wireRows } of js.streamRawBatches(
        workload.sql
      )) {
        consumeWireRows(wireRows, accept);
      }
    },
    samples: [],
  },
  {
    label: "JS batch iterator",
    requests: 3,
    run: async (accept) => {
      for await (const batch of js.streamBatches(workload.sql)) {
        for (const row of batch) {
          accept(row);
        }
      }
    },
    samples: [],
  },
];

try {
  // Rotate order and wait for each run so timings never include concurrent paths.
  for (let iteration = 0; iteration < warmups + trials; iteration += 1) {
    const offset = iteration % inputs.length;

    for (const input of [...inputs.slice(offset), ...inputs.slice(0, offset)]) {
      requests = 0;
      // oxlint-disable-next-line eslint/no-await-in-loop -- Runs must never overlap.
      const result = await measure(workload, input.run);
      assert.equal(requests, input.requests);
      verifyPair(result, expected);

      if (iteration >= warmups) {
        input.samples.push(result);
      }
    }
  }

  console.log(
    JSON.stringify(
      {
        fixture: {
          partitions: [partitionZero.byteLength, partitionOne.byteLength],
          rows: rowCount,
          rowsPerPartition: partitionSize,
          sha256: expected.sha256,
        },
        platform: `${platform} ${arch}`,
        results: Object.fromEntries(
          inputs.map(({ label, samples }) => [label, summarize(samples)])
        ),
        runtime: version,
        trials,
        warmups,
      },
      null,
      2
    )
  );
} finally {
  globalThis.fetch = realFetch;
  await Promise.all([js.close(), runtime.dispose()]);
}
