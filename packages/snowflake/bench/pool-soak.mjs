import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import process from "node:process";
import {
  setTimeout as delay,
  setImmediate as nextTurn,
} from "node:timers/promises";
import { getHeapStatistics } from "node:v8";

import { openPool } from "@rc312/snowflake/session-js";

import { manifest } from "./report.mjs";

const warmupRounds = 30;
const roundsPerCycle = Number(process.argv[2] ?? 4000);
const cycleCount = Number(process.argv[3] ?? 1);
const clients = Number(process.argv[4] ?? 1);
const mode = process.argv[5] ?? (clients === 1 ? "in-memory" : "loopback");

assert.ok(
  mode === "loopback" || mode === "in-memory",
  "Expected loopback or in-memory"
);

assert.ok(
  Number.isSafeInteger(clients) && clients >= 1 && clients <= 16,
  "Expected 1 to 16 clients"
);

const rounds = roundsPerCycle * cycleCount * clients;
const sampleEvery = 50;
const maxConnections = 4;

assert.ok(
  Number.isSafeInteger(roundsPerCycle) &&
    roundsPerCycle > 0 &&
    Number.isSafeInteger(cycleCount) &&
    cycleCount > 0 &&
    rounds <= 20_000,
  "Rounds per cycle and cycle count must be positive integers with at most 20000 total rounds"
);

const cycleSample = globalThis.gc ? "afterGc" : "afterDrain";

const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";
const source = new TextEncoder();
const largeText = "雪".repeat(32_768);

const json = [2, 3, 4, 5].map((id) =>
  source.encode(JSON.stringify([String(id), largeText]))
);

const ipc = await readFile(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
);

const arrowColumns = [
  { name: "ID", precision: 38, scale: 0, type: "fixed" },
  { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
  { name: "B", type: "boolean" },
  { name: "OCTETS", type: "binary" },
  { name: "TXT", type: "text" },
];

const jsonColumns = [
  { name: "ID", scale: 0, type: "fixed" },
  { name: "PAYLOAD", type: "text" },
];

const storage = "https://storage.example.test";

const descriptors = (prefix, count) =>
  Array.from({ length: count }, (_, index) => ({
    rowCount: 1,
    url: `${storage}/${prefix}/${index}`,
  }));

const pointData = {
  queryId,
  queryResultFormat: "json",
  rowset: [["1", "inline"]],
  rowtype: jsonColumns,
  statementTypeId: 4096,
  total: 1,
};

const jsonData = {
  ...pointData,
  chunks: descriptors("json", json.length),
  total: json.length + 1,
};

const arrowData = {
  chunks: descriptors("arrow", 2),
  queryId,
  queryResultFormat: "arrow",
  rowsetBase64: ipc.toString("base64"),
  rowtype: arrowColumns,
  statementTypeId: 4096,
  total: 3,
};

const insertData = {
  ...pointData,
  rowset: [["1"]],
  rowtype: [{ name: "number of rows inserted", scale: 0, type: "fixed" }],
  statementTypeId: 0x31_00,
};

const success = (data) => Response.json({ data, success: true });
const abortResponse = () => Response.json({ success: true });

// By default multiple clients use real response bodies on loopback. The
// control fixture remains in-process so cancellation and renewal are deterministic.
let outstanding = 0;
let peakOutstanding = 0;
let externalBytes = 0;
let logins = 0;
let logouts = 0;
const loggedIn = new Set();

const sockets = new Set();
let peakSockets = 0;
let socketsOpened = 0;
let streams = 0;
let peakStreams = 0;
let completedStreams = 0;

const getPayload = (path) => {
  const [, kind, index] = path.split("/");
  const bytes = kind === "json" ? json[Number(index)] : ipc;
  assert.ok(bytes);

  return bytes;
};

const server =
  mode === "in-memory"
    ? undefined
    : createServer((request, response) => {
        const bytes = getPayload(request.url);
        response.writeHead(200, { "Content-Length": bytes.length });
        response.end(bytes);
      });

if (server) {
  // Advertise a usable idle interval. Sub-second timeouts can make Fetch
  // open a fresh socket for every chunk, exhausting local ephemeral ports.
  server.keepAliveTimeout = 3500;
  server.keepAliveTimeoutBuffer = 0;
  server.on("connection", (socket) => {
    socketsOpened += 1;
    sockets.add(socket);
    peakSockets = Math.max(peakSockets, sockets.size);
    socket.once("close", () => sockets.delete(socket));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
}

const drain = async () => {
  const until = performance.now() + 8000;

  const pending = () => sockets.size > 0 || outstanding > 0;

  while (pending() && performance.now() < until) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Wait for the server's natural idle socket expiry.
    await delay(20);
  }

  assert.equal(
    sockets.size,
    0,
    "storage sockets must drain without forced closure"
  );
  assert.equal(outstanding, 0);
  assert.equal(streams, 0);

  return {
    completedStreams,
    logins,
    logouts,
    outstanding,
    sockets: sockets.size,
    socketsOpened,
    streams,
  };
};

const stream = async (consume, pool) => {
  streams += 1;
  peakStreams = Math.max(peakStreams, streams);

  try {
    await consume(pool);
    completedStreams += 1;
  } finally {
    streams -= 1;
  }
};

const nextSubmission = (signal, client) => {
  const reply = Promise.withResolvers();
  signal.addEventListener("abort", () => reply.reject(signal.reason), {
    once: true,
  });
  client.enteredSubmission.resolve();

  return reply.promise;
};

const statement = (init, client) => {
  const { sqlText } = JSON.parse(new TextDecoder().decode(init.body));

  switch (sqlText) {
    case "SELECT interrupted": {
      return nextSubmission(init.signal, client);
    }

    case "SELECT expired": {
      return Response.json({ code: "390112", success: false });
    }

    case "SELECT json stream": {
      return success(jsonData);
    }

    case "SELECT arrow stream": {
      return success(arrowData);
    }

    case "INSERT INTO soak VALUES (?)": {
      return success(insertData);
    }

    default: {
      assert.equal(sqlText, "SELECT point");

      return success(pointData);
    }
  }
};

const fixtureFetch = (client) => async (input, init) => {
  const url = new URL(input);
  outstanding += 1;
  peakOutstanding = Math.max(peakOutstanding, outstanding);

  try {
    await nextTurn();
    init.signal?.throwIfAborted();

    if (url.origin === storage) {
      const bytes = getPayload(url.pathname);
      externalBytes += bytes.length;

      if (server) {
        return await fetch(
          `http://127.0.0.1:${server.address().port}${url.pathname}`,
          { signal: init.signal }
        );
      }

      return new Response(Uint8Array.from(bytes));
    }

    assert.equal(url.origin, "https://soak.snowflakecomputing.com");

    switch (url.pathname) {
      case "/session/v1/login-request": {
        logins += 1;
        const token = `physical-${logins}`;
        loggedIn.add(token);
        assert.ok(loggedIn.size <= maxConnections * clients);

        return success({ token });
      }

      case "/queries/v1/query-request": {
        return await statement(init, client);
      }

      case "/queries/v1/abort-request": {
        return abortResponse();
      }

      case "/session": {
        const authorization = new Headers(init.headers).get("authorization");

        const token = /^Snowflake Token="(?<token>[^"]+)"$/u.exec(
          authorization ?? ""
        )?.groups?.token;

        assert.ok(loggedIn.delete(token));
        logouts += 1;

        return abortResponse();
      }

      default: {
        return assert.fail("Unexpected fixture request");
      }
    }
  } finally {
    outstanding -= 1;
  }
};

const consumeJson = async (pool) => {
  let rows = 0;

  for await (const [id, text] of pool.streamValues("SELECT json stream")) {
    rows += 1;
    assert.equal(id, BigInt(rows));

    if (rows === 2) {
      assert.equal(text, largeText);
      break;
    }
  }

  assert.equal(rows, 2);
};

const consumeArrow = async (pool) => {
  let chunks = 0;

  for await (const chunk of pool.streamArrowIpc("SELECT arrow stream")) {
    chunks += 1;
    assert.equal(chunk.rowCount, 1);
    assert.equal(chunk.bytes.length, ipc.length);

    if (chunks === 2) {
      break;
    }
  }

  assert.equal(chunks, 2);
};

const workload = async (client, round) => {
  const { pool } = client;
  client.enteredSubmission = Promise.withResolvers();
  const controller = new AbortController();
  const reason = new Error("Fixture caller interrupted");

  const cancelled = assert.rejects(
    pool.queryValues("SELECT interrupted", [], { signal: controller.signal }),
    { message: reason.message }
  );

  await client.enteredSubmission.promise;

  const concurrent = Promise.all([
    pool.queryValues("SELECT point"),
    pool.execute("INSERT INTO soak VALUES (?)", [round]),
    stream(consumeJson, pool),
    stream(consumeArrow, pool),
    assert.rejects(pool.query("SELECT expired"), { code: "390112" }),
  ]);

  controller.abort(reason);
  const [[rows, result]] = await Promise.all([concurrent, cancelled]);
  assert.deepEqual(rows, [[1n, "inline"]]);
  assert.equal(result.rowsAffected, 1n);
  const snapshot = await pool.stats();
  assert.ok(snapshot.open <= maxConnections);
  assert.equal(snapshot.borrowed, 0);
  assert.equal(snapshot.waiting, 0);
};

const memory = () => {
  const { arrayBuffers, external, heapTotal, heapUsed, rss } =
    process.memoryUsage();

  const { total_physical_size: physicalHeap } = getHeapStatistics();

  return { arrayBuffers, external, heapTotal, heapUsed, physicalHeap, rss };
};

// Linux may continue counting reclaimable anonymous pages in RSS. Read
// aggregate counters only at settled boundaries, outside workload timing.
const linuxPages = async () => {
  if (process.platform !== "linux") {
    return;
  }

  const rollup = await readFile("/proc/self/smaps_rollup", "utf-8").catch(
    () => null
  );

  if (rollup === null) {
    return;
  }

  const bytes = (name) => {
    const value = rollup
      .split("\n")
      .find((line) => line.startsWith(`${name}:`))
      ?.split(/\s+/u)[1];

    return value === undefined ? undefined : Number(value) * 1024;
  };

  return {
    anonymous: bytes("Anonymous"),
    lazyFree: bytes("LazyFree"),
    privateDirty: bytes("Private_Dirty"),
    rss: bytes("Rss"),
  };
};

const settledMemory = async () => ({
  ...memory(),
  linuxPages: await linuxPages(),
});

const baselineMemory = async () => {
  await nextTurn();
  globalThis.gc?.();
  await nextTurn();
  globalThis.gc?.();

  return settledMemory();
};

const all = [];

// Sample after dropping the harness’s last strong references. WeakRef is
// diagnostic only. Resource closure is asserted independently of GC timing.
const afterRelease = async () => {
  const refs = all.map(({ pool }) => new WeakRef(pool));
  all.length = 0;
  const released = await baselineMemory();
  await delay(1000);
  const idle = await baselineMemory();

  const reachable = () =>
    refs.filter((ref) => ref.deref() !== undefined).length;

  if (!globalThis.gc) {
    // Let Node schedule its own collections. A single second can miss the
    // runtime returning pages to the OS after activity stops.
    await delay(4000);
    const idle5s = await settledMemory();
    await delay(10_000);
    const idle15s = await settledMemory();
    await delay(15_000);
    const idle30s = await settledMemory();

    return {
      idle,
      idle15s,
      idle30s,
      idle5s,
      reachablePools: reachable(),
      released,
    };
  }

  // Leave the ordinary samples above intact. Let WeakRef targets unpin
  // before asking V8 how much more memory it can release under pressure.
  const reachablePools = reachable();
  await nextTurn();
  globalThis.gc({ flavor: "last-resort", type: "major" });
  const afterPressure = await settledMemory();

  return { afterPressure, idle, reachablePools, released };
};

const runRound = (round) =>
  Promise.all(all.map((client) => workload(client, round)));

const stats = async () => {
  const snapshots = await Promise.all(all.map(({ pool }) => pool.stats()));

  return Object.fromEntries(
    Object.keys(snapshots[0]).map((key) => [
      key,
      snapshots.reduce((n, snapshot) => n + snapshot[key], 0),
    ])
  );
};

const close = () => Promise.all(all.map(({ pool }) => pool.close()));

const measureCycle = async (completedRounds, sampledHigh) => {
  const start = performance.now();

  for (let round = 1; round <= roundsPerCycle; round += 1) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Each round drains before the next one.
    await runRound(completedRounds + round);

    if (round % sampleEvery === 0 || round === roundsPerCycle) {
      const sample = memory();

      for (const metric of Object.keys(sampledHigh)) {
        sampledHigh[metric] = Math.max(sampledHigh[metric], sample[metric]);
      }
    }
  }

  const elapsedMs = performance.now() - start;
  const resources = await drain();
  const sample = await baselineMemory();
  const snapshot = await stats();
  assert.equal(snapshot.borrowed, 0);
  assert.equal(snapshot.waiting, 0);
  assert.equal(outstanding, 0);
  assert.equal(snapshot.open, loggedIn.size);

  return {
    [cycleSample]: sample,
    elapsedMs,
    outstanding,
    pool: snapshot,
    resources,
  };
};

const openClients = async () => {
  for (let index = 0; index < clients; index += 1) {
    const client = {};
    // oxlint-disable-next-line eslint/no-await-in-loop -- Retain ownership of every pool if the next one fails to start.
    client.pool = await openPool(
      {
        account: "soak",
        fetch: fixtureFetch(client),
        parameters: { AUTOCOMMIT: true },
        streamChunkConcurrency: 2,
        token: "fixture",
        username: "fixture",
      },
      { maxConnections, maxWaiting: 8, minConnections: 1 }
    );
    all.push(client);
  }
};

try {
  await openClients();

  for (let round = 0; round < warmupRounds; round += 1) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Each round drains before the next one.
    await runRound(round);
  }

  const baselineResources = await drain();
  const baseline = await baselineMemory();
  const baselinePool = await stats();
  peakStreams = 0;
  peakSockets = 0;
  const beforeBytes = externalBytes;
  peakOutstanding = outstanding;
  const sampledHigh = memory();
  const cycles = [];

  for (let cycle = 0; cycle < cycleCount; cycle += 1) {
    // oxlint-disable-next-line eslint/no-await-in-loop -- Drain each cycle before starting the next.
    cycles.push(await measureCycle(cycle * roundsPerCycle, sampledHigh));
  }

  const elapsedMs = cycles.reduce((total, cycle) => total + cycle.elapsedMs, 0);
  const lastCycle = cycles.at(-1);

  const {
    [cycleSample]: drainedMemory,
    outstanding: outstandingBeforeClose,
    pool: drained,
  } = lastCycle;

  const shutdown = performance.now();
  await close();
  const shutdownMs = performance.now() - shutdown;
  const closed = await stats();
  const closedResources = await drain();
  assert.equal(
    completedStreams - baselineResources.completedStreams,
    rounds * 2
  );

  if (server) {
    assert.ok(peakSockets > 0);
  }

  const recoveredMemory = await baselineMemory();
  assert.equal(outstanding, 0);
  assert.equal(loggedIn.size, 0);
  assert.equal(logins, logouts);
  assert.equal(closed.open, 0);
  assert.equal(closed.waiting, 0);
  assert.equal(closed.borrowed, 0);
  assert.equal(closed.retired - baselinePool.retired, rounds * 2);

  const release = await afterRelease();
  process.stdout.write(
    `${JSON.stringify(
      {
        baselineResources,
        clients,
        closed,
        closedResources,
        cycles,
        drained,
        elapsedMs,
        externalBytes: externalBytes - beforeBytes,
        manifest: manifest("pool-soak", mode, {
          seed: "fixed JSON text and connector-result.arrow",
          warmups: warmupRounds,
        }),
        memoryBytes: {
          baseline,
          drained: drainedMemory,
          recovered: recoveredMemory,
          ...release,
          sampledHigh,
        },
        node: process.version,
        outstandingBeforeClose,
        peakOutstanding,
        peakSockets,
        peakStreams,
        platform: `${process.platform}/${process.arch}`,
        rounds,
        roundsPerCycle,
        shutdownMs,
        warmupRounds,
      },
      null,
      2
    )}\n`
  );
} finally {
  try {
    await close();
  } finally {
    await server?.[Symbol.asyncDispose]();
  }
}
