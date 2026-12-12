import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";

import {
  Context,
  Effect,
  Layer,
  ManagedRuntime,
  Predicate,
  Redacted,
  Schema,
} from "effect";
import { FetchHttpClient } from "effect/http";

import { readSnowflakeArrow } from "../dist/internal/arrow.js";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- Compose the offline transport-only benchmark layer.
import { makeSessionTransport } from "../dist/internal/session-transport.js";
import { ConnectorSession, layerWithHttpClient } from "../dist/session.js";
import { profileRowQueries } from "./row-cpu-profile.mjs";
import { verify } from "./typed-decode-fixture.mjs";

const warmups = 4;

const open = ({ bytes, columns, total }, binaryMode) =>
  readSnowflakeArrow(bytes, columns, total, binaryMode);

const project = ({ batches, names }, positional) => {
  const rows = [];

  if (positional) {
    for (const batch of batches) {
      for (let row = 0; row < batch.numRows; row += 1) {
        // oxlint-disable-next-line unicorn/no-new-array -- Match the driver's fixed-width positional allocation.
        const record = new Array(names.length);

        for (let column = 0; column < names.length; column += 1) {
          record[column] = batch.get(row, column);
        }

        rows.push(record);
      }
    }

    return rows;
  }

  for (const batch of batches) {
    for (let row = 0; row < batch.numRows; row += 1) {
      const record = {};

      for (let column = 0; column < names.length; column += 1) {
        record[names[column]] = batch.get(row, column);
      }

      rows.push(record);
    }
  }

  return rows;
};

const summarize = (samples) => {
  const sorted = samples.toSorted((left, right) => left - right);
  const middle = sorted.length / 2;

  return {
    max: sorted.at(-1),
    median: (sorted[middle - 1] + sorted[middle]) / 2,
    min: sorted[0],
    samples,
  };
};

export const profileEnvelope = (body, ipc) => {
  // This is the conversion performed inside Effect's Fetch response.text.
  const decodeText = () => new TextDecoder().decode(body);
  const text = decodeText();
  const envelope = JSON.parse(text);
  const encoded = envelope.data.rowsetBase64;
  assert.ok(Predicate.isString(encoded));

  const decodeBase64 = Schema.decodeUnknownEffect(Schema.Uint8ArrayFromBase64);
  const decodeIpc = () => Effect.runSync(decodeBase64(encoded));
  assert.deepEqual(decodeIpc(), ipc);

  const phases = [
    {
      check: (output) => assert.equal(output, text),
      name: "utf8TextDecoderProxy",
      run: decodeText,
      samples: [],
    },
    {
      check: (output) => assert.deepEqual(output, envelope),
      name: "jsonParseProxy",
      run: () => JSON.parse(text),
      samples: [],
    },
    {
      check: (output) => assert.deepEqual(output, ipc),
      name: "base64SchemaDecodeProxy",
      run: decodeIpc,
      samples: [],
    },
  ];

  const envelopeRounds = 12;

  for (let block = 0; block < warmups + envelopeRounds; block += 1) {
    const rotation = Math.floor(block / 2) % phases.length;
    const ordered = [...phases.slice(rotation), ...phases.slice(0, rotation)];
    const order = block % 2 === 0 ? ordered : ordered.toReversed();

    for (const { check, run, samples } of order) {
      globalThis.gc();
      const start = performance.now();
      const output = run();
      const elapsed = performance.now() - start;
      check(output);

      if (block >= warmups) {
        samples.push(elapsed);
      }
    }
  }

  return {
    base64Characters: encoded.length,
    bodyBytes: body.byteLength,
    ipcBytes: ipc.byteLength,
    ipcSha256: createHash("sha256").update(ipc).digest("hex"),
    methodology:
      "Independent proxies on the captured body: a new TextDecoder decodes the in-memory response bytes, JSON.parse consumes the decoded text, and the same Effect Schema.Uint8ArrayFromBase64 decoder consumes the parsed rowsetBase64 using Effect.runSync. Each phase uses a prepared input and verifies exact output outside timing. Fetch, HTTP, envelope validation and metadata normalization are outside the proxies. Proxy medians do not add up to the production body-to-IPC time.",
    phases: Object.fromEntries(
      phases.map(({ name, samples }) => [name, summarize(samples)])
    ),
    rounds: envelopeRounds,
    unit: "ms",
    warmups,
  };
};

const verifyBinary = (rows, workload, mode, positional) => {
  verify(rows, workload, positional);
  const buffers = new Set();
  let cells = 0;

  const binaryColumn = positional ? workload.names.indexOf("BYTES") : "BYTES";

  for (const row of rows) {
    const BYTES = row[binaryColumn];

    if (BYTES === null || (mode === "view" && BYTES.byteLength === 0)) {
      continue;
    }

    assert.ok(BYTES.byteOffset + BYTES.byteLength <= BYTES.buffer.byteLength);
    buffers.add(BYTES.buffer);
    cells += 1;
  }

  if (mode === "view") {
    assert.ok(buffers.size < cells, "expected shared BINARY backing");
  } else {
    assert.equal(
      buffers.size,
      cells,
      "expected individually owned BINARY backing"
    );
  }
};

const scanColumn = ({ batches, numRows }, column) => {
  // oxlint-disable-next-line unicorn/no-new-array -- Every scan allocates the same known number of output cells.
  const values = new Array(numRows);
  let index = 0;

  for (const batch of batches) {
    for (let row = 0; row < batch.numRows; row += 1) {
      values[index] = batch.get(row, column);
      index += 1;
    }
  }

  return values;
};

const profileColumns = (opened, openedView, workload, positional) => {
  const expectedRows = project(opened, positional);
  verify(expectedRows, workload, positional);

  const columns = workload.names.map((name, column) => ({
    column,
    expected: expectedRows.map((row) => row[positional ? column : name]),
    name: name === "BYTES" ? "BYTES-copy" : name,
    result: opened,
    samples: [],
  }));

  const bytes = columns.find(({ name }) => name === "BYTES-copy");
  assert.ok(bytes);
  columns.push({
    ...bytes,
    name: "BYTES-view",
    result: openedView,
    samples: [],
  });

  const columnRounds = 10;
  const positions = [0, 1, 4, 2, 3];

  for (let block = 0; block < warmups + columnRounds; block += 1) {
    const order = positions.map(
      (index) => columns[(Math.floor(block / 2) + index) % columns.length]
    );

    if (block % 2 !== 0) {
      order.reverse();
    }

    for (const { column, expected, result, samples } of order) {
      globalThis.gc();
      const start = performance.now();
      const values = scanColumn(result, column);
      const ms = performance.now() - start;
      assert.deepEqual(values, expected);

      if (block >= warmups) {
        samples.push(ms);
      }
    }
  }

  return {
    columns: Object.fromEntries(
      columns.map(({ name, samples }) => [name, summarize(samples)])
    ),
    methodology:
      "Each scan fills a fresh fixed-length array using the production Arrow batch getters on the same already-opened response. ID, AMOUNT and NOTE use the default decoder; only BYTES has distinct copy and view modes. Order rotates and reverses across ten measured rounds after four warmups. Every scanned cell is compared to the values from independently digest-verified rows after timing. Scans have different allocation and cache behavior from complete row reads.",
    rounds: columnRounds,
    unit: "ms",
    warmups,
  };
};

/** Replay one actual Fakesnow mixed result without HTTP, SQL, or storage I/O. */
export const profileTypedResult = async (
  body,
  workload,
  baselineModule,
  positional = false
) => {
  assert.deepEqual(workload.names, ["ID", "AMOUNT", "BYTES", "NOTE"]);

  let bodyAt;

  const replayFetch = (input) => {
    switch (new URL(input).pathname) {
      case "/session/v1/login-request": {
        return Promise.resolve(
          Response.json({ data: { token: "offline-fixture" }, success: true })
        );
      }

      case "/session": {
        return Promise.resolve(Response.json({ success: true }));
      }

      case "/queries/v1/query-request": {
        const response = new Response();

        response.arrayBuffer = () => {
          bodyAt = performance.now();

          return Promise.resolve(body);
        };

        return Promise.resolve(response);
      }

      default: {
        throw new Error("Unexpected request in inline Arrow replay");
      }
    }
  };

  const http = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, replayFetch))
  );

  const identity = { account: "varied", username: "fixture" };
  const token = Redacted.make("fixture");
  const Transport = Context.Service("snowflake/bench/TypedReplayTransport");

  const raw = ManagedRuntime.make(
    Layer.effect(
      Transport,
      makeSessionTransport({ ...identity, auth: { token, type: "OAUTH" } })
    ).pipe(Layer.provide(http))
  );

  const driver = ManagedRuntime.make(
    layerWithHttpClient({ ...identity, token }).pipe(Layer.provide(http))
  );

  const viewDriver = ManagedRuntime.make(
    layerWithHttpClient({ ...identity, binaryMode: "view", token }).pipe(
      Layer.provide(http)
    )
  );

  const baselineRuntimes = baselineModule
    ? ["copy", "view"].map((binaryMode) =>
        ManagedRuntime.make(
          baselineModule
            .layerWithHttpClient({
              ...identity,
              ...(binaryMode === "view" && { binaryMode }),
              token,
            })
            .pipe(Layer.provide(http))
        )
      )
    : [];

  const rounds = baselineModule ? 16 : 12;
  const rowFormat = positional ? "Positional" : "Named";

  const transportQuery = () =>
    raw.runPromise(Transport.use((client) => client.query(workload.query)));

  const publicQuery = (runtime, service = ConnectorSession) =>
    runtime.runPromise(
      service.use((client) =>
        positional
          ? client.queryValues(workload.query)
          : client.query(workload.query)
      )
    );

  const measure = async (phases, positions) => {
    for (let block = 0; block < warmups + rounds; block += 1) {
      const order = positions.map(
        (index) => phases[(block + index) % phases.length]
      );

      for (const phase of order) {
        globalThis.gc();
        bodyAt = undefined;
        const start = performance.now();
        // oxlint-disable-next-line no-await-in-loop -- Phases run independently and never overlap.
        const result = phase.fromBody ? await phase.run() : phase.run();
        const end = performance.now();

        if (phase.fromBody) {
          assert.ok(start <= bodyAt && bodyAt <= end);
        }

        phase.check(result);

        if (block >= warmups) {
          phase.samples.push(end - (phase.fromBody ? bodyAt : start));
        }
      }
    }
  };

  try {
    const verifyCopy = (rows) =>
      verifyBinary(rows, workload, "copy", positional);

    const verifyView = (rows) =>
      verifyBinary(rows, workload, "view", positional);

    const publicCopy = {
      check: verifyCopy,
      fromBody: true,
      name: `replayedBodyToPublic${rowFormat}RowsMs`,
      run: () => publicQuery(driver),
      samples: [],
    };

    const publicView = {
      check: verifyView,
      fromBody: true,
      name: `replayedBodyToPublicView${rowFormat}RowsMs`,
      run: () => publicQuery(viewDriver),
      samples: [],
    };

    const [baselineCopy, baselineView] = baselineRuntimes.map(
      (runtime, index) => ({
        check: index === 0 ? verifyCopy : verifyView,
        fromBody: true,
        name:
          index === 0
            ? `baselineReplayedBodyToPublic${rowFormat}RowsMs`
            : `baselineReplayedBodyToPublicView${rowFormat}RowsMs`,
        run: () => publicQuery(runtime, baselineModule.ConnectorSession),
        samples: [],
      })
    );

    const publicPhases = [publicCopy, publicView];

    if (baselineCopy && baselineView) {
      publicPhases.push(baselineCopy, baselineView);
      // Measure public queries before any candidate-only transport or projection.
      await measure(publicPhases, [0, 1, 3, 2]);
    }

    const captured = await transportQuery();

    assert.equal(captured.format, "arrow");
    assert.equal(captured.chunks?.length ?? 0, 0);
    assert.ok(captured.bytes.byteLength > 0);

    const opened = open(captured);
    const openedView = open(captured, "view");
    verifyCopy(project(opened, positional));
    verifyView(project(openedView, positional));

    const diagnosticPhases = [
      {
        check: (result) => {
          assert.equal(result.format, "arrow");
          assert.deepEqual(result.columns, captured.columns);
          assert.deepEqual(result.bytes, captured.bytes);
        },
        fromBody: true,
        name: "replayedBodyToIpcMs",
        run: transportQuery,
        samples: [],
      },
      {
        check: (result) => verifyCopy(project(result, positional)),
        name: "openIpcBatchesMs",
        run: () => open(captured),
        samples: [],
      },
      {
        check: verifyCopy,
        name: `projectOpened${rowFormat}RowsProxyMs`,
        run: () => project(opened, positional),
        samples: [],
      },
      {
        check: verifyView,
        name: `projectOpenedView${rowFormat}RowsProxyMs`,
        run: () => project(openedView, positional),
        samples: [],
      },
    ];

    const phases = [...diagnosticPhases, ...publicPhases];

    if (baselineModule) {
      await measure(diagnosticPhases, [0, 1, 3, 2]);
    } else {
      verifyCopy(await publicQuery(driver));
      verifyView(await publicQuery(viewDriver));
      await measure(phases, [0, 1, 5, 2, 4, 3]);
    }

    const report = {
      baselineMinusCandidateMs:
        baselineCopy && baselineView
          ? {
              copy: summarize(
                baselineCopy.samples.map(
                  (sample, i) => sample - publicCopy.samples[i]
                )
              ),
              view: summarize(
                baselineView.samples.map(
                  (sample, i) => sample - publicView.samples[i]
                )
              ),
            }
          : undefined,
      batches: opened.batches.length,
      columnReads: profileColumns(opened, openedView, workload, positional),
      envelopeDecode: profileEnvelope(body, captured.bytes),
      ipcBytes: captured.bytes.byteLength,
      ipcSha256: createHash("sha256").update(captured.bytes).digest("hex"),
      methodology: `Captured one real Fakesnow response outside the timed driver pairs. Offline replay delivers those exact body bytes through Fetch to the production connector. Production body-to-${rowFormat.toLowerCase()}-rows timings start at the same post-fetch boundary with the default copy or configured view mode. A paired run warms and measures both builds' public queries together before any candidate-only diagnostics. Body-to-IPC includes production UTF-8/JSON/envelope and Base64 processing plus Effect completion. IPC open uses the default candidate decoder. The candidate projection proxies use previously opened batch getters to isolate cell decoding and row allocation. Four warmups and ${rounds} counterbalanced independent samples per phase. GC, exact ordered digests and backing ownership checks run outside timing. Phase medians measure independent work.`,
      orderedSha256: workload.orderedSha256,
      phases: Object.fromEntries(
        phases.map(({ name, samples }) => [name, summarize(samples)])
      ),
      replayedCopyMinusViewMs: summarize(
        publicCopy.samples.map(
          (copy, index) => copy - publicView.samples[index]
        )
      ),
      responseBytes: body.byteLength,
      responseSha256: createHash("sha256")
        .update(new Uint8Array(body))
        .digest("hex"),
      rounds,
      rows: opened.numRows,
      warmups,
    };

    if (process.env.BENCH_CPU_PROFILE_DIR) {
      report.cpuProfile = await profileRowQueries(
        process.env.BENCH_CPU_PROFILE_DIR,
        publicCopy,
        publicView,
        opened.numRows
      );
    }

    return report;
  } finally {
    await Promise.all(
      [raw, driver, viewDriver, ...baselineRuntimes].map((runtime) =>
        runtime.dispose()
      )
    );
  }
};
