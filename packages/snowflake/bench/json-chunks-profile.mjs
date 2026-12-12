import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

import { Effect } from "effect";

import { decodeUtf8 } from "../dist/internal/arrow-flatbuffer.js";
import { prepareSnowflakeRowDecoder } from "../dist/values.js";
import { verify } from "./typed-decode-fixture.mjs";

const parseRows = (bodies) =>
  bodies.map((body, index) => {
    const text = decodeUtf8(body);
    const rows = JSON.parse(index === 0 ? text : `[${text}]`);
    assert.ok(Array.isArray(rows) && rows.every(Array.isArray));

    return rows;
  });

const projectRows = (parts, names) => {
  const rows = [];

  for (const part of parts) {
    const batch = {
      get: (row, column) => {
        const value = part[row]?.[column];

        if (value === undefined) {
          throw new RangeError("Snowflake result index is out of bounds");
        }

        return value;
      },
      numRows: part.length,
    };

    for (let index = 0; index < batch.numRows; index += 1) {
      const row = {};
      let column = 0;

      // This fixed workload's names are checked before timing.
      for (const name of names) {
        row[name] = batch.get(index, column);
        column += 1;
      }

      rows.push(row);
    }
  }

  return rows;
};

export const profileJsonChunks = async (directory, workload, baselinePath) => {
  assert.deepEqual(workload.names, ["ID", "AMOUNT", "BYTES", "NOTE"]);
  assert.equal(workload.jsonProfileFiles.length, workload.remoteChunks + 1);

  const bodies = await Promise.all(
    workload.jsonProfileFiles.map((file) =>
      readFile(path.join(directory, file))
    )
  );

  const baseline = baselinePath
    ? await import(pathToFileURL(path.join(baselinePath, "values.js")).href)
    : undefined;

  const parsed = parseRows(bodies);

  const named = Effect.runSync(
    prepareSnowflakeRowDecoder(workload.rowtype, "object")
  );

  const collectNamed = ([head, ...partitions]) => {
    const rows = [...Effect.runSync(named(head))];

    for (const partition of partitions) {
      for (const row of Effect.runSync(named(partition))) {
        rows.push(row);
      }
    }

    return rows;
  };

  verify(collectNamed(parsed), workload);

  const phases = [
    {
      check: (parts) => verify(collectNamed(parts), workload),
      name: "utf8AndJsonParseMs",
      run: () => parseRows(bodies),
      samples: [],
    },
    {
      check: (rows) => verify(rows, workload),
      name: "candidateDirectNamedDecodeMs",
      run: () => collectNamed(parsed),
      samples: [],
    },
  ];

  if (baseline) {
    const decode = Effect.runSync(
      baseline.prepareSnowflakeRowDecoder(workload.rowtype, "array")
    );

    phases.push({
      check: (rows) => verify(rows, workload),
      name: "baselinePositionalDecodeAndNamedProjectionMs",
      run: () =>
        projectRows(
          parsed.map((rows) => Effect.runSync(decode(rows))),
          workload.names
        ),
      samples: [],
    });
  }

  for (let block = 0; block < 16; block += 1) {
    for (let offset = 0; offset < phases.length; offset += 1) {
      const phase = phases[(block + offset) % phases.length];
      const started = performance.now();
      const result = phase.run();
      const elapsed = performance.now() - started;
      phase.check(result);

      if (block >= 4) {
        phase.samples.push(elapsed);
      }
    }
  }

  return {
    inputBytes: bodies.reduce((total, body) => total + body.byteLength, 0),
    methodology: baseline
      ? "Independent in-process phases on the exact preloaded inline rowset and decompressed storage fragments. UTF-8 and JSON parsing includes basic array checks. Both decoders read the same pre-parsed rows. Baseline timing combines its production positional decoder with indexed named projection. Candidate timing uses its production prepared object decoder, copying the decoded inline rows and appending remote rows. Four warmups and twelve samples per phase with rotated order. Digest verification, HTTP, gzip and full query envelope parsing occur outside the phase timers."
      : "Independent in-process phases on the exact preloaded inline rowset and decompressed storage fragments. UTF-8 and JSON parsing includes basic array checks. The production prepared object decoder reads pre-parsed rows, copying the decoded inline rows and appending remote rows. Four warmups and twelve samples per phase with rotated order. Digest verification, HTTP, gzip and full query envelope parsing occur outside the phase timers.",
    phases: Object.fromEntries(
      phases.map(({ name, samples }) => {
        const ordered = samples.toSorted((left, right) => left - right);

        return [
          name,
          {
            max: ordered.at(-1),
            median: (ordered[5] + ordered[6]) / 2,
            min: ordered[0],
            samples,
          },
        ];
      })
    ),
    rows: workload.rows,
  };
};
