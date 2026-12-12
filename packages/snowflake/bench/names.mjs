import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";

import { Effect } from "effect";

export const namesSql =
  "SELECT ID AS ROW_ID, SUBSTR(PAYLOAD, 1, 8) AS TEXT_PART_1, SUBSTR(PAYLOAD, 9, 8) AS TEXT_PART_2, SUBSTR(PAYLOAD, 17, 8) AS TEXT_PART_3, SUBSTR(PAYLOAD, 25, 8) AS TEXT_PART_4, SUBSTR(PAYLOAD, 33, 8) AS TEXT_PART_5, SUBSTR(PAYLOAD, 41, 8) AS TEXT_PART_6, SUBSTR(PAYLOAD, 49, 8) AS TEXT_PART_7, SUBSTR(PAYLOAD, 57, 8) AS TEXT_PART_8 FROM BENCH_ROWS ORDER BY N";

const sourceKeys = [
  "ROW_ID",
  ...Array.from({ length: 8 }, (_, index) => `TEXT_PART_${index + 1}`),
];

const mappedKeys = [
  "rowId",
  ...Array.from({ length: 8 }, (_, index) => `textPart${index + 1}`),
];

export const nameCounter = () => {
  let count = 0;

  return {
    calls: () => count,
    map: (name) => {
      count += 1;

      return name
        .toLowerCase()
        .replaceAll(/_(?<letter>[a-z\d])/gu, (_match, letter) =>
          letter.toUpperCase()
        );
    },
  };
};

export const namedArrowReader = (map) => {
  let keys;

  return (batch, accept) => {
    keys ??= batch.schema.fields.map(({ name }) =>
      map === undefined ? name : map(name)
    );
    const vectors = keys.map((_, index) => batch.getChildAt(index));

    for (let rowIndex = 0; rowIndex < batch.numRows; rowIndex += 1) {
      const row = {};

      for (let column = 0; column < keys.length; column += 1) {
        row[keys[column]] = vectors[column].get(rowIndex);
      }

      accept(row);
    }
  };
};

const namedRowSink = (mapped) => {
  const expectedKeys = mapped ? mappedKeys : sourceKeys;
  const [idKey] = expectedKeys;
  const digest = createHash("sha256");
  let rows = 0;

  const accept = (row) => {
    const keys = Object.keys(row);
    assert.equal(keys.length, expectedKeys.length);
    rows += 1;
    assert.equal(row[idKey], String(rows));

    let payload = "";

    for (let index = 0; index < keys.length; index += 1) {
      assert.equal(keys[index], expectedKeys[index]);

      if (index > 0) {
        const cell = row[keys[index]];
        assert.equal(cell, String(cell), "expected text");
        assert.equal(cell.length, 8, "expected one complete payload portion");
        payload += cell;
      }
    }

    digest.update(payload);
    digest.update("\n");
  };

  return { accept, finish: () => ({ rows, sha256: digest.digest("hex") }) };
};

export const measureNamedRows = async (consume, mapped) => {
  let firstRowMs;
  const start = performance.now();
  const sink = namedRowSink(mapped);
  await consume((row) => {
    firstRowMs ??= performance.now() - start;
    sink.accept(row);
  });
  const totalMs = performance.now() - start;
  const result = sink.finish();

  return {
    ...result,
    firstRowMs,
    rowsPerSecond: (result.rows * 1000) / totalMs,
    totalMs,
  };
};

const profileStages = (stages) => {
  const warmups = 4;
  const trials = 12;

  for (let trial = 0; trial < warmups + trials; trial += 1) {
    const offset = trial % stages.length;
    const order = [...stages.slice(offset), ...stages.slice(0, offset)];

    for (const stage of order) {
      const start = performance.now();
      const actual = stage.run();
      const elapsed = performance.now() - start;
      stage.verify(actual);

      if (trial >= warmups) {
        stage.samples.push(elapsed);
      }
    }
  }

  return Object.fromEntries(
    stages.map(({ label, samples }) => {
      const ordered = samples.toSorted((left, right) => left - right);
      const middle = ordered.length / 2;

      return [
        label,
        {
          medianMs: (ordered[middle - 1] + ordered[middle]) / 2,
          samplesMs: samples,
        },
      ];
    })
  );
};

const verifyMappedRecords = (groups) => {
  const sink = namedRowSink(true);

  for (const rows of groups) {
    for (const row of rows) {
      sink.accept(row);
    }
  }

  return sink.finish();
};

export const profileNamedConnectorRows = (result, expected) => {
  assert.equal(result.format, "arrow");
  assert.equal(result.numRows, expected.rows);
  assert.deepEqual(result.names, sourceKeys);
  const mapper = nameCounter();
  const keys = result.names.map(mapper.map);
  assert.deepEqual(keys, mappedKeys);
  assert.equal(mapper.calls(), sourceKeys.length);

  const materialize = () => {
    const rows = [];

    for (const batch of result.batches) {
      for (let row = 0; row < batch.numRows; row += 1) {
        const record = {};
        let column = 0;

        for (const key of keys) {
          record[key] = batch.get(row, column);
          column += 1;
        }

        rows.push(record);
      }
    }

    return rows;
  };

  const fixed = [materialize()];
  assert.deepEqual(verifyMappedRecords(fixed), expected);

  return {
    batches: result.batches.length,
    methodology:
      "Independent, non-additive phases on an already opened public ConnectorSession.execute Arrow result. Named materialization reads every indexed Arrow cell and collects ordered records using already prepared camelCase keys. The sink verifies the same keys, row order and SHA-256 on pre-materialized rows. Each timed materialization is independently verified outside its timer. Four warmup pairs precede twelve samples with alternating phase order. HTTP, gzip, response envelope parsing, Arrow batch preparation, and key mapping are outside these phases.",
    sha256: expected.sha256,
    stages: profileStages([
      {
        label: "namedRowMaterialization",
        run: materialize,
        samples: [],
        verify: (rows) =>
          assert.deepEqual(verifyMappedRecords([rows]), expected),
      },
      {
        label: "orderedVerificationAndSha256",
        run: () => verifyMappedRecords(fixed),
        samples: [],
        verify: (verification) => assert.deepEqual(verification, expected),
      },
    ]),
  };
};

export const profileNamedRows = (bodies, expected, prepareDecoder) => {
  // Fetch has already decompressed these bodies. Match the driver's strict
  // UTF-8 decoder and JSON parser after consuming the response stream.
  const parse = () =>
    bodies.map((bytes) =>
      JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes))
    );

  const parsed = parse();
  const [first] = parsed;
  const { partitionInfo, rowType } = first.resultSetMetaData;
  assert.equal(bodies.length, partitionInfo.length);

  const mapper = nameCounter();

  const decodeRows = Effect.runSync(
    prepareDecoder(rowType, "object", mapper.map)
  );

  assert.equal(mapper.calls(), 9);

  const decode = () =>
    parsed.map(({ data }) => Effect.runSync(decodeRows(data)));

  const materialized = decode();

  const consume = () => verifyMappedRecords(materialized);

  assert.deepEqual(consume(), expected);

  const verifyPartitions = (partitions) =>
    assert.equal(partitions.length, bodies.length);

  return {
    bytesByPartition: bodies.map((bytes) => bytes.byteLength),
    methodology:
      "Independent, non-additive phases from one untimed synchronous SQL API fetch, after the paired blocks. Captured decoded HTTP bodies were reused without HTTP or gzip work. Parsing includes UTF-8 and JSON parsing. The decoder is already prepared and runs on pre-parsed partitions. The sink verifies key shape, row order and SHA-256 on pre-materialized objects. Four warmups precede twelve rotation-ordered samples per phase.",
    sha256: expected.sha256,
    stages: profileStages([
      {
        label: "utf8DecodeAndJsonParse",
        run: parse,
        samples: [],
        verify: verifyPartitions,
      },
      {
        label: "preparedRowDecode",
        run: decode,
        samples: [],
        verify: verifyPartitions,
      },
      {
        label: "orderedVerificationAndSha256",
        run: consume,
        samples: [],
        verify: (verification) => assert.deepEqual(verification, expected),
      },
    ]),
  };
};
