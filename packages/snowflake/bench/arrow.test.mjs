import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createRequire } from "node:module";
import { test } from "node:test";

import { metadataReader } from "../dist/internal/arrow-flatbuffer.js";
import {
  inspectSnowflakeArrowIpc,
  readSnowflakeArrow,
} from "../dist/internal/arrow.js";
import { openSession } from "../dist/session-js.js";

const requireFromAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const {
  Binary,
  Bool,
  DateDay,
  Decimal,
  Dictionary,
  Field,
  FixedSizeList,
  Float16,
  Float32,
  Float64,
  Int16,
  Int32,
  Int64,
  Int8,
  List,
  Map_,
  Null,
  RecordBatch,
  Schema,
  Struct,
  Table,
  TimeMillisecond,
  TimestampNanosecond,
  Uint16,
  Uint32,
  Uint64,
  Uint8,
  Utf8,
  makeData,
  makeVector,
  tableToIPC,
  vectorFromArray,
} = requireFromAdbc("apache-arrow");

const batch = (columns) => {
  const { length } = columns[0].vector;

  const fields = columns.map(
    ({ name, vector, metadata }) =>
      new Field(
        name,
        vector.type,
        true,
        new Map(Object.entries(metadata ?? {}))
      )
  );

  const schema = new Schema(fields);
  const children = columns.map(({ vector }) => vector.data[0]);

  return new RecordBatch(
    schema,
    makeData({ children, length, type: new Struct(fields) })
  );
};

const ipc = (...batches) => tableToIPC(new Table(batches), "stream");

const field = (name, type, values, metadata) => ({
  metadata,
  name,
  vector: vectorFromArray(values, type),
});

test("forwards wide raw IPC beyond the typed reader's column limit", () => {
  const fields = Array.from({ length: 257 }, (_, index) =>
    field(`COL_${index}`, new Utf8(), ["value"])
  );

  const wide = ipc(batch(fields));
  const columns = fields.map(({ name }) => ({ name, type: "text" }));

  const typed = readSnowflakeArrow(
    ipc(batch(fields.slice(0, 256))),
    columns.slice(0, 256),
    1
  );

  assert.equal(typed.names.length, 256);
  assert.throws(() => readSnowflakeArrow(wide, columns, 1), /column limit/u);
  assert.equal(inspectSnowflakeArrowIpc(wide, columns, 1), 1);
});

const decimalField = (name, values, precision, scale) => {
  const wordBase = 2n ** 32n;
  const words = new Uint32Array(values.length * 4);
  const type = new Decimal(scale, precision, 128);

  for (const [index, value] of values.entries()) {
    let raw = BigInt.asUintN(128, value);

    for (let word = 0; word < 4; word += 1) {
      words[index * 4 + word] = Number(raw % wordBase);
      raw /= wordBase;
    }
  }

  return {
    name,
    vector: makeVector(makeData({ data: words, length: values.length, type })),
  };
};

test("inspects dictionary and nested IPC without changing its bytes or counting dictionary values as rows", () => {
  const dictionary = new Dictionary(new Utf8(), new Int32(), 42);

  const fields = [
    field("D", dictionary, ["first", "last", "first"]),
    field("L", new List(new Field("item", new Int32())), [
      [1],
      null,
      [2, 3, 4],
    ]),
  ];

  const raw = ipc(batch(fields));
  const original = Uint8Array.from(raw);
  const expected = [{ name: "D" }, { name: "L" }];

  assert.equal(inspectSnowflakeArrowIpc(raw, expected, 3), 3);
  assert.equal(inspectSnowflakeArrowIpc(raw, expected), 3);
  assert.deepEqual(Uint8Array.from(raw), original);
  assert.throws(
    () => inspectSnowflakeArrowIpc(raw, expected, 5),
    /row count mismatch/u
  );
  assert.throws(
    () => inspectSnowflakeArrowIpc(raw, expected.toReversed()),
    /column name mismatch/u
  );
  assert.throws(
    () => inspectSnowflakeArrowIpc(raw, expected.slice(0, 1)),
    /column count mismatch/u
  );

  const [decoded] = readSnowflakeArrow(raw, [
    { name: "D", type: "text" },
    { fields: [{ scale: 0, type: "fixed" }], name: "L", type: "array" },
  ]).batches;

  assert.deepEqual(decoded.getColumn(0), ["first", "last", "first"]);
  assert.deepEqual(decoded.getColumn(1), [[1n], null, [2n, 3n, 4n]]);
});

const dictionaryFieldMetadata = (raw, index) => {
  const meta = metadataReader(raw.subarray(8, 8 + raw.readInt32LE(4)));
  const message = meta.table(meta.relativeOffset(0));
  const schema = meta.table(meta.reference(message, 2));
  const fields = meta.vector(schema, 1, 4);
  const column = meta.table(meta.relativeOffset(fields.start + index * 4));

  return { dictionary: meta.table(meta.reference(column, 4)), meta };
};

test("uses signed 32-bit dictionary indices when the schema omits indexType", () => {
  const raw = Buffer.from(
    ipc(
      batch([
        field("CATEGORY", new Dictionary(new Utf8(), new Int32(), 21), [
          "雨",
          null,
          "晴",
          "雨",
        ]),
      ])
    )
  );

  const { dictionary, meta } = dictionaryFieldMetadata(raw, 0);
  assert.ok(meta.reference(dictionary, 1));
  // The Arrow schema defines an omitted indexType as a signed Int32.
  meta.view.setUint16(dictionary.vtable + 6, 0, true);
  const [decoded] = readSnowflakeArrow(raw).batches;
  assert.deepEqual(decoded.getColumn(0), ["雨", null, "晴", "雨"]);
});

test("two result columns can reference the same dictionary ID", () => {
  const values = ["Tokyo", "Paris", null, "Tokyo"];

  const left = field(
    "ORIGIN",
    new Dictionary(new Utf8(), new Int16(), 23),
    values
  );

  const raw = ipc(batch([left, { ...left, name: "DESTINATION" }]));
  const [decoded] = readSnowflakeArrow(raw).batches;
  assert.deepEqual(decoded.getColumn(0), values);
  assert.deepEqual(decoded.getColumn(1), values);
});

test("rejects conflicting dictionary value types for a shared ID", () => {
  const raw = Buffer.from(
    ipc(
      batch([
        field("LABEL", new Dictionary(new Utf8(), new Int32(), 31), ["a", "b"]),
        field("FLAG", new Dictionary(new Bool(), new Int32(), 32), [
          false,
          true,
        ]),
      ])
    )
  );

  const { meta, dictionary } = dictionaryFieldMetadata(raw, 1);
  meta.view.setBigInt64(meta.field(dictionary, 0, 8), 31n, true);
  assert.throws(() => readSnowflakeArrow(raw), /dictionary/u);
});

test("accepts the dictionary replacement schema feature and rejects unsupported features", () => {
  // Apache Arrow JS Field.encode and Schema.createFeaturesVector([1n]),
  // for a nullable LABEL with Dictionary<Int32, Utf8> and dictionary ID 47.
  const schema = Buffer.from(
    "EAAAAAAACgAMAAoACQAEAAoAAAAUAAAAAAEEAAwADAAAAAgAAAAEAAwAAAAIAAAAFAAAAAEAAAABAAAAAAAAAAAAAAABAAAAFAAAABAAHAAIAA8AFwAYAAQAEAAQAAAAOAAAABQAAAAAAAABGAAAAAAAAAUYAAAABQAAAExBQkVMAAAAAAAAAAQABAAEAAAACAAUAAgABAAIAAAAGAAAAC8AAAAAAAAAAAAAAAgADAAIAAcACAAAAAAAAAEgAAAA",
    "base64"
  );

  const type = new Dictionary(new Utf8(), new Int32(), 47);
  const raw = Buffer.from(ipc(batch([field("LABEL", type, ["value"])])));
  const prefix = Buffer.from(raw.subarray(0, 8));
  prefix.writeInt32LE(schema.length, 4);
  const messages = raw.subarray(8 + raw.readInt32LE(4));

  const collect = () =>
    readSnowflakeArrow(
      Buffer.concat([prefix, schema, messages])
    ).batches[0].getColumn(0);

  assert.deepEqual(collect(), ["value"]);

  const meta = metadataReader(schema);
  const message = meta.table(meta.relativeOffset(0));
  const header = meta.table(meta.reference(message, 2));
  meta.view.setBigInt64(meta.vector(header, 3, 8).start, 2n, true);
  assert.throws(collect, /schema features/u);
});

test("inspects empty Arrow streams and requires a manifest for clean EOF without EOS", () => {
  const raw = ipc(batch([field("ID", new Int32(), [])]));
  const columns = [{ name: "ID" }];
  const noEos = raw.subarray(0, -8);
  assert.equal(inspectSnowflakeArrowIpc(raw, columns), 0);
  assert.equal(inspectSnowflakeArrowIpc(noEos, columns, 0), 0);
  assert.throws(
    () => inspectSnowflakeArrowIpc(noEos, columns),
    /missing end-of-stream/u
  );
  assert.throws(
    () =>
      inspectSnowflakeArrowIpc(Buffer.concat([raw, Buffer.of(0)]), columns, 0),
    /invalid stream ending/u
  );
  assert.throws(
    () => inspectSnowflakeArrowIpc(new Uint8Array(), columns, 0),
    /missing end-of-stream/u
  );
});

test("inspects all names and rows of a wide multi-batch IPC stream", () => {
  const schema = Array.from({ length: 513 }, (_, index) => ({
    name: `C${index}`,
  }));

  const one = batch(schema.map(({ name }) => field(name, new Int32(), [1])));
  const two = batch(schema.map(({ name }) => field(name, new Int32(), [2, 3])));
  const raw = ipc(one, two);

  assert.equal(inspectSnowflakeArrowIpc(raw, schema, 3), 3);
  assert.throws(() => readSnowflakeArrow(raw), /column limit/u);
  const wrong = schema.with(512, { name: "WRONG" });
  assert.throws(
    () => inspectSnowflakeArrowIpc(raw, wrong),
    /column name mismatch/u
  );
});

const withoutDictionary = (values) => {
  const type = new Dictionary(new Utf8(), new Int32(), 42);
  const raw = Buffer.from(ipc(batch([field("D", type, values)])));
  const schemaEnd = 8 + raw.readInt32LE(4);
  const metadata = schemaEnd + 8;
  const table = metadata + raw.readUInt32LE(metadata);
  const vtable = table - raw.readInt32LE(table);

  const bodyLength = raw.readBigInt64LE(table + raw.readUInt16LE(vtable + 10));

  const dictionaryEnd =
    metadata + raw.readInt32LE(schemaEnd + 4) + Number(bodyLength);

  return Buffer.concat([
    raw.subarray(0, schemaEnd),
    raw.subarray(dictionaryEnd),
  ]);
};

test("requires a dictionary only when a batch contains nonnull index slots", () => {
  const expected = [{ name: "D" }];

  assert.equal(
    inspectSnowflakeArrowIpc(withoutDictionary([null, null]), expected, 2),
    2
  );
  assert.throws(
    () =>
      inspectSnowflakeArrowIpc(withoutDictionary([null, "value"]), expected, 2),
    /missing dictionary/u
  );
  assert.deepEqual(
    readSnowflakeArrow(withoutDictionary([null, null])).batches[0].getColumn(0),
    [null, null]
  );
  assert.throws(
    () =>
      readSnowflakeArrow(
        withoutDictionary([null, "value"])
      ).batches[0].getColumn(0),
    /dictionary/u
  );
});

test("accepts modern PyArrow V4 framing through the raw path", () => {
  // pyarrow.ipc.new_stream(..., options=IpcWriteOptions(metadata_version=MetadataVersion.V4))
  const raw = Buffer.from(
    "/////3gAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABAwAMAAAACAAIAAAABAAIAAAABAAAAAEAAAAUAAAAEAAUAAgABgAHAAwAAAAQABAAAAAAAAECEAAAABwAAAAEAAAAAAAAAAIAAABJRAAACAAMAAgABwAIAAAAAAAAAUAAAAD/////iAAAABQAAAAAAAAADAAWAAYABQAIAAwADAAAAAADAwAYAAAACAAAAAAAAAAAAAoAGAAMAAQACAAKAAAAPAAAABAAAAABAAAAAAAAAAAAAAACAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAAAAAAAQAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAP////8AAAAA",
    "base64"
  );

  assert.equal(inspectSnowflakeArrowIpc(raw, [{ name: "ID" }], 1), 1);
  assert.throws(() => readSnowflakeArrow(raw), /expected V5 metadata/u);
});

const makeBatch = (ordinal) =>
  batch([
    field("ID", new Int64(), [9_007_199_254_740_993n + ordinal, null], {
      logicalType: "FIXED",
      precision: "38",
      scale: "0",
    }),
    decimalField(
      "TOTAL",
      [-98_765_432_101_234_567_890_123n + ordinal, 10_050n],
      30,
      4
    ),
    field("TXT", new Utf8(), ["雪💧\uFEFF", ""], { logicalType: "TEXT" }),
    field("OCTETS", new Binary(), [new Uint8Array([0, 255]), null], {
      logicalType: "BINARY",
    }),
    field("B", new Bool(), [true, false], { logicalType: "BOOLEAN" }),
    field("__proto__", new Null(), [null, null], { logicalType: "NULL" }),
    field("F64", new Float64(), [-0, Infinity], { logicalType: "REAL" }),
  ]);

test("decodes Snowflake inline values from ordered typed record batches", () => {
  const first = makeBatch(0n);
  const second = makeBatch(1n);
  const raw = ipc(first, second);
  const input = Buffer.concat([Buffer.of(255), raw]).subarray(1);
  const result = readSnowflakeArrow(input);

  assert.deepEqual(result.names, [
    "ID",
    "TOTAL",
    "TXT",
    "OCTETS",
    "B",
    "__proto__",
    "F64",
  ]);
  assert.equal(result.numRows, 4);
  assert.deepEqual(
    result.batches.map(({ numRows }) => numRows),
    [2, 2]
  );

  const decoded = result.batches.map((record) =>
    Array.from({ length: record.numRows }, (_unused, row) =>
      result.names.map((_, index) => record.get(row, index))
    )
  );

  assert.deepEqual(decoded, [
    [
      [
        9_007_199_254_740_993n,
        "-9876543210123456789.0123",
        "雪💧\uFEFF",
        new Uint8Array([0, 255]),
        true,
        null,
        -0,
      ],
      [null, "1.0050", "", null, false, null, Infinity],
    ],
    [
      [
        9_007_199_254_740_994n,
        "-9876543210123456789.0122",
        "雪💧\uFEFF",
        new Uint8Array([0, 255]),
        true,
        null,
        -0,
      ],
      [null, "1.0050", "", null, false, null, Infinity],
    ],
  ]);

  for (const [batchIndex, physical] of result.batches.entries()) {
    for (const column of result.names.keys()) {
      const expected = decoded[batchIndex].map((row) => row[column]);
      const values = physical.getColumn(column);

      assert.deepEqual(values, expected);
      values[0] = "modified result";
      assert.deepEqual(physical.getColumn(column), expected);
    }
  }

  const [record] = result.batches;
  const binary = record.get(0, 3);
  binary[0] = 77;
  assert.deepEqual(record.get(0, 3), new Uint8Array([0, 255]));
  assert.throws(() => record.get(2, 0), RangeError);
  assert.throws(() => record.get(0, -1), RangeError);

  for (const column of [
    -1,
    result.names.length,
    0.5,
    Number.NaN,
    Infinity,
    "0",
  ]) {
    assert.throws(() => record.getColumn(column), RangeError);
  }
});

test("copies or views empty, short and large binary cells from sliced IPC buffers", () => {
  const large = new Uint8Array(128 * 1024);
  large.set([0x80, 0xff]);
  large[large.length - 1] = 0x77;

  const expected = [
    new Uint8Array(0),
    Uint8Array.of(0xff),
    Uint8Array.of(0, 0xad, 0x80, 0x55),
    large,
    null,
  ];

  const raw = ipc(batch([field("B", new Binary(), expected)]));
  const padded = Buffer.alloc(raw.length + 19, 0xcd);
  padded.set(raw, 7);
  const sliced = padded.subarray(7, 7 + raw.length);

  const shared = new Uint8Array(
    new SharedArrayBuffer(raw.length + 19),
    7,
    raw.length
  );

  shared.set(raw);

  for (const input of [
    sliced,
    new Uint8Array(sliced.buffer, sliced.byteOffset, sliced.byteLength),
    shared,
  ]) {
    const [record] = readSnowflakeArrow(input).batches;

    const [viewRecord] = readSnowflakeArrow(
      input,
      undefined,
      expected.length,
      "view"
    ).batches;

    let previousEnd;

    const copiedColumn = record.getColumn(0);
    const viewedColumn = viewRecord.getColumn(0);

    assert.deepEqual(copiedColumn, expected);
    assert.deepEqual(viewedColumn, expected);

    for (const [row, value] of expected.entries()) {
      const read = record.get(row, 0);
      const view = viewRecord.get(row, 0);
      assert.deepEqual(read, value);
      assert.deepEqual(view, value);

      if (view !== null) {
        assert.equal(Object.getPrototypeOf(view), Uint8Array.prototype);
        assert.equal(view.buffer, input.buffer);
        assert.equal(viewedColumn[row].buffer, input.buffer);
        assert.equal(viewedColumn[row].byteOffset, view.byteOffset);
        assert.equal(view.byteLength, value.byteLength);
        assert.ok(view.byteOffset >= input.byteOffset);

        if (previousEnd !== undefined) {
          assert.equal(view.byteOffset, previousEnd);
        }

        previousEnd = view.byteOffset + view.byteLength;
        assert.ok(previousEnd <= input.byteOffset + input.byteLength);
      }

      if (read !== null) {
        assert.equal(Object.getPrototypeOf(read), Uint8Array.prototype);
        assert.notEqual(read.buffer, input.buffer);
        assert.notEqual(read.buffer, record.get(row, 0).buffer);
        assert.notEqual(copiedColumn[row].buffer, read.buffer);
        assert.notEqual(copiedColumn[row].buffer, input.buffer);
        assert.equal(copiedColumn[row].buffer.byteLength, value.byteLength);
        read.fill(0x34);
        copiedColumn[row].fill(0x56);
        assert.deepEqual(record.get(row, 0), value);
        assert.deepEqual(viewRecord.get(row, 0), value);
      }
    }

    assert.deepEqual(Uint8Array.from(input), raw);
  }
});

const decfloatType = (
  exponentType = new Int16(),
  significandType = new Binary(),
  reversed = false
) => {
  const children = [
    new Field("exponent", exponentType, true),
    new Field("significand", significandType, true),
  ];

  return new Struct(reversed ? children.toReversed() : children);
};

test("decodes native DECFLOAT fields in either child order and honors enclosing NULLs", () => {
  const rows = [
    { exponent: -4, significand: Uint8Array.of(0x30, 0x39) },
    { exponent: -4, significand: Uint8Array.of(0xcf, 0xc7) },
    null,
    { exponent: 25, significand: Uint8Array.of(0) },
  ];

  const tail = field("S", new Int32(), [7, 6, 5, 4]);

  const expectedColumns = [
    { name: "D", type: "decfloat" },
    { name: "S", scale: 0, type: "fixed" },
  ];

  const raw = ipc(
    batch([field("D", decfloatType(), rows, { logicalType: "DECFLOAT" }), tail])
  );

  const reversed = ipc(
    batch([field("D", decfloatType(undefined, undefined, true), rows), tail])
  );

  const batches = [
    ...readSnowflakeArrow(raw, undefined, 4).batches,
    ...readSnowflakeArrow(reversed, expectedColumns, 4).batches,
  ];

  for (const record of batches) {
    assert.deepEqual(
      rows.map((_, row) => record.get(row, 0)),
      ["1.2345", "-1.2345", null, "0"]
    );
    assert.deepEqual(
      rows.map((_, row) => record.get(row, 1)),
      [7n, 6n, 5n, 4n]
    );
  }

  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { name: "D", type: "text" },
        expectedColumns[1],
      ]),
    /logical type mismatch/u
  );
});

test("rejects invalid DECFLOAT field types and NULL children on valid rows", () => {
  const logical = { logicalType: "DECFLOAT" };
  const one = Uint8Array.of(1);
  const arrow = (type, row) => ipc(batch([field("D", type, [row], logical)]));
  assert.throws(
    () =>
      readSnowflakeArrow(
        arrow(decfloatType(new Int32()), { exponent: 0, significand: one })
      ),
    /invalid DECFLOAT exponent/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(
        arrow(decfloatType(new Int16(), new Utf8()), {
          exponent: 0,
          significand: "invalid",
        })
      ),
    /invalid DECFLOAT significand/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(
        arrow(decfloatType(), { exponent: null, significand: one })
      ),
    /NULL DECFLOAT child/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(
        arrow(decfloatType(), { exponent: 0, significand: null })
      ),
    /NULL DECFLOAT child/u
  );

  const [record] = readSnowflakeArrow(
    arrow(decfloatType(), { exponent: 0, significand: new Uint8Array(17) })
  ).batches;

  assert.throws(() => record.get(0, 0), /decfloat|significand/iu);
});

const vectorType = (length, type) =>
  new FixedSizeList(length, new Field("item", type, true));

test("decodes native VECTOR INT32 and FLOAT32 as independent exact number arrays", () => {
  const input = [
    field(
      "I",
      vectorType(3, new Int32()),
      [[-2_147_483_648, 0, 2_147_483_647], null, [1, 2, 3]],
      { logicalType: "VECTOR" }
    ),
    field("F", vectorType(2, new Float32()), [[-0, 1 / 3], [0.5, -16], null]),
    field("S", new Int32(), [7, 8, 9]),
  ];

  const raw = ipc(batch(input), batch(input));

  const expected = [
    { name: "I", type: "vector", vectorDimension: 3, vectorElementType: "INT" },
    {
      name: "F",
      type: "vector",
      vectorDimension: 2,
      vectorElementType: "FLOAT",
    },
    { name: "S", scale: 0, type: "fixed" },
  ];

  const { batches } = readSnowflakeArrow(raw, expected, 6);

  for (const record of batches) {
    assert.deepEqual(record.get(0, 0), [-2_147_483_648, 0, 2_147_483_647]);
    assert.deepEqual(record.get(0, 1), [-0, Math.fround(1 / 3)]);
    assert.equal(record.get(1, 0), null);
    assert.equal(record.get(2, 1), null);
    assert.equal(record.get(2, 2), 9n);
    const vector = record.get(2, 0);
    vector.fill(99);
    assert.deepEqual(record.get(2, 0), [1, 2, 3]);
  }

  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { ...expected[0], vectorDimension: 4 },
        ...expected.slice(1),
      ]),
    /VECTOR dimension mismatch/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { ...expected[0], vectorElementType: "FLOAT" },
        ...expected.slice(1),
      ]),
    /VECTOR element type mismatch/u
  );
});

test("distinguishes typed VECTOR from unrelated Arrow lists and enforces layout", () => {
  const logical = { logicalType: "VECTOR" };

  const wire = (type, values, metadata = logical) =>
    ipc(batch([field("V", type, [values], metadata)]));

  const dimension = 4096;
  const values = Array.from({ length: dimension }, (_, index) => index);

  const [record] = readSnowflakeArrow(
    wire(vectorType(dimension, new Int32()), values)
  ).batches;

  assert.deepEqual(record.get(0, 0), values);
  assert.throws(
    () =>
      readSnowflakeArrow(
        wire(vectorType(dimension + 1, new Int32()), [...values, 0])
      ),
    /invalid VECTOR dimension/u
  );
  assert.throws(
    () => readSnowflakeArrow(wire(vectorType(1, new Float64()), [1])),
    /expected VECTOR FLOAT32/u
  );
  assert.throws(
    () => readSnowflakeArrow(wire(vectorType(1, new Uint32()), [1])),
    /expected signed integer/u
  );
  assert.throws(
    () => readSnowflakeArrow(wire(vectorType(2, new Int32()), [1, null])),
    /NULL VECTOR element/u
  );
  assert.throws(
    () => readSnowflakeArrow(wire(vectorType(1, new Int32()), [1], {})),
    /unsupported nested columns/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(wire(new List(new Field("item", new Int32())), [1])),
    /unsupported native ARRAY metadata/u
  );
});

test("checks leading, whole-byte and trailing validity bits of unaligned vectors", () => {
  const dimension = 19;
  const vector = Array.from({ length: dimension }, (_, index) => index);
  const type = vectorType(dimension, new Int32());

  const wire = (row) =>
    ipc(
      batch([
        field("V", type, [null, row, null, vector], { logicalType: "VECTOR" }),
      ])
    );

  const [decoded] = readSnowflakeArrow(wire(vector)).batches;

  assert.equal(decoded.get(0, 0), null);
  assert.deepEqual(decoded.get(1, 0), vector);
  assert.equal(decoded.get(2, 0), null);
  assert.deepEqual(decoded.get(3, 0), vector);

  for (const invalid of [0, 9, 18]) {
    assert.throws(
      () => readSnowflakeArrow(wire(vector.with(invalid, null))),
      /NULL VECTOR element in valid row/u
    );
  }
});

test("decodes native temporal layouts as exact default SQL API strings", () => {
  const epoch = new Field("epoch", new Int64(), false);
  const fraction = new Field("fraction", new Int32(), false);
  const offset = new Field("timezone", new Int32(), false);

  const raw = ipc(
    batch([
      field("DATE", new DateDay(), [new Date(-86_400_000), null], {
        logicalType: "DATE",
      }),
      field("TIME", new Int32(), [3_723_004, null], {
        logicalType: "TIME",
        scale: "3",
      }),
      field("NTZ", new Int64(), [-1n, null], {
        logicalType: "TIMESTAMP_NTZ",
        scale: "9",
      }),
      field(
        "LTZ",
        new Struct([epoch, fraction]),
        [{ epoch: -1n, fraction: 999_999_999 }, null],
        { logicalType: "TIMESTAMP_LTZ", scale: "9" }
      ),
      field(
        "TZ",
        new Struct([epoch, fraction, offset]),
        [{ epoch: 253_402_300_799n, fraction: 1, timezone: 1095 }, null],
        { logicalType: "TIMESTAMP_TZ", scale: "9" }
      ),
      field(
        "PACKED",
        new Struct([epoch, offset]),
        [{ epoch: -123n, timezone: 2879 }, null],
        { logicalType: "TIMESTAMP_TZ", scale: "2" }
      ),
      field("AFTER", new Utf8(), ["after", "still aligned"]),
    ])
  );

  const [result] = readSnowflakeArrow(raw, undefined, 2).batches;

  assert.deepEqual(
    Array.from({ length: 7 }, (_, column) => result.get(0, column)),
    [
      "-1",
      "3723.004000000",
      "-0.000000001",
      "-0.000000001",
      "253402300799.000000001 1095",
      "-1.230000000 2879",
      "after",
    ]
  );
  assert.deepEqual(
    Array.from({ length: 7 }, (_, column) => result.get(1, column)),
    [null, null, null, null, null, null, "still aligned"]
  );
});

test("reconciles standard Arrow temporal types against connector column metadata", () => {
  const timestamp = new TimestampNanosecond("+05:45");

  const raw = ipc(
    batch([
      field("T", new TimeMillisecond(), [1001]),
      {
        name: "TZ",
        vector: makeVector(
          makeData({ data: BigInt64Array.of(-1n), length: 1, type: timestamp })
        ),
      },
    ])
  );

  const expected = [
    { name: "T", scale: 3, type: "time" },
    { name: "TZ", scale: 9, type: "timestamp_tz" },
  ];

  const [result] = readSnowflakeArrow(raw, expected).batches;
  assert.equal(result.get(0, 0), "1.001000000");
  assert.equal(result.get(0, 1), "-0.000000001 1785");
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        expected[0],
        { name: "TZ", type: "timestamp_ntz" },
      ]),
    /timezone on TIMESTAMP_NTZ/u
  );
});

test("rejects invalid temporal precision, offsets, and child nulls", () => {
  const epoch = new Field("epoch", new Int64(), false);
  const fraction = new Field("fraction", new Int32(), true);
  const offset = new Field("timezone", new Int32(), false);
  const logical = { logicalType: "TIMESTAMP_TZ", scale: "9" };
  const struct = new Struct([epoch, fraction, offset]);
  const raw = (value) => ipc(batch([field("TZ", struct, [value], logical)]));

  const invalidOffset = readSnowflakeArrow(
    raw({ epoch: 0n, fraction: 0, timezone: 0 })
  );

  assert.throws(() => invalidOffset.batches[0].get(0, 0), /timezone offset/u);

  const invalidFraction = readSnowflakeArrow(
    raw({ epoch: 0n, fraction: 1_000_000_000, timezone: 1440 })
  );

  assert.throws(
    () => invalidFraction.batches[0].get(0, 0),
    /timestamp fraction/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw({ epoch: 0n, fraction: null, timezone: 1440 })),
    /NULL timestamp child/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw({ epoch: 0n, fraction: 0, timezone: 1440 }), [
        { name: "TZ", scale: 8, type: "timestamp_tz" },
      ]),
    /metadata mismatch/u
  );
});

test("preserves compatibility TEXT UUIDs and untyped SQL NULL in server Arrow layout", () => {
  const values = [
    "00000000-0000-0000-0000-000000000000",
    "01234567-89AB-CDEF-0123-456789abcdef",
    null,
    "ffffffff-ffff-ffff-ffff-ffffffffffff",
  ];

  const raw = ipc(
    batch([
      field("SERVER_UUID", new Utf8(), values, {
        byteLength: "16",
        charLength: "0",
        logicalType: "TEXT",
      }),
      field(
        "UNTYPED_NULL",
        new Utf8(),
        values.map(() => null),
        {
          byteLength: "0",
          charLength: "0",
          logicalType: "TEXT",
        }
      ),
      field("NO_BYTE_LENGTH", new Utf8(), values, {
        charLength: "0",
        logicalType: "TEXT",
      }),
    ])
  );

  const [record] = readSnowflakeArrow(raw, [
    { byteLength: 16, length: 0, name: "SERVER_UUID", type: "text" },
    { byteLength: 0, length: 0, name: "UNTYPED_NULL", type: "text" },
    { length: 0, name: "NO_BYTE_LENGTH", type: "text" },
  ]).batches;

  for (const [row, value] of values.entries()) {
    assert.equal(record.get(row, 0), value);
    assert.equal(record.get(row, 1), null);
    assert.equal(record.get(row, 2), value);
  }
});

test("reconciles GeoJSON OBJECT results with UTF-8 TEXT fields only for geospatial columns", () => {
  const point = '{"type":"Point","coordinates":[1.25,-2.5]}';

  const raw = ipc(
    batch([field("G", new Utf8(), [point, null], { logicalType: "TEXT" })])
  );

  for (const extTypeName of ["GEOGRAPHY", "geometry"]) {
    const column = { extTypeName, name: "G", type: "object" };
    const [rows] = readSnowflakeArrow(raw, [column]).batches;
    assert.equal(rows.get(0, 0), point);
    assert.equal(rows.get(1, 0), null);

    const incompatible = ipc(
      batch([
        field("G", new Binary(), [Uint8Array.of(1)], { logicalType: "TEXT" }),
      ])
    );

    assert.throws(
      () => readSnowflakeArrow(incompatible, [column]),
      /physical layout/u
    );
    assert.throws(
      () => readSnowflakeArrow(raw, [{ ...column, type: "binary" }]),
      /logical type mismatch/u
    );
  }

  for (const extTypeName of [undefined, null, "", "OTHER"]) {
    assert.throws(
      () =>
        readSnowflakeArrow(raw, [{ extTypeName, name: "G", type: "object" }]),
      /logical type mismatch/u
    );
  }
});

test("preserves semi-structured UTF-8 text and distinguishes JSON null from SQL NULL", () => {
  const variant = ' {\n\t"number": 9007199254740993.0001, "雪": null } ';
  const object = '{"b": -0.000000000000000001, "a": "\\u96ea"}';
  const array = '[ null, 4e+38, "" ]';

  const raw = ipc(
    batch([
      field("V", new Utf8(), [variant, "null", null], {
        logicalType: "VARIANT",
      }),
      field("O", new Utf8(), [object, "{}", null], { logicalType: "object" }),
      field("A", new Utf8(), [array, "[]", null]),
    ])
  );

  const [result] = readSnowflakeArrow(raw, [
    { name: "V", type: "variant" },
    { name: "O", type: "object" },
    { name: "A", type: "array" },
  ]).batches;

  assert.deepEqual(
    Array.from({ length: 3 }, (_row, row) =>
      Array.from({ length: 3 }, (_column, column) => result.get(row, column))
    ),
    [
      [variant, object, array],
      ["null", "{}", "[]"],
      [null, null, null],
    ]
  );
});

test("decodes native structured arrays and objects from embedded logical types", () => {
  const child = new Field("item", new Int32());

  const array = ipc(
    batch([field("A", new List(child), [[1, 2]], { logicalType: "ARRAY" })])
  );

  const object = ipc(
    batch([
      field("O", new Struct([child]), [{ item: 1 }], { logicalType: "OBJECT" }),
    ])
  );

  assert.deepEqual(readSnowflakeArrow(array).batches[0].get(0, 0), [1n, 2n]);
  assert.deepEqual(readSnowflakeArrow(object).batches[0].get(0, 0), {
    item: 1n,
  });
});

test("retains duplicate column names without changing positional values", () => {
  const raw = Buffer.from(
    ipc(
      batch([
        field("ID", new Int64(), [42n]),
        field("ZZ", new Utf8(), ["text"]),
      ])
    )
  );

  // Arrow JS table construction can collapse duplicate-name field types.
  // Replace the name in the written schema without changing the physical types.
  const nameOffset = raw.indexOf("ZZ");
  assert.ok(nameOffset > 0);
  raw.write("ID", nameOffset, 2, "utf-8");

  const result = readSnowflakeArrow(raw);
  assert.deepEqual(result.names, ["ID", "ID"]);
  assert.equal(result.batches[0].get(0, 0), 42n);
  assert.equal(result.batches[0].get(0, 1), "text");
});

test("preserves signed integer widths, scaled integers, negative decimal scale and float widths", () => {
  const raw = ipc(
    batch([
      field("N8", new Int8(), [-128, 2]),
      field("N16", new Int16(), [-327, 0], {
        logicalType: "FIXED",
        scale: "4",
      }),
      field("N32", new Int32(), [-2_147_483_648, 27], {
        logicalType: "FIXED",
        scale: "-2",
      }),
      field("N64", new Int64(), [9_007_199_254_740_993n, 0n], {
        logicalType: "FIXED",
        scale: "2",
      }),
      decimalField("DNEG", [-456n, 0n], 12, -3),
      decimalField(
        "DZERO",
        [99_999_999_999_999_999_999_999_999_999_999_999_999n, 0n],
        38,
        0
      ),
      field("F16", new Float16(), [1.5, -0]),
      field("F32", new Float32(), [1.25, -Infinity]),
    ])
  );

  const result = readSnowflakeArrow(raw);
  const [record] = result.batches;

  assert.deepEqual(
    result.names.map((_, column) => record.get(0, column)),
    [
      -128n,
      "-0.0327",
      "-214748364800",
      "90071992547409.93",
      "-456000",
      99_999_999_999_999_999_999_999_999_999_999_999_999n,
      1.5,
      1.25,
    ]
  );
  assert.deepEqual(
    result.names.map((_, column) => record.get(1, column)),
    [2n, "0.0000", "2700", "0.00", "0", 0n, -0, -Infinity]
  );
});

test("checks declared NUMBER precision on signed Arrow integer layouts", () => {
  const wire = ipc(
    batch([
      field("NARROW", new Int8(), [-99, 99, 0, -100, 100], {
        logicalType: "FIXED",
        precision: "2",
        scale: "1",
      }),
      field("DEFAULT", new Int8(), [-128, 127, 0, -100, 100]),
      field("WIDE", new Int64(), [
        -999_999_999_999_999_999n,
        999_999_999_999_999_999n,
        0n,
        -1_000_000_000_000_000_000n,
        1_000_000_000_000_000_000n,
      ]),
    ])
  );

  const columns = [
    { name: "NARROW", precision: 2, scale: 1, type: "fixed" },
    { name: "DEFAULT", scale: 0, type: "fixed" },
    { name: "WIDE", precision: 18, scale: 0, type: "fixed" },
  ];

  const [result] = readSnowflakeArrow(wire, columns).batches;

  assert.equal(result.get(0, 0), "-9.9");
  assert.equal(result.get(1, 0), "9.9");
  assert.equal(result.get(2, 0), "0.0");
  assert.equal(result.get(0, 1), -128n);
  assert.equal(result.get(1, 1), 127n);
  assert.equal(result.get(0, 2), -999_999_999_999_999_999n);
  assert.equal(result.get(1, 2), 999_999_999_999_999_999n);

  for (const row of [3, 4]) {
    assert.throws(() => result.get(row, 0), /integer value exceeds precision/u);
    assert.throws(() => result.get(row, 2), /integer value exceeds precision/u);
  }
});

test("joins both Decimal128 words and enforces both precision limits", () => {
  const max = 10n ** 38n - 1n;
  const word = 2n ** 64n;
  const coefficients = [max, -max, word, -word, word - 1n, -word - 1n, 0n];

  const raw = ipc(
    batch([
      decimalField("I", coefficients, 38, 0),
      decimalField("F", coefficients, 38, 38),
    ])
  );

  const [result] = readSnowflakeArrow(raw).batches;

  assert.deepEqual(
    coefficients.map((_coefficient, row) => result.get(row, 0)),
    coefficients
  );
  assert.equal(result.get(0, 1), `0.${"9".repeat(38)}`);
  assert.equal(result.get(1, 1), `-0.${"9".repeat(38)}`);
  assert.equal(result.get(6, 1), `0.${"0".repeat(38)}`);

  const invalid = ipc(batch([decimalField("I", [max + 1n, -max - 1n], 38, 0)]));
  const [invalidResult] = readSnowflakeArrow(invalid).batches;
  assert.throws(() => invalidResult.get(0, 0), /value exceeds precision/u);
  assert.throws(() => invalidResult.get(1, 0), /value exceeds precision/u);
});

test("reads native intervals as exact signed month and nanosecond counts", () => {
  const month = { logicalType: "INTERVAL_YEAR_MONTH", scale: "0" };
  const day = { logicalType: "INTERVAL_DAY_TIME", scale: "9" };

  const expected = [
    { name: "MONTHS", scale: 0, type: "interval_year_month" },
    { name: "NANOS", scale: 9, type: "interval_day_time" },
    { name: "WIDE", precision: 9, scale: 9, type: "interval_day_time" },
  ];

  const upper = 86_399_999_999_999_999_999_999n;

  const raw = ipc(
    batch([
      field(
        "MONTHS",
        new Int64(),
        [-11_999_999_999n, 11_999_999_999n, null],
        month
      ),
      field("NANOS", new Int64(), [-9_007_199_254_740_993n, 1n, null], day),
      {
        ...decimalField("WIDE", [upper, -upper, 0n], 23, 0),
        metadata: day,
      },
    ])
  );

  const [record] = readSnowflakeArrow(raw, expected).batches;

  assert.deepEqual(
    [0, 1, 2].map((row) => expected.map((_, col) => record.get(row, col))),
    [
      ["-11999999999", "-9007199254740993", String(upper)],
      ["11999999999", "1", String(-upper)],
      [null, null, "0"],
    ]
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { ...expected[0], scale: 2 },
        ...expected.slice(1),
      ]),
    /numeric metadata mismatch/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { ...expected[0], type: "fixed" },
        ...expected.slice(1),
      ]),
    /logical type mismatch/u
  );
});

test("interval Decimal128 returns the coefficient regardless of physical scale", () => {
  const [record] = readSnowflakeArrow(
    ipc(
      batch([
        {
          ...decimalField("M", [48n], 10, -2),
          metadata: { logicalType: "INTERVAL_YEAR_MONTH", scale: "1" },
        },
        {
          ...decimalField("D", [-12n], 23, 3),
          metadata: { logicalType: "INTERVAL_DAY_TIME", scale: "9" },
        },
        field("SHORT", new Int16(), [-50], {
          logicalType: "INTERVAL_DAY_TIME",
        }),
      ])
    )
  ).batches;

  assert.deepEqual(
    [0, 1, 2].map((column) => record.get(0, column)),
    ["48", "-12", "-50"]
  );
});

test("rejects incompatible interval layouts, scales, and values outside Snowflake bounds", () => {
  const month = { logicalType: "INTERVAL_YEAR_MONTH" };
  const day = { logicalType: "INTERVAL_DAY_TIME" };

  assert.throws(
    () => readSnowflakeArrow(ipc(batch([field("D", new Utf8(), ["10"], day)]))),
    /unsupported logical type or physical layout/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(ipc(batch([field("M", new Uint32(), [10], month)]))),
    /expected signed integer/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(
        ipc(batch([field("M", new Int32(), [10], { ...month, scale: "10" })]))
      ),
    /invalid interval scale/u
  );

  const [record] = readSnowflakeArrow(
    ipc(
      batch([
        field("M", new Int64(), [12_000_000_000n, -12_000_000_000n], month),
        {
          ...decimalField(
            "D",
            [86_400_000_000_000_000_000_000n, -86_400_000_000_000_000_000_000n],
            23,
            0
          ),
          metadata: day,
        },
      ])
    )
  ).batches;

  for (const row of [0, 1]) {
    assert.throws(() => record.get(row, 0), /interval value exceeds range/u);
    assert.throws(() => record.get(row, 1), /interval value exceeds range/u);
  }
});

test("cross-checks expected connector names, types and precision/scale before decoding", () => {
  const raw = ipc(
    batch([
      field("ID", new Int32(), [312]),
      decimalField("TOTAL", [125n], 10, 2),
      field("TXT", new Utf8(), ["text"], { logicalType: "TEXT" }),
    ])
  );

  const expected = [
    { name: "ID", scale: 2, type: "fixed" },
    { name: "TOTAL", precision: 10, scale: 2, type: "FIXED" },
    { name: "TXT", type: "varchar" },
  ];

  const checked = readSnowflakeArrow(raw, expected);

  assert.deepEqual(
    checked.names.map((_, column) => checked.batches[0].get(0, column)),
    ["3.12", "1.25", "text"]
  );
  assert.throws(
    () => readSnowflakeArrow(raw, expected.slice(1)),
    /column count mismatch/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { ...expected[0], name: "private-name" },
        ...expected.slice(1),
      ]),
    /column name mismatch/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        ...expected.slice(0, 2),
        { name: "TXT", type: "binary" },
      ]),
    /logical type mismatch/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        expected[0],
        { ...expected[1], scale: 3 },
        expected[2],
      ]),
    /Decimal128 metadata mismatch/u
  );
  assert.throws(
    () =>
      readSnowflakeArrow(raw, [
        { name: "ID", type: "TIME" },
        ...expected.slice(1),
      ]),
    /missing temporal integer scale/u
  );

  const embedded = ipc(
    batch([
      field("ID", new Int32(), [312], { logicalType: "FIXED", scale: "1" }),
    ])
  );

  assert.throws(
    () => readSnowflakeArrow(embedded, [expected[0]]),
    /numeric metadata mismatch/u
  );
});

test("rejects unsupported logical or physical types even when their slots could be decoded", () => {
  for (const column of [
    field("SECRET", new Int64(), [30n], { logicalType: "TIME" }),
    field("SECRET", new Int32(), [30], { logicalType: "FIXED" }),
    field("SECRET", new Utf8(), ["{}"], { logicalType: "GEOGRAPHY" }),
    field("SECRET", new Uint32(), [30]),
    field("SECRET", new Struct([new Field("nested", new Int32())]), [
      { nested: 1 },
    ]),
  ]) {
    const bytes = ipc(batch([column]));

    assert.throws(() => readSnowflakeArrow(bytes), {
      message: /^(?!.*SECRET)Invalid or unsupported Arrow IPC:/u,
    });
  }
});

test("reads MAP in UTF-8 Arrow without parsing or changing its text", () => {
  const json = '{ "1": { "x": null }, "雪": [9007199254740993] }';
  const cells = [json, "{}", null];

  const bytes = ipc(
    batch([field("M", new Utf8(), cells, { logicalType: "MAP" })])
  );

  const manifest = [{ name: "M", nullable: true, type: "map" }];
  const [physical] = readSnowflakeArrow(bytes, manifest).batches;
  assert.deepEqual(physical.getColumn(0), cells);
  assert.equal(physical.get(0, 0), json);

  const withoutAnnotation = ipc(batch([field("M", new Utf8(), cells)]));
  assert.deepEqual(
    readSnowflakeArrow(withoutAnnotation, manifest).batches[0].getColumn(0),
    cells
  );
  assert.throws(
    () => readSnowflakeArrow(bytes, [{ name: "M", type: "object" }]),
    /logical type mismatch/u
  );
});

test("reads native Arrow Map and preserves nulls, order, and empty maps", () => {
  const entry = new Struct([
    new Field("key", new Utf8(), false),
    new Field("value", new Int32(), true),
  ]);

  const map = new Map_(new Field("entries", entry, false));

  const bytes = ipc(
    batch([
      field(
        "M",
        map,
        [
          new Map([
            ["x", 1],
            ["y", null],
          ]),
          null,
          new Map(),
        ],
        {
          logicalType: "MAP",
        }
      ),
    ])
  );

  const manifest = [{ name: "M", type: "map" }];
  assert.equal(inspectSnowflakeArrowIpc(bytes, manifest, 3), 3);
  const [decoded] = readSnowflakeArrow(bytes, manifest).batches;
  assert.deepEqual(decoded.getColumn(0), [
    new Map([
      ["x", 1n],
      ["y", null],
    ]),
    null,
    new Map(),
  ]);
  assert.notEqual(decoded.get(0, 0), decoded.get(0, 0));
});

const binaryProperty = (object) =>
  Object.getOwnPropertyDescriptor(object, "__proto__").value;

test("ignores a required Struct child placeholder beneath a NULL parent", () => {
  const type = new Struct([new Field("N", new Int64(), false)]);
  const [child] = vectorFromArray([null, 42n], new Int64()).data;

  const encode = (nullBitmap, nullCount) =>
    ipc(
      batch([
        {
          metadata: { logicalType: "OBJECT" },
          name: "O",
          vector: makeVector(
            makeData({
              children: [child],
              length: 2,
              nullBitmap,
              nullCount,
              type,
            })
          ),
        },
      ])
    );

  const [masked] = readSnowflakeArrow(encode(Uint8Array.of(2), 1)).batches;
  assert.deepEqual(masked.getColumn(0), [null, { N: 42n }]);
  const [visible] = readSnowflakeArrow(encode(Uint8Array.of(3), 0)).batches;
  assert.throws(() => visible.get(0, 0), /NULL/u);
});

test("reads nested manifest-typed Arrow lists and objects with safe names and owned binaries", () => {
  const type = new List(
    new Field(
      "item",
      new Struct([
        new Field("__proto__", new Binary(), false),
        new Field("N", new Int64(), false),
      ]),
      true
    )
  );

  const integer = 9_007_199_254_740_993n;

  const bytes = ipc(
    batch([
      field("L", type, [
        [{ N: integer, ["__proto__"]: Uint8Array.of(9, 10) }, null],
        [],
        null,
      ]),
    ])
  );

  const manifest = [
    {
      fields: [
        {
          fields: [
            { name: "__proto__", nullable: false, type: "binary" },
            { name: "N", nullable: false, scale: 0, type: "fixed" },
          ],
          type: "object",
        },
      ],
      name: "L",
      type: "array",
    },
  ];

  const sliced = new Uint8Array(bytes.length + 16).subarray(
    8,
    8 + bytes.length
  );

  sliced.set(bytes);
  const [owned] = readSnowflakeArrow(sliced, manifest).batches;
  const [borrowed] = readSnowflakeArrow(sliced, manifest, 3, "view").batches;
  const [first, empty, missing] = owned.getColumn(0);
  assert.equal(Object.getPrototypeOf(first[0]), Object.prototype);
  assert.equal(Object.hasOwn(first[0], "__proto__"), true);
  assert.deepEqual(first, [
    { N: integer, ["__proto__"]: Uint8Array.of(9, 10) },
    null,
  ]);
  assert.deepEqual(empty, []);
  assert.equal(missing, null);
  binaryProperty(first[0])[0] = 255;
  assert.deepEqual(binaryProperty(owned.get(0, 0)[0]), Uint8Array.of(9, 10));
  assert.equal(binaryProperty(borrowed.get(0, 0)[0]).buffer, sliced.buffer);
  assert.throws(
    () => readSnowflakeArrow(bytes),
    /unsupported native ARRAY metadata/u
  );
});

test("rejects duplicate native Map keys and incompatible physical key types", () => {
  const map = (key) =>
    new Map_(
      new Field(
        "entries",
        new Struct([
          new Field("key", key, false),
          new Field("value", new Utf8(), true),
        ]),
        false
      )
    );

  const encode = (key, values) =>
    Buffer.from(
      ipc(batch([field("M", map(key), [values], { logicalType: "MAP" })]))
    );

  const bytes = encode(
    new Utf8(),
    new Map([
      ["alpha", "one"],
      ["omega", "two"],
    ])
  );

  const keyBytes = bytes.indexOf("alphaomega");
  assert.ok(keyBytes > 0);
  bytes.write("alpha", keyBytes + 5);
  const [duplicate] = readSnowflakeArrow(bytes).batches;
  assert.throws(() => duplicate.get(0, 0), /duplicate MAP key/u);
  assert.throws(
    () => readSnowflakeArrow(encode(new Float64(), new Map([[0.5, "value"]]))),
    /MAP key/u
  );

  const [exact] = readSnowflakeArrow(
    encode(new Int64(), new Map([[9_007_199_254_740_993n, "exact"]]))
  ).batches;

  assert.deepEqual(
    exact.get(0, 0),
    new Map([[9_007_199_254_740_993n, "exact"]])
  );
});

test("distinguishes empty structured Arrow objects from NULL", () => {
  const type = new Struct([]);

  const bytes = ipc(
    batch([
      {
        name: "O",
        vector: makeVector(
          makeData({
            children: [],
            length: 3,
            nullBitmap: Uint8Array.of(5),
            nullCount: 1,
            type,
          })
        ),
      },
    ])
  );

  const manifest = [{ fields: [], name: "O", type: "object" }];
  const [decoded] = readSnowflakeArrow(bytes, manifest).batches;
  assert.deepEqual(decoded.getColumn(0), [{}, null, {}]);
});

test("bounds malformed streams and reports corrupted UTF-8 and Decimal128 safely", () => {
  const bytes = ipc(batch([field("TXT", new Utf8(), ["private-payload"])]));

  assert.throws(() => readSnowflakeArrow(bytes.subarray(0, 10)), /truncated/u);
  assert.throws(
    () => readSnowflakeArrow(bytes.subarray(0, -8)),
    /end-of-stream/u
  );

  const broken = Buffer.from(bytes);
  const start = broken.indexOf("private-payload");
  assert.ok(start > 0);
  broken[start] = 255;

  const [malformedText] = readSnowflakeArrow(broken).batches;
  assert.throws(() => malformedText.get(0, 0), /Invalid Arrow IPC UTF-8 text/u);

  const [badDecimal] = readSnowflakeArrow(
    ipc(batch([decimalField("D", [10n], 1, 0)]))
  ).batches;

  assert.throws(() => badDecimal.get(0, 0), /value exceeds precision/u);
});

test("reads sequential and sparse UTF-8 cells across ASCII, multibyte and long spans", () => {
  const rows = Array.from({ length: 701 }, (_, i) =>
    i % 83 === 0 ? null : `id\0${i}`
  );

  rows[129] = "雪😀";
  rows[201] = "";
  rows[288] = "\uFEFFprefix";
  rows[384] = "x".repeat(32_000);

  const [record] = readSnowflakeArrow(
    ipc(batch([field("S", new Utf8(), rows)]))
  ).batches;

  for (const index of [
    424, 423, 0, 1, 200, 128, 129, 290, 288, 383, 384, 385, 700,
  ]) {
    assert.equal(record.get(index, 0), rows[index]);
  }

  assert.deepEqual(
    rows.map((_, i) => record.get(i, 0)),
    rows
  );
});

test("a malformed future UTF-8 cell only fails when it is read", () => {
  const rows = Array.from({ length: 190 }, (_, i) => `row-${i};`);
  const ids = rows.map((_, i) => i);

  const payload = Buffer.from(
    ipc(batch([field("S", new Utf8(), rows), field("ID", new Int32(), ids)]))
  );

  const invalid = payload.indexOf("row-59;");
  assert.ok(invalid > 0);
  payload[invalid] = 0xff;
  const [record] = readSnowflakeArrow(payload).batches;
  assert.equal(record.get(0, 0), rows[0]);
  assert.equal(record.get(1, 0), rows[1]);
  assert.equal(record.get(2, 0), rows[2]);
  assert.deepEqual(record.getColumn(1), ids.map(BigInt));
  assert.throws(() => record.getColumn(0), /Invalid Arrow IPC UTF-8 text/u);
  assert.throws(() => record.get(59, 0), /Invalid Arrow IPC UTF-8 text/u);
  assert.equal(record.get(60, 0), rows[60]);
});

test("UTF-8 read-ahead keeps cell boundaries across mixed text and skipped NULLs", () => {
  const rows = ["start", null, "", "prefix", "a", "b", "tail", "\uFEFF雪😀"];
  const payload = Buffer.from(ipc(batch([field("S", new Utf8(), rows)])));
  const split = payload.indexOf("abtail");

  assert.ok(split > 0);
  // These bytes form an accent when joined, but are invalid in separate cells.
  payload.set([0xc3, 0xa9], split);

  const [record] = readSnowflakeArrow(payload).batches;

  for (const row of [0, 1, 2, 3, 6, 7, 3, 0]) {
    assert.equal(record.get(row, 0), rows[row]);
  }

  assert.throws(() => record.get(4, 0), /Invalid Arrow IPC UTF-8 text/u);
  assert.throws(() => record.get(5, 0), /Invalid Arrow IPC UTF-8 text/u);
  assert.equal(record.get(6, 0), rows[6]);
  assert.equal(record.get(7, 0), rows[7]);
});

test("public Arrow row projection leaves errors in later pages deferred", async (context) => {
  const ids = Array.from({ length: 258 }, (_, index) => index);
  const notes = ids.map((id) => (id === 200 ? null : `note-${id};`));

  const bytes = Buffer.from(
    ipc(
      batch([field("ID", new Int32(), ids), field("NOTE", new Utf8(), notes)])
    )
  );

  const invalid = bytes.indexOf("note-256;");

  assert.ok(invalid > 0);
  bytes[invalid] = 0xff;

  context.mock.method(globalThis, "fetch", (input) => {
    const { pathname } = new URL(input);

    if (pathname === "/session/v1/login-request") {
      return Promise.resolve(
        Response.json({ data: { token: "fixture-session" }, success: true })
      );
    }

    if (pathname === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(pathname, "/queries/v1/query-request");

    return Promise.resolve(
      Response.json({
        data: {
          queryId: "bounded-projection",
          queryResultFormat: "arrow",
          rowsetBase64: bytes.toString("base64"),
          rowtype: [
            { name: "ID", scale: 0, type: "fixed" },
            { name: "NOTE", type: "text" },
          ],
          total: ids.length,
        },
        success: true,
      })
    );
  });

  const session = await openSession({
    account: "fixture",
    token: "fixture",
    transformResultNames: (name) =>
      name === "ID" ? "__proto__" : name.toLowerCase(),
    username: "fixture",
  });

  context.after(session.close);
  const reader = session.stream("SELECT ID, NOTE")[Symbol.asyncIterator]();

  for (let row = 0; row < 256; row += 1) {
    // oxlint-disable-next-line no-await-in-loop -- Consume the valid page before requesting the next row.
    const { value } = await reader.next();

    assert.equal(Object.getPrototypeOf(value), Object.prototype);
    assert.ok(Object.hasOwn(value, "__proto__"));
    assert.equal(
      Object.getOwnPropertyDescriptor(value, "__proto__")?.value,
      BigInt(row)
    );
    assert.equal(value.note, notes[row]);
  }

  await assert.rejects(reader.next(), {
    name: "SessionError",
    operation: "decode",
    queryId: "bounded-projection",
  });
});

const firstRecordBuffers = (bytes) => {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const metadata = 16 + view.getInt32(4, true);
  const reference = (offset) => offset + view.getUint32(offset, true);

  const tableField = (table, slot) =>
    table +
    view.getUint16(table - view.getInt32(table, true) + 4 + slot * 2, true);

  const message = reference(metadata);
  const record = reference(tableField(message, 2));
  const buffers = reference(tableField(record, 2)) + 4;
  const bodyStart = metadata + view.getInt32(metadata - 4, true);

  return { bodyStart, buffers, view };
};

test("validates native List offsets against flattened child row count", () => {
  const type = new List(new Field("item", new Int32(), true));

  const bytes = ipc(
    batch([field("L", type, [[1, 2], [], null], { logicalType: "ARRAY" })])
  );

  const { bodyStart, buffers, view } = firstRecordBuffers(bytes);
  const offsetStart = bodyStart + Number(view.getBigInt64(buffers + 16, true));
  view.setInt32(offsetStart + 4, 3, true);
  assert.throws(() => readSnowflakeArrow(bytes), /offsets/u);
});

test("checks binary offsets before returning either copied values or views", () => {
  const bytes = ipc(
    batch([field("BYTES", new Binary(), [Uint8Array.of(1), Uint8Array.of(2)])])
  );

  const { bodyStart, buffers, view } = firstRecordBuffers(bytes);
  const offsets = bodyStart + Number(view.getBigInt64(buffers + 16, true));

  view.setInt32(offsets + 4, 0x7f_ff_ff_ff, true);

  for (const mode of ["copy", "view"]) {
    assert.throws(
      () => readSnowflakeArrow(bytes, undefined, 2, mode),
      /invalid variable-width offsets/u
    );
  }
});

test("ignores validity padding and rejects inconsistent or truncated scalar bitmaps", () => {
  const rows = [0, 1, 2, 3, 4, 5, 6, 7, 8, null, 10];
  const bytes = ipc(batch([field("ID", new Int32(), rows)]));
  const { bodyStart, buffers, view } = firstRecordBuffers(bytes);
  const validity = bodyStart + Number(view.getBigInt64(buffers, true));
  bytes[validity + 1] = 0b1111_1101;

  const [decoded] = readSnowflakeArrow(bytes).batches;
  assert.deepEqual(
    rows.map((_, row) => decoded.get(row, 0)),
    [0n, 1n, 2n, 3n, 4n, 5n, 6n, 7n, 8n, null, 10n]
  );

  bytes[validity + 1] = 0b1111_1111;
  assert.throws(
    () => readSnowflakeArrow(bytes),
    /null count does not match validity bitmap/u
  );

  view.setBigInt64(buffers + 8, 1n, true);
  assert.throws(() => readSnowflakeArrow(bytes), /truncated validity bitmap/u);
});

test("rejects a record batch buffer whose declared extent leaves the message body", () => {
  const bytes = ipc(batch([field("ID", new Int64(), [42n, null])]));
  const { buffers, view } = firstRecordBuffers(bytes);
  // The first Buffer descriptor is the validity bitmap for ID.
  view.setBigInt64(buffers + 8, 100_000n, true);

  assert.throws(
    () => readSnowflakeArrow(bytes),
    /invalid 64-bit length or offset/u
  );
  assert.throws(
    () => inspectSnowflakeArrowIpc(bytes, [{ name: "ID" }], 2),
    /invalid 64-bit length or offset/u
  );
});

// Separate external chunks carry their own schema and complete record batches.
test("reads independent Go Arrow chunk streams and checks each connector row count", () => {
  // Generated with Arrow Go v18.4.0 using the schema and writer from
  // https://github.com/snowflakedb/gosnowflake/blob/88bd273c7870e6c12e0faf669beba6bf8c49accf/chunk_downloader_test.go#L47-L65
  // The first fixture reproduces its id=1 batch. The second uses two large
  // signed values with the same schema and an independent IPC writer.
  const first = Buffer.from(
    "/////3gAAAAQAAAAAAAKAAwACgAJAAQACgAAABAAAAAAAQQACAAIAAAABAAIAAAABAAAAAEAAAAUAAAAEAAUABAAAAAPAAgAAAAEABAAAAAQAAAAGAAAAAAAAAIcAAAAAAAAAAgADAAIAAcACAAAAAAAAAFAAAAAAgAAAGlkAAD/////iAAAABQAAAAAAAAADAAWABQAEwAMAAQADAAAAAgAAAAAAAAAFAAAAAAAAAMEAAoAGAAMAAgABAAKAAAAFAAAADgAAAABAAAAAAAAAAAAAAACAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAAAAAAAQAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAP////8AAAAA",
    "base64"
  );

  const second = Buffer.from(
    "/////3gAAAAQAAAAAAAKAAwACgAJAAQACgAAABAAAAAAAQQACAAIAAAABAAIAAAABAAAAAEAAAAUAAAAEAAUABAAAAAPAAgAAAAEABAAAAAQAAAAGAAAAAAAAAIcAAAAAAAAAAgADAAIAAcACAAAAAAAAAFAAAAAAgAAAGlkAAD/////iAAAABQAAAAAAAAADAAWABQAEwAMAAQADAAAABAAAAAAAAAAFAAAAAAAAAMEAAoAGAAMAAgABAAKAAAAFAAAADgAAAACAAAAAAAAAAAAAAACAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAAAQAAAAIAAAAAAAAAAAAAAAAAAAABAAAAAAAgAP7//////////////wAAAAA=",
    "base64"
  );

  const columns = [{ name: "id", precision: 38, scale: 0, type: "fixed" }];
  const schemaBytes = 8 + first.readInt32LE(4);

  // A zero-row initial stream need not provide a physical record batch.
  assert.deepEqual(
    readSnowflakeArrow(first.subarray(0, schemaBytes), columns, 0),
    {
      batches: [],
      names: ["id"],
      numRows: 0,
    }
  );

  const chunks = [
    readSnowflakeArrow(first, columns, 1),
    readSnowflakeArrow(second.subarray(0, -8), columns, 2),
  ];

  const decoded = chunks.flatMap(({ batches }) =>
    batches.flatMap((record) =>
      Array.from({ length: record.numRows }, (_, row) => record.get(row, 0))
    )
  );

  assert.deepEqual(decoded, [1n, 9_007_199_254_740_993n, -2n]);
  assert.throws(
    () => readSnowflakeArrow(second, columns, 3),
    /row count mismatch/u
  );
  assert.throws(
    () => readSnowflakeArrow(second.subarray(0, -8), columns, 3),
    /row count mismatch/u
  );
  assert.throws(
    () => readSnowflakeArrow(second.subarray(0, -9), columns, 2),
    /length or offset/u
  );
  assert.throws(
    () => readSnowflakeArrow(second.subarray(schemaBytes), columns, 2),
    /expected initial schema/u
  );
});

test("decodes Arrow dictionary values through exact temporal, decimal and interval readers", () => {
  const timestamp = makeVector(
    makeData({
      data: BigInt64Array.of(-1n, 1n),
      length: 2,
      type: new TimestampNanosecond(),
    })
  );

  const decimal = decimalField("D", [-12_300n, 9_007_199_254_740_993n], 38, 4);
  const interval = decimalField("I", [-1n, 9_007_199_254_740_993n], 23, 4);

  const dict = (id, name, dictionary, metadata) => {
    const type = new Dictionary(dictionary.type, new Int8(), id);

    return {
      metadata,
      name,
      vector: makeVector(
        makeData({
          data: Int8Array.of(1, 0, 1),
          dictionary,
          length: 3,
          type,
        })
      ),
    };
  };

  const bytes = ipc(
    batch([
      dict(40, "NTZ", timestamp),
      dict(41, "AMOUNT", decimal.vector),
      dict(42, "INTERVAL", interval.vector, {
        logicalType: "INTERVAL_DAY_TIME",
      }),
    ])
  );

  const [result] = readSnowflakeArrow(bytes).batches;
  assert.deepEqual(result.getColumn(0), [
    "0.000000001",
    "-0.000000001",
    "0.000000001",
  ]);
  assert.deepEqual(result.getColumn(1), [
    "900719925474.0993",
    "-1.2300",
    "900719925474.0993",
  ]);
  assert.deepEqual(result.getColumn(2), [
    "9007199254740993",
    "-1",
    "9007199254740993",
  ]);
});

test("reads all Arrow dictionary integer index widths and rejects invalid indices only when visible", () => {
  const valueType = new Utf8();
  const dictionary = vectorFromArray(["zero", "one", null], valueType);

  const input = [
    [new Int8(), Int8Array.of(1, 2, -1, 0)],
    [new Uint8(), Uint8Array.of(1, 2, 255, 0)],
    [new Int16(), Int16Array.of(1, 2, -1, 0)],
    [new Uint16(), Uint16Array.of(1, 2, 65_535, 0)],
    [new Int32(), Int32Array.of(1, 2, -1, 0)],
    [new Uint32(), Uint32Array.of(1, 2, 4_294_967_295, 0)],
    [new Int64(), BigInt64Array.of(1n, 2n, -1n, 0n)],
    [new Uint64(), BigUint64Array.of(1n, 2n, 2n ** 64n - 1n, 0n)],
  ];

  for (const [indexType, data] of input) {
    const type = new Dictionary(valueType, indexType, 77);

    const encode = (validity) =>
      ipc(
        batch([
          {
            name: "CATEGORY",
            vector: makeVector(
              makeData({
                data,
                dictionary,
                length: 4,
                nullBitmap: Uint8Array.of(validity),
                nullCount: 1,
                type,
              })
            ),
          },
        ])
      );

    const [masked] = readSnowflakeArrow(encode(0b1011)).batches;
    assert.deepEqual(masked.getColumn(0), ["one", null, null, "zero"]);
    const [visible] = readSnowflakeArrow(encode(0b0111)).batches;
    assert.equal(visible.get(3, 0), null);
    assert.throws(() => visible.get(2, 0), /dictionary index out of bounds/u);
  }
});

test("leaves invalid dictionary labels lazy across repeated text reads", () => {
  const valueType = new Utf8();

  const dictionary = vectorFromArray(
    ["short", "invalid label", null],
    valueType
  );

  const type = new Dictionary(valueType, new Int8(), 78);

  const bytes = Buffer.from(
    ipc(
      batch([
        {
          name: "LABEL",
          vector: makeVector(
            makeData({
              data: Int8Array.of(0, 2, 0, 1),
              dictionary,
              length: 4,
              type,
            })
          ),
        },
      ])
    )
  );

  const corrupt = bytes.indexOf("invalid label");
  assert.ok(corrupt > 0);
  bytes[corrupt] = 255;
  const [decoded] = readSnowflakeArrow(bytes).batches;
  assert.equal(decoded.get(0, 0), "short");
  assert.equal(decoded.get(1, 0), null);
  assert.equal(decoded.get(2, 0), "short");
  assert.throws(() => decoded.get(3, 0), /Invalid Arrow IPC UTF-8 text/u);
});
