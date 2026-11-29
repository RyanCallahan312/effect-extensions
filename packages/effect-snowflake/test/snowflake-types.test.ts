import { it } from "@effect/vitest";
import {
  Binary,
  BinaryView,
  Bool,
  BufferType,
  Data,
  DateDay,
  DateMillisecond,
  Decimal,
  Dictionary,
  DurationSecond,
  Field,
  FixedSizeBinary,
  FixedSizeList,
  Float16,
  Float32,
  Float64,
  Int8,
  Int16,
  Int32,
  Int64,
  IntervalDayTime,
  LargeUtf8,
  List,
  makeData,
  makeVector,
  Map_,
  Null,
  RecordBatch,
  Schema,
  Struct,
  Table,
  tableFromArrays,
  TimeMicrosecond,
  TimeMillisecond,
  TimeNanosecond,
  TimeSecond,
  TimestampMicrosecond,
  TimestampMillisecond,
  TimestampNanosecond,
  TimestampSecond,
  Uint8,
  Uint32,
  Uint64,
  Utf8,
  Utf8View,
  vectorFromArray,
} from "apache-arrow";
import type { DataType, Vector } from "apache-arrow";
import { Result } from "effect";
import { describe, expect } from "vitest";

import * as SnowflakeTypes from "../src/snowflake-types.ts";

type Value = SnowflakeTypes.Value;

const ok = <A>(result: Result.Result<A, SnowflakeTypes.SnowflakeTypesError>) =>
  Result.getOrThrow(result);

const failure = <A>(
  result: Result.Result<A, SnowflakeTypes.SnowflakeTypesError>
) => {
  if (Result.isSuccess(result)) {
    throw new Error("expected a failure");
  }

  return result.failure;
};

/** LSB-first validity bitmap; `null` entries are invalid. */
const validity = (values: readonly (bigint | number | null)[]) => {
  const bitmap = new Uint8Array(Math.ceil(values.length / 8));

  for (const [index, value] of values.entries()) {
    if (value !== null) {
      const byte = Math.floor(index / 8);

      bitmap[byte] = (bitmap[byte] ?? 0) + 2 ** (index % 8);
    }
  }

  return bitmap;
};

const nullCount = (values: readonly (bigint | number | null)[]) =>
  values.filter((value) => value === null).length;

/** Exact fixed-width column from raw slot values, bypassing lossy builders. */
const bigints = (type: DataType, values: readonly (bigint | null)[]): Vector =>
  makeVector(
    new Data(type, 0, values.length, nullCount(values), {
      [BufferType.DATA]: BigInt64Array.from(values, (value) => value ?? 0n),
      [BufferType.VALIDITY]: validity(values),
    })
  );

const int32s = (type: DataType, values: readonly (number | null)[]): Vector =>
  makeVector(
    new Data(type, 0, values.length, nullCount(values), {
      [BufferType.DATA]: Int32Array.from(values, (value) => value ?? 0),
      [BufferType.VALIDITY]: validity(values),
    })
  );

/** Little-endian two's-complement words for Decimal128/256 slots. */
const decimals = (
  scale: number,
  bitWidth: 32 | 64 | 128 | 256,
  values: readonly (bigint | null)[]
): Vector => {
  const wordsPerValue = bitWidth / 32;
  const words = new Uint32Array(values.length * wordsPerValue);

  for (const [index, value] of values.entries()) {
    let rest = BigInt.asUintN(bitWidth, value ?? 0n);

    for (let word = 0; word < wordsPerValue; word += 1) {
      words[index * wordsPerValue + word] = Number(rest % 2n ** 32n);
      rest /= 2n ** 32n;
    }
  }

  return makeVector(
    makeData({
      data: words,
      length: values.length,
      nullBitmap: validity(values),
      nullCount: nullCount(values),
      type: new Decimal(scale, 76, bitWidth),
    })
  );
};

const defined = <A>(value: A | undefined): A => {
  if (value === undefined) {
    throw new Error("expected a value");
  }

  return value;
};

const codePoints = (value: Value | undefined) =>
  Array.from(String(value), (char) => char.codePointAt(0));

const column = (vector: Vector) =>
  ok(SnowflakeTypes.decodeTable(new Table({ value: vector }))).map(
    (row) => row.value
  );

const batchOf = (fields: readonly Field[], children: readonly Data[]) =>
  new RecordBatch(
    new Schema([...fields]),
    makeData({
      children: [...children],
      length: children[0]?.length ?? 0,
      type: new Struct([...fields]),
    })
  );

const item = <T extends DataType>(type: T) => new Field("item", type, true);

const structType = new Struct([
  new Field("a", new Int32(), true),
  new Field("b", new Utf8(), true),
]);

const cases: readonly {
  readonly name: string;
  readonly vector: () => Vector;
  readonly expected: readonly Value[];
}[] = [
  {
    expected: ["123.45", "-123.45", "0.00", "-0.05", "0.05", "1.50", null],
    name: "Decimal128 scale 2, negative, zero, padding",
    vector: () =>
      decimals(2, 128, [12_345n, -12_345n, 0n, -5n, 5n, 150n, null]),
  },
  {
    expected: [`-${"9".repeat(38)}`, "9".repeat(38), "0"],
    name: "Decimal128 scale 0 at NUMBER(38,0) bounds",
    vector: () => decimals(0, 128, [-(10n ** 38n - 1n), 10n ** 38n - 1n, 0n]),
  },
  {
    expected: ["-0.1", "214748364.7"],
    name: "Decimal32",
    vector: () => decimals(1, 32, [-1n, 2n ** 31n - 1n]),
  },
  {
    expected: ["-92233720368547.75808"],
    name: "Decimal64",
    vector: () => decimals(5, 64, [-(2n ** 63n)]),
  },
  {
    expected: ["-1.23"],
    name: "Decimal128 in a buffer not aligned to 8 bytes",
    vector: () => {
      const words = new Uint32Array(new ArrayBuffer(20), 4, 4);

      words.set(defined(decimals(2, 128, [-123n]).data[0]).values);

      return makeVector(
        makeData({ data: words, length: 1, type: new Decimal(2, 38, 128) })
      );
    },
  },
  {
    expected: ["500", "-500", "0"],
    name: "Decimal128 negative scale",
    vector: () => decimals(-2, 128, [5n, -5n, 0n]),
  },
  {
    expected: [`1${"0".repeat(50)}.0000000001`, "-0.0000000001", null],
    name: "Decimal256",
    vector: () => decimals(10, 256, [10n ** 60n + 1n, -1n, null]),
  },
  {
    expected: [
      9_007_199_254_740_991,
      -9_007_199_254_740_991,
      "9007199254740992",
      "-9007199254740993",
      "9223372036854775807",
      "-9223372036854775808",
      null,
    ],
    name: "Int64 safe and unsafe",
    vector: () =>
      bigints(new Int64(), [
        2n ** 53n - 1n,
        -(2n ** 53n - 1n),
        2n ** 53n,
        -(2n ** 53n) - 1n,
        2n ** 63n - 1n,
        -(2n ** 63n),
        null,
      ]),
  },
  {
    expected: ["18446744073709551615", 7],
    name: "Uint64",
    vector: () => vectorFromArray([2n ** 64n - 1n, 7n], new Uint64()),
  },
  {
    expected: [-128, 127, null],
    name: "Int8",
    vector: () => vectorFromArray([-128, 127, null], new Int8()),
  },
  {
    expected: [4_294_967_295, 0],
    name: "Uint32",
    vector: () => vectorFromArray([4_294_967_295, 0], new Uint32()),
  },
  {
    expected: [1.5, -0.25, null],
    name: "Float64",
    vector: () => vectorFromArray([1.5, -0.25, null], new Float64()),
  },
  {
    expected: [1.5, null],
    name: "Float32",
    vector: () => vectorFromArray([1.5, null], new Float32()),
  },
  {
    expected: [1.5, null],
    name: "Float16",
    vector: () => vectorFromArray([1.5, null], new Float16()),
  },
  {
    expected: [true, false, null, true],
    name: "Bool",
    vector: () => vectorFromArray([true, false, null, true], new Bool()),
  },
  {
    expected: ["héllo ✓", "", null],
    name: "Utf8 strings",
    vector: () => vectorFromArray(["héllo ✓", "", null], new Utf8()),
  },
  {
    expected: ["large", null],
    name: "LargeUtf8",
    vector: () => vectorFromArray(["large", null], new LargeUtf8()),
  },
  {
    expected: [new Uint8Array([1, 2, 3]), new Uint8Array(), null],
    name: "Binary",
    vector: () =>
      vectorFromArray(
        [new Uint8Array([1, 2, 3]), new Uint8Array(), null],
        new Binary()
      ),
  },
  {
    expected: ["a", null, "longer than the twelve inline bytes"],
    name: "Utf8View",
    vector: () =>
      vectorFromArray(
        ["a", null, "longer than the twelve inline bytes"],
        new Utf8View()
      ),
  },
  {
    expected: [new Uint8Array([1]), null],
    name: "BinaryView",
    vector: () =>
      vectorFromArray([new Uint8Array([1]), null], new BinaryView()),
  },
  {
    expected: [new Uint8Array([1, 2]), null],
    name: "FixedSizeBinary",
    vector: () =>
      vectorFromArray([new Uint8Array([1, 2]), null], new FixedSizeBinary(2)),
  },
  {
    expected: [null, null],
    name: "Null",
    vector: () => vectorFromArray([null, null], new Null()),
  },
  {
    expected: [
      "2023-11-14T22:13:20.123456789",
      "1969-12-31T23:59:59.999999999",
      "1970-01-01T00:00:00.000000000",
      null,
    ],
    name: "Timestamp ns NTZ, pre-1970",
    vector: () =>
      bigints(new TimestampNanosecond(), [
        1_700_000_000_123_456_789n,
        -1n,
        0n,
        null,
      ]),
  },
  {
    expected: [
      "2023-11-14T22:13:20.000000001Z",
      "1677-09-21T00:12:43.145224192Z",
    ],
    name: "Timestamp ns UTC, int64 minimum",
    vector: () =>
      bigints(new TimestampNanosecond("UTC"), [
        1_700_000_000_000_000_001n,
        -(2n ** 63n),
      ]),
  },
  {
    expected: ["1969-12-31T23:59:58.500000"],
    name: "Timestamp us, sub-millisecond digits",
    vector: () => bigints(new TimestampMicrosecond(), [-1_500_000n]),
  },
  {
    expected: ["2024-02-29T12:00:00.000001Z"],
    name: "Timestamp us UTC, leap day",
    vector: () =>
      bigints(new TimestampMicrosecond("UTC"), [1_709_208_000_000_001n]),
  },
  {
    expected: ["1970-01-01T00:00:00.000Z", "1969-12-31T23:59:59.999Z", null],
    name: "Timestamp ms with an IANA zone renders the UTC instant",
    vector: () =>
      bigints(new TimestampMillisecond("America/New_York"), [0n, -1n, null]),
  },
  {
    expected: [
      "9999-12-31T23:59:59",
      "0001-01-01T00:00:00",
      "+010000-01-01T00:00:00",
      "0000-01-01T00:00:00",
      "-000001-12-31T23:59:59",
    ],
    name: "Timestamp s at and beyond the four-digit year range",
    vector: () =>
      bigints(new TimestampSecond(), [
        253_402_300_799n,
        -62_135_596_800n,
        253_402_300_800n,
        -62_167_219_200n,
        -62_167_219_201n,
      ]),
  },
  {
    expected: ["2024-01-01T00:00:00"],
    name: "Timestamp with an empty timezone is NTZ",
    vector: () => bigints(new TimestampSecond(""), [1_704_067_200n]),
  },
  {
    expected: ["1970-01-01", "1969-12-31", "2024-01-01", "1600-02-29", null],
    name: "Date32",
    vector: () => int32s(new DateDay(), [0, -1, 19_723, -135_081, null]),
  },
  {
    expected: ["2024-01-01", "1969-12-31", null],
    name: "Date64",
    vector: () =>
      bigints(new DateMillisecond(), [
        86_400_000n * 19_723n,
        -86_400_000n,
        null,
      ]),
  },
  {
    expected: ["00:00:00", "23:59:59", null],
    name: "Time32 s",
    vector: () => int32s(new TimeSecond(), [0, 86_399, null]),
  },
  {
    expected: ["12:34:56.789"],
    name: "Time32 ms",
    vector: () => int32s(new TimeMillisecond(), [45_296_789]),
  },
  {
    expected: ["00:00:00.000001"],
    name: "Time64 us",
    vector: () => bigints(new TimeMicrosecond(), [1n]),
  },
  {
    expected: ["12:34:56.123456789", "23:59:59.999999999", null],
    name: "Time64 ns",
    vector: () =>
      bigints(new TimeNanosecond(), [
        45_296_123_456_789n,
        86_399_999_999_999n,
        null,
      ]),
  },
  {
    expected: [5n, null],
    name: "Duration",
    vector: () => bigints(new DurationSecond(), [5n, null]),
  },
  {
    expected: ["a", "b", "a", null],
    name: "Dictionary<Utf8>",
    vector: () =>
      vectorFromArray(
        ["a", "b", "a", null],
        new Dictionary(new Utf8(), new Int32())
      ),
  },
  {
    expected: [{ a: 1, b: "x" }, null, { a: null, b: "y" }],
    name: "Struct with nulls at both levels",
    vector: () =>
      vectorFromArray(
        [{ a: 1, b: "x" }, null, { a: null, b: "y" }],
        structType
      ),
  },
  {
    expected: [[1, null], [], null, [3]],
    name: "List<Int32>",
    vector: () =>
      vectorFromArray([[1, null], [], null, [3]], new List(item(new Int32()))),
  },
  {
    expected: [[{ a: 1, b: "x" }, null], [{ a: 2, b: null }]],
    name: "List<Struct>",
    vector: () =>
      vectorFromArray(
        [[{ a: 1, b: "x" }, null], [{ a: 2, b: null }]],
        new List(item(structType))
      ),
  },
  {
    expected: [[[1], [2, 3]], null],
    name: "List<List<Int32>>",
    vector: () =>
      vectorFromArray(
        [[[1], [2, 3]], null],
        new List(item(new List(item(new Int32()))))
      ),
  },
  {
    expected: [[1, 2], null, [3, 4]],
    name: "FixedSizeList",
    vector: () =>
      vectorFromArray(
        [[1, 2], null, [3, 4]],
        new FixedSizeList(2, item(new Int32()))
      ),
  },
  {
    expected: [
      [
        ["k", 1],
        ["j", null],
      ],
      null,
    ],
    name: "Map",
    vector: () =>
      vectorFromArray(
        [
          new Map([
            ["k", 1],
            ["j", null],
          ]),
          null,
        ],
        new Map_<Utf8, Int32>(
          new Field(
            "entries",
            new Struct([
              new Field("key", new Utf8(), false),
              new Field("value", new Int32(), true),
            ]),
            false
          )
        )
      ),
  },
];

describe("SnowflakeTypes decode", () => {
  it.each(cases)("$name", ({ expected, vector }) => {
    expect(column(vector())).toStrictEqual(expected);
  });

  it("keeps a leading U+FEFF in text values", () => {
    const text = "﻿value";
    const utf8Field = new Field("item", new Utf8(), true);

    const long = `${text} longer than the twelve inline bytes`;

    const vectors: readonly (readonly [string, Vector])[] = [
      [text, vectorFromArray([text], new Utf8())],
      [text, vectorFromArray([text], new LargeUtf8())],
      [text, vectorFromArray([text], new Utf8View())],
      [long, vectorFromArray([long], new Utf8View())],
      [text, vectorFromArray([text], new Dictionary(new Utf8(), new Int32()))],
    ];

    for (const [expected, vector] of vectors) {
      const [decoded] = column(vector);

      expect(codePoints(decoded)).toEqual(codePoints(expected));
    }

    expect(
      column(vectorFromArray([[text]], new List(utf8Field)))
    ).toStrictEqual([[text]]);
    expect(
      column(vectorFromArray([{ item: text }], new Struct([utf8Field])))
    ).toStrictEqual([{ item: text }]);
  });

  it("decodes arrow.uuid fixed-size binary as canonical text", () => {
    const field = new Field(
      "id",
      new FixedSizeBinary(16),
      true,
      new Map([["ARROW:extension:name", "arrow.uuid"]])
    );

    const bytes = Uint8Array.from({ length: 16 }, (_, index) => index * 17);

    const table = new Table([
      batchOf(
        [field],
        [makeData({ data: bytes, length: 1, type: new FixedSizeBinary(16) })]
      ),
    ]);

    expect(ok(SnowflakeTypes.decodeTable(table))).toStrictEqual([
      { id: "00112233-4455-6677-8899-aabbccddeeff" },
    ]);
  });

  it("copies binary values out of the Arrow buffer", () => {
    const vector = vectorFromArray([new Uint8Array([1, 2])], new Binary());
    const [decoded] = column(vector);

    if (!(decoded instanceof Uint8Array)) {
      throw new Error("expected bytes");
    }

    expect(decoded).toStrictEqual(new Uint8Array([1, 2]));
    expect(decoded.buffer).not.toBe(vector.data[0]?.values.buffer);
  });

  it("decodes multi-chunk tables, including differing dictionaries", () => {
    const dictionary = new Dictionary(new Utf8(), new Int32());

    const first = new Table({
      id: vectorFromArray([1, 2], new Int32()),
      label: vectorFromArray(["x", null], dictionary),
    });

    const second = new Table({
      id: vectorFromArray([3], new Int32()),
      label: vectorFromArray(["y"], dictionary),
    });

    const table = new Table([...first.batches, ...second.batches]);

    expect(table.batches).toHaveLength(2);
    expect(ok(SnowflakeTypes.decodeTable(table))).toStrictEqual([
      { id: 1, label: "x" },
      { id: 2, label: null },
      { id: 3, label: "y" },
    ]);
    expect(ok(SnowflakeTypes.decodeTableValues(table))).toStrictEqual([
      [1, "x"],
      [2, null],
      [3, "y"],
    ]);
  });

  it("respects chunk offsets of sliced tables", () => {
    const table = new Table({
      flag: vectorFromArray(
        [true, null, false, true, null, true, false, true, false, true],
        new Bool()
      ),
      label: vectorFromArray(
        ["a", "b", null, "d", "e", "f", "g", "h", "i", "j"],
        new Utf8()
      ),
      price: decimals(1, 128, [1n, 2n, 3n, 4n, 5n, 6n, 7n, 8n, 9n, -10n]),
      tags: vectorFromArray(
        [[1], [2], [3], [4], [5], [6], [7], [8], [9], [10]],
        new List(item(new Int32()))
      ),
    }).slice(7, 10);

    expect(ok(SnowflakeTypes.decodeTable(table))).toStrictEqual([
      { flag: true, label: "h", price: "0.8", tags: [8] },
      { flag: false, label: "i", price: "0.9", tags: [9] },
      { flag: true, label: "j", price: "-1.0", tags: [10] },
    ]);
  });

  it("keeps the last duplicate column in rows and every column in values", () => {
    const fields = [
      new Field("A", new Int32(), true),
      new Field("A", new Utf8(), true),
    ];

    const table = new Table([
      batchOf(fields, [
        defined(vectorFromArray([1], new Int32()).data[0]),
        defined(vectorFromArray(["two"], new Utf8()).data[0]),
      ]),
    ]);

    expect(ok(SnowflakeTypes.decodeTable(table))).toStrictEqual([{ A: "two" }]);
    expect(ok(SnowflakeTypes.decodeTableValues(table))).toStrictEqual([
      [1, "two"],
    ]);
  });

  it("treats a __proto__ column as data", () => {
    const [row] = ok(
      SnowflakeTypes.decodeTable(
        new Table({ ["__proto__"]: vectorFromArray([1]) })
      )
    );

    expect(Object.keys(row ?? {})).toStrictEqual(["__proto__"]);
    expect(Object.getPrototypeOf(row)).toBe(Object.prototype);
  });

  it("decodes an empty table with a schema to no rows", () => {
    const table = new Table(new Schema([new Field("a", new Int32(), true)]));

    expect(ok(SnowflakeTypes.decodeTable(table))).toStrictEqual([]);
    expect(ok(SnowflakeTypes.decodeTableValues(table))).toStrictEqual([]);
    expect(ok(SnowflakeTypes.makeDecoder(table.schema)).columns).toStrictEqual([
      "a",
    ]);
  });

  it("decodes a single batch and reuses one decoder across batches", () => {
    const table = new Table([
      ...tableFromArrays({ id: Int32Array.from([1, 2]) }).batches,
      ...tableFromArrays({ id: Int32Array.from([3]) }).batches,
    ]);

    const decoder = ok(SnowflakeTypes.makeDecoder(table.schema));

    expect(table.batches.map((batch) => ok(decoder.rows(batch)))).toStrictEqual(
      [[{ id: 1 }, { id: 2 }], [{ id: 3 }]]
    );
    expect(
      ok(SnowflakeTypes.decodeBatch(defined(table.batches[1])))
    ).toStrictEqual([{ id: 3 }]);
  });

  it("returns InvalidArrowData when a batch lacks a planned column", () => {
    const table = tableFromArrays({ id: Int32Array.of(1) });

    const decoder = ok(
      SnowflakeTypes.makeDecoder(
        new Schema([...table.schema.fields, new Field("missing", new Int32())])
      )
    );

    expect(failure(decoder.rows(defined(table.batches[0]))).reason).toBe(
      "InvalidArrowData"
    );
  });

  it("applies per-kind overrides, including nested fields", () => {
    const table = new Table({
      amount: decimals(2, 128, [-150n]),
      at: bigints(new TimestampMicrosecond("UTC"), [-1n]),
      count: bigints(new Int64(), [1n]),
      day: int32s(new DateDay(), [1]),
      nested: vectorFromArray([[1n]], new List(item(new Int64()))),
      time: int32s(new TimeMillisecond(), [1]),
    });

    const rows = ok(
      SnowflakeTypes.decodeTable(table, {
        date: (days) => days * 10,
        decimal: (unscaled, scale) => `${unscaled}e-${scale}`,
        int64: (value) => value,
        time: (nanoseconds) => nanoseconds,
        timestamp: (nanoseconds, timezone) => `${nanoseconds}@${timezone}`,
      })
    );

    expect(rows).toStrictEqual([
      {
        amount: "-150e-2",
        at: "-1000@UTC",
        count: 1n,
        day: 10,
        nested: [1n],
        time: 1_000_000n,
      },
    ]);
  });

  it("passes null for the timezone of NTZ timestamps to the hook", () => {
    const rows = ok(
      SnowflakeTypes.decodeTable(
        new Table({ at: bigints(new TimestampSecond(), [2n]) }),
        { timestamp: (nanoseconds, timezone) => [nanoseconds, timezone] }
      )
    );

    expect(rows).toStrictEqual([{ at: [2_000_000_000n, null] }]);
  });

  it("rejects unsupported Arrow types with the column position only", () => {
    const table = new Table({
      id: vectorFromArray([1], new Int32()),
      span: makeVector(
        makeData({
          data: new Int32Array(2),
          length: 1,
          type: new IntervalDayTime(),
        })
      ),
    });

    const error = failure(SnowflakeTypes.decodeTable(table));

    expect(error.reason).toBe("UnsupportedArrowType");
    expect(error.columnIndex).toBe(1);
    expect(error.arrowType).toBe("Interval<DAY_TIME>");
  });

  it("documents every mapping row with a hook that exists", () => {
    const hooks = new Set(["date", "decimal", "int64", "time", "timestamp"]);

    for (const entry of SnowflakeTypes.resultMapping) {
      expect(entry.hook === undefined || hooks.has(entry.hook)).toBe(true);
    }
  });

  it.each([
    [123n, 0, "123"],
    [-123n, 5, "-0.00123"],
    [0n, 3, "0.000"],
    [-1n, 0, "-1"],
    [7n, -3, "7000"],
  ] as const)("formatDecimal(%s, %s) = %s", (unscaled, scale, expected) => {
    expect(SnowflakeTypes.formatDecimal(unscaled, scale)).toBe(expected);
  });
});

const UTF8 = String(new Utf8());
const bytes = new Uint8Array([0, 255, 16]);
const signed = Int8Array.from([-1, 1]);

const binds: readonly {
  readonly name: string;
  readonly value: unknown;
  readonly arrow: string;
  readonly decoded: Value;
}[] = [
  { arrow: UTF8, decoded: "hello ?", name: "string", value: "hello ?" },
  { arrow: "Int64", decoded: 42, name: "safe integer", value: 42 },
  { arrow: "Float64", decoded: -0, name: "negative zero", value: -0 },
  {
    arrow: UTF8,
    decoded: "0.123456789012345",
    name: "fraction",
    value: Number("0.123456789012345"),
  },
  {
    arrow: "Int64",
    decoded: "9007199254740994",
    name: "unsafe integer number",
    value: 9_007_199_254_740_994,
  },
  {
    arrow: "Int64",
    decoded: "-9223372036854775808",
    name: "number at int64 minimum",
    value: -(2 ** 63),
  },
  {
    arrow: UTF8,
    decoded: "9223372036854775808",
    name: "number beyond int64",
    value: 2 ** 63,
  },
  { arrow: "Float64", decoded: Number.NaN, name: "NaN", value: Number.NaN },
  {
    arrow: "Float64",
    decoded: Number.POSITIVE_INFINITY,
    name: "Infinity",
    value: Number.POSITIVE_INFINITY,
  },
  {
    arrow: "Int64",
    decoded: "9007199254740993",
    name: "bigint in int64 range",
    value: 9_007_199_254_740_993n,
  },
  {
    arrow: "Int64",
    decoded: "-9223372036854775808",
    name: "bigint int64 minimum",
    value: -(2n ** 63n),
  },
  {
    arrow: UTF8,
    decoded: "18446744073709551616",
    name: "bigint beyond int64",
    value: 2n ** 64n,
  },
  { arrow: "Bool", decoded: false, name: "boolean", value: false },
  {
    arrow: "Timestamp<MILLISECOND, UTC>",
    decoded: "2024-01-02T03:04:05.678Z",
    name: "Date",
    value: new Date("2024-01-02T03:04:05.678Z"),
  },
  {
    arrow: "Timestamp<MILLISECOND, UTC>",
    decoded: "1969-12-31T23:59:59.999Z",
    name: "pre-1970 Date",
    value: new Date(-1),
  },
  { arrow: UTF8, decoded: null, name: "null", value: null },
  { arrow: UTF8, decoded: null, name: "undefined", value: undefined },
  { arrow: "Binary", decoded: bytes, name: "Uint8Array", value: bytes },
  {
    arrow: "Binary",
    decoded: new Uint8Array([255, 1]),
    name: "Int8Array",
    value: signed,
  },
  {
    arrow: "Int32",
    decoded: 7,
    name: "typed parameter",
    value: SnowflakeTypes.param(new Int32(), 7),
  },
  {
    arrow: "Int32",
    decoded: null,
    name: "typed null parameter",
    value: SnowflakeTypes.param(new Int32(), null),
  },
];

describe("SnowflakeTypes encodeParameters", () => {
  it.each(binds)("round-trips $name as $arrow", ({ arrow, decoded, value }) => {
    const table = ok(SnowflakeTypes.encodeParameters([value]));

    expect(table?.numRows).toBe(1);
    expect(String(table?.schema.fields[0]?.type)).toBe(arrow);
    expect(ok(SnowflakeTypes.decodeTableValues(defined(table)))).toStrictEqual([
      [decoded],
    ]);
  });

  it("binds one column per positional parameter in order", () => {
    const table = ok(
      SnowflakeTypes.encodeParameters(Array.from({ length: 11 }, (_, i) => i))
    );

    expect(table?.schema.fields.map((field) => field.name)).toStrictEqual(
      Array.from({ length: 11 }, (_, i) => `p${i + 1}`)
    );
    expect(ok(SnowflakeTypes.decodeTableValues(defined(table)))).toStrictEqual([
      Array.from({ length: 11 }, (_, i) => i),
    ]);
  });

  it("returns undefined for no parameters", () => {
    expect(ok(SnowflakeTypes.encodeParameters([]))).toBeUndefined();
  });

  it("rejects a revoked proxy without throwing or reading its value", () => {
    const { proxy, revoke } = Proxy.revocable({}, {});

    revoke();

    expect(SnowflakeTypes.isTypedParameter(proxy)).toBe(false);
    expect(
      failure(SnowflakeTypes.encodeParameters(["ok", proxy]))
    ).toMatchObject({
      parameterIndex: 1,
      reason: "InvalidParameter",
      valueKind: "object",
    });
  });

  it("rejects a typed parameter accessor without invoking it", () => {
    let reads = 0;

    const parameter = Object.defineProperty(
      SnowflakeTypes.param(new Utf8(), "ok"),
      "value",
      {
        get: () => {
          reads += 1;

          return "hunter2";
        },
      }
    );

    const error = failure(SnowflakeTypes.encodeParameters([parameter]));

    expect(error).toMatchObject({
      parameterIndex: 0,
      reason: "InvalidParameter",
      valueKind: "typed",
    });
    expect(reads).toBe(0);
    expect(JSON.stringify(error)).not.toContain("hunter2");
  });

  it.each([
    ["object", { secret: "hunter2" }],
    ["array", ["hunter2"]],
    ["symbol", Symbol("hunter2")],
    ["function", () => "hunter2"],
  ] as const)(
    "rejects %s parameters without echoing the value",
    (kind, value) => {
      const error = failure(SnowflakeTypes.encodeParameters(["ok", value]));

      expect(error.reason).toBe("UnsupportedParameter");
      expect(error.parameterIndex).toBe(1);
      expect(error.valueKind).toBe(kind);
      expect(`${String(error)} ${JSON.stringify(error)}`).not.toContain(
        "hunter2"
      );
    }
  );

  it("rejects invalid dates", () => {
    const error = failure(
      SnowflakeTypes.encodeParameters([new Date(Number.NaN)])
    );

    expect(error.reason).toBe("InvalidParameter");
    expect(error.parameterIndex).toBe(0);
    expect(error.valueKind).toBe("Date");
  });

  it("rejects typed parameters the Arrow builder cannot encode", () => {
    const error = failure(
      SnowflakeTypes.encodeParameters([
        // @ts-expect-error -- Deliberately mistyped to exercise the Arrow builder failure path.
        SnowflakeTypes.param(new Decimal(2, 10, 128), 1.5),
      ])
    );

    expect(error.reason).toBe("InvalidParameter");
    expect(error.valueKind).toBe("Decimal[10e+2]");
    expect(JSON.stringify(error)).not.toContain("1.5");
  });
});

// Arrow's builders coerce instead of throwing; each of these bound a
// different value than the one given before typed parameters were read back.
const int32Field = new Field("i", new Int32(), true);

const lossyParams: readonly (readonly [
  name: string,
  type: DataType,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Deliberately mistyped bind values.
  value: unknown,
])[] = [
  ["Int32 2**40 (wraps to 0)", new Int32(), 2 ** 40],
  ["Int32 2**31 (wraps negative)", new Int32(), 2 ** 31],
  ["Int32 fraction (truncates)", new Int32(), 1.5],
  ["Int32 NaN", new Int32(), Number.NaN],
  ["Int32 Infinity", new Int32(), Number.POSITIVE_INFINITY],
  ["Int32 numeric text", new Int32(), "12"],
  ["Int32 text", new Int32(), "abc"],
  ["Int32 boolean", new Int32(), true],
  ["Int8 200", new Int8(), 200],
  ["Int8 -129", new Int8(), -129],
  ["Uint8 -1", new Uint8(), -1],
  ["Uint8 256", new Uint8(), 256],
  ["Int16 40000", new Int16(), 40_000],
  ["Uint32 2**32", new Uint32(), 2 ** 32],
  ["Int64 2n**64n (wraps to 0)", new Int64(), 2n ** 64n],
  ["Int64 2n**63n", new Int64(), 2n ** 63n],
  ["Int64 text", new Int64(), "7"],
  ["Uint64 -1n", new Uint64(), -1n],
  ["Float32 1e40 (overflows)", new Float32(), 1e40],
  ["Float16 70000 (overflows)", new Float16(), 70_000],
  ["Float64 text", new Float64(), "1.5"],
  ["Utf8 number", new Utf8(), 5],
  ["Utf8 boolean", new Utf8(), true],
  ["Bool text", new Bool(), "false"],
  ["Bool number", new Bool(), 0],
  ["Binary text", new Binary(), "ab"],
  ["FixedSizeBinary too long", new FixedSizeBinary(2), new Uint8Array(3)],
  ["FixedSizeBinary too short", new FixedSizeBinary(2), new Uint8Array(1)],
  ["DateDay day count (wants epoch ms)", new DateDay(), 19_000],
  ["DateDay time of day dropped", new DateDay(), new Date(86_400_005)],
  ["Timestamp invalid Date", new TimestampMillisecond(), new Date(Number.NaN)],
  [
    "Timestamp ns fraction outside the exact range",
    new TimestampNanosecond(),
    1_700_000_000_000.5,
  ],
  ["Timestamp ns beyond int64", new TimestampNanosecond(), 1e13],
  ["Timestamp s fraction", new TimestampSecond(), 1500],
  ["Timestamp ms fraction", new TimestampMillisecond(), 1.5],
  [
    "List<Timestamp ns> modern odd millisecond (rounds in Arrow)",
    new List(new Field("t", new TimestampNanosecond(), true)),
    [1_700_000_000_001],
  ],
  [
    "Struct<Timestamp us> beyond 2**53 units",
    new Struct([new Field("t", new TimestampMicrosecond(), true)]),
    { t: 1e13 + 1 },
  ],
  ["List<Int32> overflowing item", new List(int32Field), [1, 2 ** 40]],
  ["Struct<Int32> overflowing field", new Struct([int32Field]), { i: 2 ** 40 }],
  [
    "Map (cannot be compared)",
    new Map_(
      new Field(
        "entries",
        new Struct<{ key: Utf8; value: Int32 }>([
          new Field("key", new Utf8(), false),
          new Field("value", new Int32(), true),
        ])
      )
    ),
    [],
  ],
];

const exactParams: readonly (readonly [
  name: string,
  type: DataType,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Bind values of several types.
  value: unknown,
])[] = [
  ["Int32 minimum", new Int32(), -(2 ** 31)],
  ["Int32 -0", new Int32(), -0],
  ["Uint8 255", new Uint8(), 255],
  ["Int64 maximum", new Int64(), 2n ** 63n - 1n],
  ["Uint64 maximum", new Uint64(), 2n ** 64n - 1n],
  ["Float32 rounds 0.1", new Float32(), 0.1],
  ["Float32 NaN", new Float32(), Number.NaN],
  ["Float16 rounds 1.1", new Float16(), 1.1],
  ["Float64 -Infinity", new Float64(), Number.NEGATIVE_INFINITY],
  ["Utf8 timestamp text", new Utf8(), "2024-01-01 00:00:00.123456789"],
  ["Utf8 leading U+FEFF", new Utf8(), "﻿﻿text"],
  ["LargeUtf8 leading U+FEFF", new LargeUtf8(), "﻿text"],
  [
    "List<Timestamp ns> within 2**53 units",
    new List(new Field("t", new TimestampNanosecond(), true)),
    [1.5, null],
  ],
  ["Bool", new Bool(), true],
  ["Binary", new Binary(), new Uint8Array([1, 2])],
  ["FixedSizeBinary", new FixedSizeBinary(2), new Uint8Array([1, 2])],
  ["DateDay midnight", new DateDay(), new Date(86_400_000)],
  ["DateMillisecond", new DateMillisecond(), new Date(86_400_005)],
  ["Timestamp ms", new TimestampMillisecond(), 1_700_000_000_123],
  ["Timestamp Date", new TimestampMillisecond(), new Date(5)],
  ["Time64 ns", new TimeNanosecond(), 5n],
  [
    "Decimal unscaled words",
    new Decimal(2, 10, 128),
    new Uint32Array([150, 0, 0, 0]),
  ],
  ["List<Int32> with null", new List(int32Field), [1, null, -3]],
  ["Struct<Int32>", new Struct([int32Field]), { i: 7 }],
  [
    "Dictionary<Int32, Utf8>",
    new Dictionary(new Utf8(), new Int32()),
    "dictionary value",
  ],
];

describe("SnowflakeTypes typed parameters", () => {
  it.each(lossyParams)(
    "rejects %s without echoing the value",
    (_name, type, value) => {
      const error = failure(
        // SAFETY: deliberately mistyped values, as any cast or `unknown` input could pass.
        SnowflakeTypes.encodeParameters([
          SnowflakeTypes.param(type, value as null),
        ])
      );

      expect(error.reason).toBe("InvalidParameter");
      expect(error.parameterIndex).toBe(0);
      expect(error.valueKind).toBe(String(type));
      expect(error.message).toBe(
        "Snowflake parameter value is invalid for its type"
      );
    }
  );

  it.each(exactParams)("binds %s", (_name, type, value) => {
    const table = ok(
      // SAFETY: values of several types, each valid for its Arrow type.
      SnowflakeTypes.encodeParameters([
        SnowflakeTypes.param(type, value as null),
      ])
    );

    expect(String(table?.schema.fields[0]?.type)).toBe(String(type));
  });

  // Arrow 21 multiplies the millisecond float before converting to bigint
  // (64 ns off here) and reads back through a millisecond float, which hides it.
  it.each([
    [
      "ns, modern epoch, odd millisecond",
      new TimestampNanosecond(),
      1_700_000_000_001,
      1_700_000_000_001_000_000n,
    ],
    [
      "ns from a Date",
      new TimestampNanosecond("UTC"),
      new Date(1_700_000_000_001),
      1_700_000_000_001_000_000n,
    ],
    [
      "ns, negative odd millisecond",
      new TimestampNanosecond(),
      -1_700_000_000_001,
      -1_700_000_000_001_000_000n,
    ],
    ["ns, sub-millisecond", new TimestampNanosecond(), 1.5, 1_500_000n],
    [
      "us, modern epoch",
      new TimestampMicrosecond(),
      1_700_000_000_001,
      1_700_000_000_001_000n,
    ],
    ["us, a microsecond", new TimestampMicrosecond(), 0.001, 1n],
    ["ms", new TimestampMillisecond(), 1_700_000_000_001, 1_700_000_000_001n],
    ["s", new TimestampSecond(), 1_700_000_000_000, 1_700_000_000n],
  ] as const)(
    "stores the exact count of units for a timestamp (%s)",
    (_name, type, value, units) => {
      const table = ok(
        // SAFETY: Arrow's timestamp builder also takes a `Date` (its epoch milliseconds).
        SnowflakeTypes.encodeParameters([
          SnowflakeTypes.param(type, value as number),
        ])
      );

      expect(table?.getChildAt(0)?.data[0]?.values[0]).toBe(units);
    }
  );

  it("names no value when a large integer wraps", () => {
    const error = failure(
      SnowflakeTypes.encodeParameters([
        SnowflakeTypes.param(new Int32(), 2 ** 40),
      ])
    );

    expect(JSON.stringify(error)).not.toContain(String(2 ** 40));
    expect(String(error)).not.toContain(String(2 ** 40));
  });
});
