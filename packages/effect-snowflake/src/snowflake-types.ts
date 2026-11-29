/**
 * Arrow-to-JavaScript type mapping for Snowflake ADBC results, and the Arrow
 * encoding of `effect/sql` bind parameters.
 *
 * Every default is lossless. Results never pass through millisecond floats or
 * float decimals:
 *
 * | Arrow type (Snowflake source)                         | Default JavaScript value                                   | Hook        |
 * | ----------------------------------------------------- | ---------------------------------------------------------- | ----------- |
 * | Null                                                  | `null`                                                     |             |
 * | Bool (BOOLEAN)                                        | `boolean`                                                  |             |
 * | Int8/16/32, Uint8/16/32                               | `number`                                                   |             |
 * | Int64, Uint64 (NUMBER(p,0), high precision disabled)  | `number` when `Number.isSafeInteger`, else decimal `string` | `int64`     |
 * | Float16/32/64 (FLOAT; NUMBER(p,s>0) w/o high precision) | `number`                                                 |             |
 * | Decimal128/256 (NUMBER, the driver default)           | exact decimal `string`, scale digits kept (`"1.50"`)       | `decimal`   |
 * | Utf8, LargeUtf8, Utf8View (VARCHAR, VARIANT, OBJECT, ARRAY, GEOGRAPHY GeoJSON) | `string` (JSON stays text)   |             |
 * | Binary, LargeBinary, BinaryView (BINARY, geo WKB)     | `Uint8Array` copy                                          |             |
 * | FixedSizeBinary                                       | `Uint8Array` copy                                          |             |
 * | FixedSizeBinary(16) with `arrow.uuid` metadata (UUID) | lowercase `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` string    |             |
 * | Date32/Date64 (DATE)                                  | `"YYYY-MM-DD"`                                             | `date`      |
 * | Time32/Time64 (TIME)                                  | `"HH:MM:SS[.fff…]"`                                        | `time`      |
 * | Timestamp without timezone (TIMESTAMP_NTZ)            | `"YYYY-MM-DDTHH:MM:SS[.fff…]"`                             | `timestamp` |
 * | Timestamp with timezone (TIMESTAMP_LTZ, TIMESTAMP_TZ) | `"YYYY-MM-DDTHH:MM:SS[.fff…]Z"` (the UTC instant)          | `timestamp` |
 * | Duration                                              | `bigint` count of the type's unit                          |             |
 * | Dictionary                                            | the decoded dictionary value                               |             |
 * | Struct                                                | plain object, fields decoded recursively                   |             |
 * | List, LargeList, FixedSizeList                        | array, items decoded recursively                           |             |
 * | Map                                                   | array of `[key, value]` entries in Arrow order             |             |
 *
 * Fractional seconds always carry exactly the digits of the Arrow unit (0, 3,
 * 6, or 9) and are never trimmed, so equal-typed values have equal widths.
 * Years outside 0000–9999 use the signed six-digit ISO form (`+010000`).
 * A null slot of any type decodes to `null`. Interval and Union columns are
 * rejected with `UnsupportedArrowType`.
 *
 * Duplicate column names: the last column with a name wins in row objects, as
 * with plain object assignment in the Effect drivers. Value rows keep every
 * column by position. Struct fields follow the same rule.
 *
 * Parameters bind as one-row Arrow tables, one column per positional `?`.
 * See {@link parameterMapping}.
 *
 * @since 0.4.0
 */
import {
  Binary,
  BinaryView,
  Bool,
  DataType,
  DateUnit,
  Field,
  Float64,
  Int64,
  makeData,
  makeVector,
  Precision,
  Table,
  TimestampMillisecond,
  TimeUnit,
  util,
  Utf8,
  Vector,
  vectorFromArray,
} from "apache-arrow";
import type {
  Data,
  RecordBatch,
  Schema as ArrowSchema,
  Timestamp,
} from "apache-arrow";
import { Option, Predicate, Result, Schema } from "effect";

import { bindNumberAsText } from "./internal/number-bind.ts";

/**
 * A decoded cell. Hooks in {@link DecodeOptions} may also return `Date`.
 * @since 0.4.0
 */
export type Value =
  | null
  | boolean
  | number
  | bigint
  | string
  | Date
  | Uint8Array
  | readonly Value[]
  | { readonly [field: string]: Value };

/**
 * A decoded result row keyed by column name.
 * @since 0.4.0
 */
export type Row = Record<string, Value>;

/**
 * Per-kind decoding overrides. Each hook receives the lossless raw value and
 * replaces the default for every column (and nested field) of that kind.
 * @since 0.4.0
 */
export interface DecodeOptions {
  /** Decimal128/256: the unscaled two's-complement integer and the type's scale. */
  readonly decimal?: (unscaled: bigint, scale: number) => Value;
  /** Int64/Uint64. */
  readonly int64?: (value: bigint) => Value;
  /** Timestamps as epoch nanoseconds, with the Arrow timezone or `null` for NTZ. */
  readonly timestamp?: (
    epochNanoseconds: bigint,
    timezone: string | null
  ) => Value;
  /** Date32/Date64 as days since 1970-01-01. */
  readonly date?: (epochDays: number) => Value;
  /** Time32/Time64 as nanoseconds since midnight. */
  readonly time?: (nanosecondOfDay: bigint) => Value;
}

/**
 * Pure mapping failure. Carries positions and Arrow type names only, never
 * cell values or bind values, so a caller can wrap it into a sanitized
 * `SqlError` (operation `statement.bind` for parameter failures).
 * @since 0.4.0
 */
// oxlint-disable-next-line unicorn/throw-new-error -- Schema.TaggedError is a class factory.
export class SnowflakeTypesError extends Schema.TaggedError<
  SnowflakeTypesError,
  { readonly brand: unique symbol }
>()("SnowflakeTypesError", {
  arrowType: Schema.optionalKey(Schema.String),
  columnIndex: Schema.optionalKey(Schema.Int),
  message: Schema.String,
  parameterIndex: Schema.optionalKey(Schema.Int),
  reason: Schema.Literals([
    "InvalidArrowData",
    "InvalidParameter",
    "UnsupportedArrowType",
    "UnsupportedParameter",
  ]),
  valueKind: Schema.optionalKey(Schema.String),
}) {}

/**
 * One row of the documented result mapping.
 * @since 0.4.0
 */
export interface ResultMappingEntry {
  readonly arrow: string;
  readonly snowflake: string;
  readonly value: string;
  readonly hook?: keyof DecodeOptions;
}

/**
 * The default result mapping as data, mirroring the module documentation.
 * @since 0.4.0
 */
export const resultMapping: readonly ResultMappingEntry[] = [
  { arrow: "Null", snowflake: "untyped NULL", value: "null" },
  { arrow: "Bool", snowflake: "BOOLEAN", value: "boolean" },
  { arrow: "Int8/16/32, Uint8/16/32", snowflake: "-", value: "number" },
  {
    arrow: "Int64, Uint64",
    hook: "int64",
    snowflake: "NUMBER(p,0) with use_high_precision=false",
    value: "number when safe, else decimal string",
  },
  {
    arrow: "Float16/32/64",
    snowflake: "FLOAT; NUMBER(p,s>0) with use_high_precision=false",
    value: "number",
  },
  {
    arrow: "Decimal128, Decimal256",
    hook: "decimal",
    snowflake: "NUMBER (default use_high_precision=true)",
    value: "exact decimal string with the type's scale",
  },
  {
    arrow: "Utf8, LargeUtf8, Utf8View",
    snowflake: "VARCHAR, VARIANT, OBJECT, ARRAY, GEOGRAPHY/GEOMETRY (GeoJSON)",
    value: "string",
  },
  {
    arrow: "Binary, LargeBinary, BinaryView, FixedSizeBinary",
    snowflake: "BINARY, GEOGRAPHY/GEOMETRY (WKB output format)",
    value: "Uint8Array (copy)",
  },
  {
    arrow: "FixedSizeBinary(16) + arrow.uuid",
    snowflake: "UUID",
    value: "lowercase hyphenated string",
  },
  {
    arrow: "Date32, Date64",
    hook: "date",
    snowflake: "DATE",
    value: "YYYY-MM-DD",
  },
  {
    arrow: "Time32, Time64",
    hook: "time",
    snowflake: "TIME",
    value: "HH:MM:SS with the unit's fraction digits",
  },
  {
    arrow: "Timestamp (no timezone)",
    hook: "timestamp",
    snowflake: "TIMESTAMP_NTZ",
    value: "YYYY-MM-DDTHH:MM:SS with the unit's fraction digits",
  },
  {
    arrow: "Timestamp (timezone)",
    hook: "timestamp",
    snowflake: "TIMESTAMP_LTZ, TIMESTAMP_TZ",
    value: "UTC instant, YYYY-MM-DDTHH:MM:SS…Z",
  },
  { arrow: "Duration", snowflake: "-", value: "bigint in the type's unit" },
  { arrow: "Dictionary", snowflake: "-", value: "decoded dictionary value" },
  { arrow: "Struct", snowflake: "-", value: "plain object" },
  { arrow: "List, LargeList, FixedSizeList", snowflake: "-", value: "array" },
  { arrow: "Map", snowflake: "-", value: "array of [key, value]" },
];

/**
 * One row of the documented bind mapping.
 * @since 0.4.0
 */
export interface ParameterMappingEntry {
  readonly javascript: string;
  readonly arrow: string;
}

/**
 * How {@link encodeParameters} binds each JavaScript value.
 * @since 0.4.0
 */
export const parameterMapping: readonly ParameterMappingEntry[] = [
  { arrow: "Utf8 string", javascript: "string" },
  { arrow: "Int64", javascript: "number (integer within signed 64-bit range)" },
  {
    arrow: "Utf8 numeric text",
    javascript: "number (fractional or finite integer outside int64)",
  },
  { arrow: "Float64", javascript: "number (NaN, ±Infinity, -0)" },
  { arrow: "Int64", javascript: "bigint within the signed 64-bit range" },
  { arrow: "Utf8 decimal text", javascript: "bigint outside the 64-bit range" },
  { arrow: "Bool", javascript: "boolean" },
  { arrow: "Timestamp<MILLISECOND, UTC>", javascript: "Date (valid)" },
  { arrow: "Utf8 null", javascript: "null, undefined" },
  { arrow: "Binary", javascript: "Uint8Array, Int8Array (bytes copied)" },
  { arrow: "the given type", javascript: "param(type, value)" },
];

const TypedParameterTypeId =
  "~@rc312/effect-snowflake/SnowflakeTypes/TypedParameter";

/**
 * An explicitly typed bind value, built with {@link param}.
 * @since 0.4.0
 */
export interface TypedParameter<T extends DataType = DataType> {
  readonly [TypedParameterTypeId]: typeof TypedParameterTypeId;
  readonly type: T;
  readonly value: T["TValue"] | null;
}

/**
 * Bind one value with an explicit Arrow type instead of the default mapping,
 * for example `param(new Utf8(), "2024-01-01 00:00:00.123456789")`.
 * The value is built with Arrow's builder for `type` when parameters are
 * encoded, then read back: Arrow's builders wrap out-of-range integers,
 * truncate fractions, parse strings into numbers, stringify numbers and pad
 * fixed-size binary instead of failing, so a value that does not read back
 * as itself fails with `InvalidParameter` (no value in the error). Give
 * integers in the type's range (`bigint` for 64-bit), numbers (not strings)
 * for numeric types, strings for text, booleans for `Bool`, `Uint8Array` of
 * the exact width for binary, and epoch milliseconds or a `Date` for dates and
 * timestamps (a `DateDay` value must be midnight UTC). A top-level timestamp
 * is stored as the exact count of its unit (Arrow's builder multiplies a
 * millisecond float and can be off by tens of nanoseconds): whole
 * milliseconds always convert, seconds need whole seconds, and a fraction of
 * a millisecond is accepted only below 2^53 units. Inside lists and structs,
 * microsecond and nanosecond timestamps are accepted only below 2^53 units.
 * Half and single precision floats may round but not overflow. Lists and
 * structs are checked item by item; `Map` and `Union` values cannot be
 * checked and are rejected.
 * @since 0.4.0
 */
export const param = <T extends DataType>(
  type: T,
  value: T["TValue"] | null
): TypedParameter<T> => ({
  [TypedParameterTypeId]: TypedParameterTypeId,
  type,
  value,
});

const ownParameterField = (
  // oxlint-disable-next-line anti-slop/no-object-parameters -- Reads from an untrusted bind object without invoking getters.
  input: object,
  key: string
) => {
  const descriptor = Object.getOwnPropertyDescriptor(input, key);

  return descriptor !== undefined && Object.hasOwn(descriptor, "value")
    ? descriptor
    : undefined;
};

const readParameterBrand = Option.liftThrowable(
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Narrows an untrusted value before reading its brand.
  (input: unknown) =>
    Predicate.isObject(input) &&
    ownParameterField(input, TypedParameterTypeId)?.value ===
      TypedParameterTypeId
);

/**
 * @since 0.4.0
 */
export const isTypedParameter = (input: unknown): input is TypedParameter =>
  Option.getOrElse(readParameterBrand(input), () => false);

type Reader = (index: number) => Value;

/** Planned once per column from its type; called once per chunk. */
type ColumnDecoder = (data: Data) => Result.Result<Reader, SnowflakeTypesError>;

const invalidData = () =>
  new SnowflakeTypesError({
    message: "Arrow data does not match its type",
    reason: "InvalidArrowData",
  });

const childAt = (data: Data, index: number) =>
  Result.fromNullishOr(data.children[index], invalidData);

const fieldAt = (fields: readonly Field[], index: number) =>
  Result.fromNullishOr(fields[index], invalidData);

const BIT_MASKS = [1, 2, 4, 8, 16, 32, 64, 128];

/** Reads bit `bit` of an LSB-first Arrow bitmap without bitwise operators. */
const isBitSet = (bitmap: Uint8Array, bit: number): boolean =>
  Math.floor((bitmap[Math.floor(bit / 8)] ?? 0) / (BIT_MASKS[bit % 8] ?? 1)) %
    2 ===
  1;

/** Wraps a reader with the chunk's validity bitmap only when it has nulls. */
const nullReader = (data: Data, read: Reader): Reader => {
  const bitmap: Uint8Array | undefined = data.nullBitmap;

  if (data.nullCount === 0 || bitmap === undefined || bitmap.length === 0) {
    return read;
  }

  const { offset } = data;

  return (index) => (isBitSet(bitmap, offset + index) ? read(index) : null);
};

const withNullsResult =
  (plan: ColumnDecoder): ColumnDecoder =>
  (data) =>
    Result.map(plan(data), (read) => nullReader(data, read));

const withNulls =
  (plan: (data: Data) => Reader): ColumnDecoder =>
  (data) =>
    Result.succeed(nullReader(data, plan(data)));

const setField = (target: Row, name: string, value: Value) => {
  if (name === "__proto__") {
    Object.defineProperty(target, name, {
      configurable: true,
      enumerable: true,
      value,
      writable: true,
    });
  } else {
    target[name] = value;
  }
};

const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

const int64Value = (value: bigint): Value =>
  value >= MIN_SAFE && value <= MAX_SAFE ? Number(value) : value.toString();

/**
 * Places the decimal point `scale` digits from the right of `unscaled`,
 * keeping every scale digit. Negative scales append zeros. No float math.
 * @since 0.4.0
 */
export const formatDecimal = (unscaled: bigint, scale: number): string => {
  if (scale <= 0) {
    return scale === 0 || unscaled === 0n
      ? unscaled.toString()
      : `${unscaled.toString()}${"0".repeat(-scale)}`;
  }

  const negative = unscaled < 0n;
  const digits = (negative ? -unscaled : unscaled).toString();
  const padded = digits.padStart(scale + 1, "0");
  const point = padded.length - scale;

  return `${negative ? "-" : ""}${padded.slice(0, point)}.${padded.slice(point)}`;
};

const pad = (value: number, width: number) =>
  value.toString().padStart(width, "0");

/** Proleptic Gregorian date for a day count (Howard Hinnant's `civil_from_days`). */
const formatDays = (epochDays: number): string => {
  const shifted = epochDays + 719_468;
  const era = Math.floor(shifted / 146_097);
  const dayOfEra = shifted - era * 146_097;

  const yearOfEra = Math.floor(
    (dayOfEra -
      Math.floor(dayOfEra / 1460) +
      Math.floor(dayOfEra / 36_524) -
      Math.floor(dayOfEra / 146_096)) /
      365
  );

  const dayOfYear =
    dayOfEra -
    (365 * yearOfEra + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100));

  const shiftedMonth = Math.floor((5 * dayOfYear + 2) / 153);
  const day = dayOfYear - Math.floor((153 * shiftedMonth + 2) / 5) + 1;
  const month = shiftedMonth < 10 ? shiftedMonth + 3 : shiftedMonth - 9;
  const year = yearOfEra + era * 400 + (month <= 2 ? 1 : 0);

  const yearText =
    year >= 0 && year <= 9999
      ? pad(year, 4)
      : `${year < 0 ? "-" : "+"}${pad(Math.abs(year), 6)}`;

  return `${yearText}-${pad(month, 2)}-${pad(day, 2)}`;
};

const unitsPerSecond = (unit: TimeUnit): number => 1000 ** unit;

const formatFraction = (fraction: number, unit: TimeUnit) =>
  unit === TimeUnit.SECOND ? "" : `.${pad(fraction, 3 * unit)}`;

/** `HH:MM:SS` plus the unit's fraction digits from a count of units. */
const formatClock = (units: number, unit: TimeUnit): string => {
  const perSecond = unitsPerSecond(unit);
  const seconds = Math.floor(units / perSecond);

  return `${pad(Math.floor(seconds / 3600), 2)}:${pad(Math.floor(seconds / 60) % 60, 2)}:${pad(seconds % 60, 2)}${formatFraction(units - seconds * perSecond, unit)}`;
};

const formatTimestamp = (
  value: bigint,
  unit: TimeUnit,
  utc: boolean
): string => {
  const perSecond = BigInt(unitsPerSecond(unit));
  const remainder = value % perSecond;
  const fraction = remainder < 0n ? remainder + perSecond : remainder;
  const seconds = Number((value - fraction) / perSecond);
  const days = Math.floor(seconds / 86_400);

  return `${formatDays(days)}T${formatClock(seconds - days * 86_400, TimeUnit.SECOND)}${formatFraction(Number(fraction), unit)}${utc ? "Z" : ""}`;
};

// Cells are length-delimited, so a leading U+FEFF is data, not a byte order
// mark (Arrow's own getters strip it).
const textDecoder = new TextDecoder("utf-8", { ignoreBOM: true });

const formatUuid = (bytes: Uint8Array): string => {
  let hex = "";

  for (const byte of bytes) {
    hex += byte.toString(16).padStart(2, "0");
  }

  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
};

const LIMB = 2n ** 64n;
const WORD = 2n ** 32n;

/** Unscaled decimal reader over 64-bit limbs; copies only a misaligned buffer. */
const decimalReader = (data: Data): ((index: number) => bigint) => {
  const words: Uint32Array = data.values;
  const { stride } = data;

  if (stride % 2 === 1) {
    return (index) => {
      let result = 0n;

      for (let word = stride - 1; word >= 0; word -= 1) {
        result = result * WORD + BigInt(words[index * stride + word] ?? 0);
      }

      return BigInt.asIntN(32 * stride, result);
    };
  }

  const count = data.length * stride;

  const limbs =
    words.byteOffset % 8 === 0
      ? new BigUint64Array(words.buffer, words.byteOffset, count / 2)
      : new BigUint64Array(words.slice(0, count).buffer);

  const width = stride / 2;

  return (index) => {
    let result = 0n;

    for (let limb = width - 1; limb >= 0; limb -= 1) {
      result = result * LIMB + (limbs[index * width + limb] ?? 0n);
    }

    return BigInt.asIntN(64 * width, result);
  };
};

const offsetBounds = (data: Data) => {
  const offsets: Int32Array | BigInt64Array = data.valueOffsets;

  return (index: number) =>
    [Number(offsets[index] ?? 0), Number(offsets[index + 1] ?? 0)] as const;
};

const bytesReader = (data: Data) => {
  const bytes: Uint8Array = data.values;
  const range = offsetBounds(data);

  return (index: number) => {
    const [start, end] = range(index);

    return bytes.subarray(start, end);
  };
};

const decodeVector = (vector: Vector, decoder: ColumnDecoder) =>
  Result.gen(function* decodeChunks() {
    const values: Value[] = [];

    for (const chunk of vector.data) {
      const read = yield* decoder(chunk);

      for (let index = 0; index < chunk.length; index += 1) {
        values.push(read(index));
      }
    }

    return values;
  });

const viaArrowGet = withNulls((data) => {
  const vector = makeVector(data);

  return (index) => vector.get(index);
});

const planNumber = (
  type: DataType,
  options: DecodeOptions
): ColumnDecoder | undefined => {
  if (DataType.isInt(type) && type.bitWidth === 64) {
    const hook = options.int64 ?? int64Value;

    return withNulls((data) => {
      const values: BigInt64Array | BigUint64Array = data.values;

      return (index) => hook(values[index] ?? 0n);
    });
  }

  if (
    DataType.isInt(type) ||
    (DataType.isFloat(type) && type.precision !== Precision.HALF)
  ) {
    return withNulls((data) => {
      const values: Int32Array | Float64Array = data.values;

      return (index) => values[index] ?? 0;
    });
  }

  if (DataType.isFloat(type)) {
    return viaArrowGet;
  }

  if (DataType.isDecimal(type)) {
    const { scale } = type;
    const hook = options.decimal ?? formatDecimal;

    return withNulls((data) => {
      const read = decimalReader(data);

      return (index) => hook(read(index), scale);
    });
  }
};

const planBytes = (field: Field): ColumnDecoder | undefined => {
  const { type } = field;

  if (DataType.isUtf8(type) || DataType.isLargeUtf8(type)) {
    return withNulls((data) => {
      const read = bytesReader(data);

      return (index) => textDecoder.decode(read(index));
    });
  }

  if (DataType.isBinary(type) || DataType.isLargeBinary(type)) {
    return withNulls((data) => {
      const read = bytesReader(data);

      return (index) => new Uint8Array(read(index));
    });
  }

  // Read as BinaryView (same layout), so the bytes go through `textDecoder`.
  if (DataType.isUtf8View(type)) {
    return withNulls((data) => {
      const vector = makeVector(data.clone(new BinaryView()));

      return (index) => textDecoder.decode(vector.get(index) ?? undefined);
    });
  }

  if (DataType.isBinaryView(type)) {
    return withNulls((data) => {
      const vector = makeVector(data);

      return (index) => Uint8Array.from(vector.get(index));
    });
  }

  if (DataType.isFixedSizeBinary(type)) {
    const width = type.byteWidth;

    const uuid =
      width === 16 &&
      field.metadata.get("ARROW:extension:name") === "arrow.uuid";

    return withNulls((data) => {
      const bytes: Uint8Array = data.values;

      return uuid
        ? (index) =>
            formatUuid(bytes.subarray(index * width, (index + 1) * width))
        : (index) => bytes.slice(index * width, (index + 1) * width);
    });
  }
};

const planTemporal = (
  type: DataType,
  options: DecodeOptions
): ColumnDecoder | undefined => {
  if (DataType.isDate(type)) {
    const hook = options.date ?? formatDays;
    const millisecond = type.unit === DateUnit.MILLISECOND;

    return withNulls((data) => {
      const values: Int32Array | BigInt64Array = data.values;

      return millisecond
        ? (index) => hook(Math.floor(Number(values[index] ?? 0) / 86_400_000))
        : (index) => hook(Number(values[index] ?? 0));
    });
  }

  if (DataType.isTime(type)) {
    const { unit } = type;
    const hook = options.time;
    const toNanoseconds = BigInt(1000 ** (TimeUnit.NANOSECOND - unit));

    return withNulls((data) => {
      const values: Int32Array | BigInt64Array = data.values;

      return hook === undefined
        ? (index) => formatClock(Number(values[index] ?? 0), unit)
        : (index) => hook(BigInt(values[index] ?? 0) * toNanoseconds);
    });
  }

  if (DataType.isTimestamp(type)) {
    const { unit } = type;

    const timezone =
      type.timezone === undefined || type.timezone === ""
        ? null
        : type.timezone;

    const hook = options.timestamp;
    const toNanoseconds = BigInt(1000 ** (TimeUnit.NANOSECOND - unit));

    return withNulls((data) => {
      const values: BigInt64Array = data.values;

      return hook === undefined
        ? (index) =>
            formatTimestamp(values[index] ?? 0n, unit, timezone !== null)
        : (index) => hook((values[index] ?? 0n) * toNanoseconds, timezone);
    });
  }

  if (DataType.isDuration(type)) {
    return withNulls((data) => {
      const values: BigInt64Array = data.values;

      return (index) => values[index] ?? 0n;
    });
  }
};

const planList = (
  child: ColumnDecoder,
  bounds: (data: Data) => (index: number) => readonly [number, number]
): ColumnDecoder =>
  withNullsResult((data) =>
    Result.gen(function* readList() {
      const read = yield* Result.flatMap(childAt(data, 0), child);
      const range = bounds(data);

      return (index: number) => {
        const [start, end] = range(index);
        const items: Value[] = [];

        for (let item = start; item < end; item += 1) {
          items.push(read(item));
        }

        return items;
      };
    })
  );

const planDictionary = (decodeValue: ColumnDecoder): ColumnDecoder => {
  let cachedDictionary: Vector | undefined;
  let cachedValues: Value[] = [];

  return withNullsResult((data) =>
    Result.gen(function* readDictionary() {
      const dictionary: Vector | undefined = data.dictionary;

      if (dictionary === undefined) {
        return yield* Result.fail(invalidData());
      }

      if (dictionary !== cachedDictionary) {
        cachedValues = yield* decodeVector(dictionary, decodeValue);
        cachedDictionary = dictionary;
      }

      const values = cachedValues;
      const indices: Int32Array | BigInt64Array = data.values;

      return (index: number) => values[Number(indices[index] ?? 0)] ?? null;
    })
  );
};

const planStruct = (
  fields: readonly Field[],
  decoders: readonly ColumnDecoder[]
): ColumnDecoder => {
  const names = fields.map((child) => child.name);

  return withNullsResult((data) =>
    Result.gen(function* readStruct() {
      const readers: Reader[] = [];

      for (const [index, decode] of decoders.entries()) {
        readers.push(yield* Result.flatMap(childAt(data, index), decode));
      }

      return (index: number) => {
        const value: Row = {};

        let column = 0;

        for (const read of readers) {
          setField(value, names[column] ?? "", read(index));
          column += 1;
        }

        return value;
      };
    })
  );
};

const planMap = (entries: Field, plan: PlanField) =>
  Result.gen(function* planEntries() {
    const entryFields: readonly Field[] = entries.type.children;
    const decodeKey = yield* Result.flatMap(fieldAt(entryFields, 0), plan);
    const decodeValue = yield* Result.flatMap(fieldAt(entryFields, 1), plan);

    return withNullsResult((data) =>
      Result.gen(function* readMap() {
        const entryData = yield* childAt(data, 0);

        const readKey = yield* Result.flatMap(childAt(entryData, 0), decodeKey);

        const readValue = yield* Result.flatMap(
          childAt(entryData, 1),
          decodeValue
        );

        const range = offsetBounds(data);

        return (index: number) => {
          const [start, end] = range(index);
          const pairs: Value[] = [];

          for (let entry = start; entry < end; entry += 1) {
            pairs.push([readKey(entry), readValue(entry)]);
          }

          return pairs;
        };
      })
    );
  });

type PlanField = (
  field: Field
) => Result.Result<ColumnDecoder, SnowflakeTypesError>;

const planNested = (
  type: DataType,
  plan: PlanField
): ReturnType<PlanField> | undefined => {
  if (DataType.isDictionary(type)) {
    return Result.map(
      plan(new Field("", type.dictionary, true)),
      planDictionary
    );
  }

  if (DataType.isStruct(type)) {
    return Result.gen(function* planFields() {
      const decoders: ColumnDecoder[] = [];

      for (const field of type.children) {
        decoders.push(yield* plan(field));
      }

      return planStruct(type.children, decoders);
    });
  }

  if (DataType.isList(type) || DataType.isLargeList(type)) {
    return Result.map(
      Result.flatMap(fieldAt(type.children, 0), plan),
      (child) => planList(child, offsetBounds)
    );
  }

  if (DataType.isFixedSizeList(type)) {
    const size = type.listSize;

    return Result.map(
      Result.flatMap(fieldAt(type.children, 0), plan),
      (child) =>
        planList(
          child,
          () => (index) => [index * size, (index + 1) * size] as const
        )
    );
  }

  if (DataType.isMap(type)) {
    return Result.flatMap(fieldAt(type.children, 0), (entries) =>
      planMap(entries, plan)
    );
  }

  return undefined;
};

/** Builds the decoder for one field; nested types recurse once, at planning time. */
const planField = (
  field: Field,
  options: DecodeOptions,
  columnIndex: number
): ReturnType<PlanField> => {
  const { type } = field;

  if (DataType.isNull(type)) {
    return Result.succeed(() => Result.succeed(() => null));
  }

  if (DataType.isBool(type)) {
    return Result.succeed(
      withNulls((data) => {
        const bits: Uint8Array = data.values;
        const { offset } = data;

        return (index) => isBitSet(bits, offset + index);
      })
    );
  }

  const planned =
    planNumber(type, options) ??
    planBytes(field) ??
    planTemporal(type, options);

  if (planned !== undefined) {
    return Result.succeed(planned);
  }

  return (
    planNested(type, (child) => planField(child, options, columnIndex)) ??
    Result.fail(
      new SnowflakeTypesError({
        arrowType: String(type),
        columnIndex,
        message: "Arrow type is not supported",
        reason: "UnsupportedArrowType",
      })
    )
  );
};

/**
 * Decoders for one result schema. Plan once per schema, then decode every
 * batch with it; streams should reuse one decoder across batches.
 * @since 0.4.0
 */
export interface RowDecoder {
  /** Column names in schema order, including duplicates. */
  readonly columns: readonly string[];
  /** Rows as objects keyed by column name. */
  readonly rows: (
    batch: RecordBatch
  ) => Result.Result<Row[], SnowflakeTypesError>;
  /** Rows as arrays in column order. */
  readonly values: (
    batch: RecordBatch
  ) => Result.Result<Value[][], SnowflakeTypesError>;
}

/**
 * Plan decoders for every column of `schema`. Fails with
 * `UnsupportedArrowType` and its `columnIndex` for Interval, Union, and other
 * types outside the mapping table.
 * @since 0.4.0
 */
export const makeDecoder = (
  schema: ArrowSchema,
  options: DecodeOptions = {}
): Result.Result<RowDecoder, SnowflakeTypesError> =>
  Result.gen(function* planColumns() {
    const columns = schema.fields.map((field) => field.name);
    const decoders: ColumnDecoder[] = [];

    for (const [columnIndex, field] of schema.fields.entries()) {
      decoders.push(yield* planField(field, options, columnIndex));
    }

    // Arrow JS merges same-named fields when it builds a batch (also when
    // reading IPC), so a duplicate column's schema type can disagree with its
    // data. Trust the child data's own type then.
    const readerFor = (batch: RecordBatch, index: number) =>
      Result.gen(function* readColumn() {
        const data = yield* childAt(batch.data, index);
        const field = yield* fieldAt(schema.fields, index);

        const decode =
          data.type === field.type || util.compareTypes(data.type, field.type)
            ? yield* Result.fromNullishOr(decoders[index], invalidData)
            : yield* planField(
                new Field(field.name, data.type, true, field.metadata),
                options,
                index
              );

        return yield* decode(data);
      });

    const fill = <A>(
      batch: RecordBatch,
      make: () => A,
      set: (target: A, column: number, value: Value) => void
    ) =>
      Result.gen(function* fillRows() {
        const rows: A[] = [];
        const readers: Reader[] = [];

        for (let row = 0; row < batch.numRows; row += 1) {
          rows.push(make());
        }

        for (let column = 0; column < columns.length; column += 1) {
          readers.push(yield* readerFor(batch, column));
        }

        for (const [column, read] of readers.entries()) {
          let row = 0;

          for (const target of rows) {
            set(target, column, read(row));
            row += 1;
          }
        }

        return rows;
      });

    return {
      columns,
      rows: (batch) =>
        fill<Row>(
          batch,
          () => ({}),
          (target, column, value) => {
            setField(target, columns[column] ?? "", value);
          }
        ),
      values: (batch) =>
        fill<Value[]>(
          batch,
          () => [],
          (target, column, value) => {
            target[column] = value;
          }
        ),
    } satisfies RowDecoder;
  });

const decodeAll = <A>(
  table: Table,
  options: DecodeOptions | undefined,
  decode: (
    decoder: RowDecoder,
    batch: RecordBatch
  ) => Result.Result<A[], SnowflakeTypesError>
): Result.Result<readonly A[], SnowflakeTypesError> =>
  Result.gen(function* decodeBatches() {
    const decoder = yield* makeDecoder(table.schema, options);
    const out: A[] = [];

    for (const batch of table.batches) {
      for (const row of yield* decode(decoder, batch)) {
        out.push(row);
      }
    }

    return out;
  });

/**
 * Decode every record batch of `table` into row objects. An empty table
 * decodes to `[]`.
 * @since 0.4.0
 */
export const decodeTable = (
  table: Table,
  options?: DecodeOptions
): Result.Result<readonly Row[], SnowflakeTypesError> =>
  decodeAll(table, options, (decoder, batch) => decoder.rows(batch));

/**
 * Decode every record batch of `table` into value arrays in column order.
 * @since 0.4.0
 */
export const decodeTableValues = (
  table: Table,
  options?: DecodeOptions
): Result.Result<readonly (readonly Value[])[], SnowflakeTypesError> =>
  decodeAll(table, options, (decoder, batch) => decoder.values(batch));

/**
 * Decode one record batch into row objects. Streams should prefer one
 * {@link makeDecoder} per schema.
 * @since 0.4.0
 */
export const decodeBatch = (
  batch: RecordBatch,
  options?: DecodeOptions
): Result.Result<readonly Row[], SnowflakeTypesError> =>
  Result.flatMap(makeDecoder(batch.schema, options), (decoder) =>
    decoder.rows(batch)
  );

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

const parameterError = (
  parameterIndex: number,
  reason: "InvalidParameter" | "UnsupportedParameter",
  valueKind: string
) =>
  new SnowflakeTypesError({
    message:
      reason === "InvalidParameter"
        ? "Snowflake parameter value is invalid for its type"
        : "Snowflake parameter type is not supported",
    parameterIndex,
    reason,
    valueKind,
  });

/** Coarse kind of an unsupported value, for diagnostics without the value. */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Names the kind of an already rejected bind value; never echoes it.
const kindOf = (value: unknown): string => {
  if (Predicate.isSymbol(value)) {
    return "symbol";
  }

  if (Predicate.isFunction(value)) {
    return "function";
  }

  return Array.isArray(value) ? "array" : "object";
};

const encodeNumber = (value: number) => {
  if (bindNumberAsText(value)) {
    const text = Number.isInteger(value)
      ? BigInt(value).toString()
      : String(value);

    return vectorFromArray([text], new Utf8());
  }

  return Number.isInteger(value) && !Object.is(value, -0)
    ? vectorFromArray([BigInt(value)], new Int64())
    : vectorFromArray([value], new Float64());
};

const encodeBigInt = (value: bigint) =>
  value >= INT64_MIN && value <= INT64_MAX
    ? vectorFromArray([value], new Int64())
    : vectorFromArray([value.toString()], new Utf8());

const encodeDate = (value: Date, index: number) => {
  const time = Date.prototype.getTime.call(value);

  return Number.isNaN(time)
    ? Result.fail(parameterError(index, "InvalidParameter", "Date"))
    : Result.succeed(vectorFromArray([time], new TimestampMillisecond("UTC")));
};

// Largest relative rounding error accepted per float precision: half and
// single precision round (that is what they are for) but must not overflow,
// underflow to zero, or wrap.
const floatTolerance: Readonly<Record<Precision, number>> = {
  [Precision.HALF]: 2 ** -10,
  [Precision.SINGLE]: 2 ** -23,
  [Precision.DOUBLE]: 0,
};

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compares a bind value with what Arrow built; never echoes either.
const sameFloat = (precision: Precision, input: unknown, output: unknown) => {
  if (!(Predicate.isNumber(input) && Predicate.isNumber(output))) {
    return false;
  }

  if (
    Object.is(input, output) ||
    (Number.isNaN(input) && Number.isNaN(output))
  ) {
    return true;
  }

  return (
    Number.isFinite(input) &&
    Number.isFinite(output) &&
    Math.abs(output - input) <= Math.abs(input) * floatTolerance[precision]
  );
};

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compares a bind value with what Arrow built; never echoes either.
const sameBytes = (input: unknown, output: unknown) => {
  if (!(ArrayBuffer.isView(input) && ArrayBuffer.isView(output))) {
    return false;
  }

  const left = new Uint8Array(input.buffer, input.byteOffset, input.byteLength);

  const right = new Uint8Array(
    output.buffer,
    output.byteOffset,
    output.byteLength
  );

  return (
    left.length === right.length &&
    left.every((byte, index) => byte === right[index])
  );
};

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compares a bind value with what Arrow built; never echoes either.
const sameInteger = (input: unknown, output: unknown) => {
  if (Predicate.isNumber(input)) {
    return Predicate.isBigInt(output)
      ? Number.isSafeInteger(input) && BigInt(input) === output
      : output === input;
  }

  if (Predicate.isBigInt(input)) {
    return Predicate.isNumber(output)
      ? Number.isSafeInteger(output) && BigInt(output) === input
      : output === input;
  }

  return false;
};

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compares a bind value with what Arrow built; never echoes either.
type ReadsBack = (type: DataType, input: unknown, output: unknown) => boolean;

const readsBackList = (
  item: DataType,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- A typed bind value as given; never echoed.
  input: unknown,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Arrow's list getter returns a Vector.
  output: unknown,
  check: ReadsBack
) =>
  Array.isArray(input) &&
  output instanceof Vector &&
  output.length === input.length &&
  input.every((value, index) => check(item, value, output.get(index)));

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- A struct field of a bind value or of Arrow's StructRow.
const fieldOf = (value: unknown, name: string) =>
  Predicate.hasProperty(value, name) ? value[name] : undefined;

const readsBackStruct = (
  fields: readonly Field[],
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- A typed bind value as given; never echoed.
  input: unknown,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Arrow's struct getter returns a StructRow.
  output: unknown,
  check: ReadsBack
) =>
  Predicate.isObject(input) &&
  Predicate.isObject(output) &&
  fields.every((field) =>
    check(field.type, fieldOf(input, field.name), fieldOf(output, field.name))
  );

/**
 * A timestamp bind value (epoch milliseconds, or a `Date`) as an exact count
 * of `unit`, or `undefined` when it is not a whole number of units within
 * int64. A fraction of a millisecond is exact only while the count is a safe
 * integer that maps back to the same float.
 */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- A typed bind value as given; never echoed.
const timestampUnits = (unit: TimeUnit, input: unknown): bigint | undefined => {
  const milliseconds = Predicate.isDate(input)
    ? Date.prototype.getTime.call(input)
    : input;

  if (!(Predicate.isNumber(milliseconds) && Number.isFinite(milliseconds))) {
    return;
  }

  let units: bigint | undefined;

  if (Number.isInteger(milliseconds)) {
    const exact = BigInt(milliseconds);

    if (unit !== TimeUnit.SECOND) {
      units = exact * 1000n ** BigInt(unit - TimeUnit.MILLISECOND);
    } else if (exact % 1000n === 0n) {
      units = exact / 1000n;
    }
  } else if (unit > TimeUnit.MILLISECOND) {
    const scale = 1000 ** (unit - TimeUnit.MILLISECOND);
    const count = milliseconds * scale;

    if (Number.isSafeInteger(count) && count / scale === milliseconds) {
      units = BigInt(count);
    }
  }

  return units !== undefined && units >= INT64_MIN && units <= INT64_MAX
    ? units
    : undefined;
};

// Arrow 21 stores a timestamp as `BigInt(milliseconds * unitsPerMillisecond)`
// (a float product, so off by up to 64 ns for a modern instant in
// nanoseconds) and reads it back as a millisecond float, which hides the
// error. Exact only while the count stays a safe integer. Top-level
// parameters are built exactly instead (see `encodeTyped`).
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compares a bind value with what Arrow built; never echoes either.
const sameTimestamp = (type: Timestamp, input: unknown, output: unknown) => {
  const units = timestampUnits(type.unit, input);

  return (
    units !== undefined &&
    Number.isSafeInteger(Number(units)) &&
    output ===
      (Predicate.isDate(input) ? Date.prototype.getTime.call(input) : input)
  );
};

// Arrow's text getter decodes with a TextDecoder that drops a leading U+FEFF;
// its builder (TextEncoder) stored it.
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compares a bind value with what Arrow built; never echoes either.
const sameText = (input: string, output: unknown) =>
  output === input || (input.startsWith("\uFEFF") && output === input.slice(1));

/**
 * `true` when `output`, the value Arrow's builder stored for `input`, is the
 * same value: Arrow wraps out-of-range integers, truncates fractions, parses
 * strings into numbers, stringifies numbers, and pads or cuts fixed-size
 * binary instead of failing. Floats may round to their precision. Nested
 * lists and structs are compared item by item; maps and unions cannot be
 * compared and are rejected.
 */
const readsBack: ReadsBack = (type, input, output) => {
  if (input === null || input === undefined) {
    return output === null;
  }

  if (DataType.isDictionary(type)) {
    return readsBack(type.dictionary, input, output);
  }

  if (DataType.isFloat(type)) {
    return sameFloat(type.precision, input, output);
  }

  if (
    DataType.isList(type) ||
    DataType.isLargeList(type) ||
    DataType.isFixedSizeList(type)
  ) {
    const [item] = type.children;

    return (
      item !== undefined && readsBackList(item.type, input, output, readsBack)
    );
  }

  if (DataType.isStruct(type)) {
    return readsBackStruct(type.children, input, output, readsBack);
  }

  if (DataType.isMap(type) || DataType.isUnion(type)) {
    return false;
  }

  if (DataType.isTimestamp(type)) {
    return sameTimestamp(type, input, output);
  }

  if (Predicate.isNumber(input) || Predicate.isBigInt(input)) {
    return sameInteger(input, output);
  }

  if (Predicate.isDate(input)) {
    return sameInteger(Date.prototype.getTime.call(input), output);
  }

  if (ArrayBuffer.isView(input)) {
    return sameBytes(input, output);
  }

  if (Predicate.isString(input)) {
    return sameText(input, output);
  }

  // Booleans only read back as themselves.
  return Predicate.isBoolean(input) && output === input;
};

const describeArrowType = Option.liftThrowable(String);

// The value must read back unchanged (see `readsBack`); a coercion is an
// `InvalidParameter`, never a silently different bind.
const encodeTyped = (parameter: TypedParameter, index: number) => {
  const typeField = ownParameterField(parameter, "type");
  const valueField = ownParameterField(parameter, "value");

  if (
    typeField === undefined ||
    valueField === undefined ||
    !DataType.isDataType(typeField.value)
  ) {
    return Result.fail(parameterError(index, "InvalidParameter", "typed"));
  }

  const type = typeField.value;
  const value: unknown = valueField.value;

  const invalid = () =>
    parameterError(
      index,
      "InvalidParameter",
      Option.getOrElse(describeArrowType(type), () => "typed")
    );

  return Result.try({
    catch: invalid,
    try: () => {
      // Built from the exact count of units, not through Arrow's float product.
      if (DataType.isTimestamp(type) && value !== null && value !== undefined) {
        const units = timestampUnits(type.unit, value);

        return units === undefined
          ? undefined
          : makeVector(
              makeData({ data: BigInt64Array.of(units), length: 1, type })
            );
      }

      const vector = vectorFromArray([value], type);

      return readsBack(type, value, vector.get(0)) ? vector : undefined;
    },
  }).pipe(Result.flatMap((vector) => Result.fromNullishOr(vector, invalid)));
};

const encodeParameter = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Classifies one compiled bind value; never echoes it.
  value: unknown,
  index: number
): Result.Result<Vector, SnowflakeTypesError> => {
  if (value === null || value === undefined) {
    return Result.succeed(vectorFromArray([null], new Utf8()));
  }

  if (Predicate.isString(value)) {
    return Result.succeed(vectorFromArray([value], new Utf8()));
  }

  if (Predicate.isBoolean(value)) {
    return Result.succeed(vectorFromArray([value], new Bool()));
  }

  if (Predicate.isNumber(value)) {
    return Result.succeed(encodeNumber(value));
  }

  if (Predicate.isBigInt(value)) {
    return Result.succeed(encodeBigInt(value));
  }

  if (Predicate.isDate(value)) {
    return encodeDate(value, index);
  }

  if (value instanceof Uint8Array || value instanceof Int8Array) {
    const bytes = new Uint8Array(
      value.buffer,
      value.byteOffset,
      value.byteLength
    );

    return Result.succeed(vectorFromArray([bytes], new Binary()));
  }

  if (isTypedParameter(value)) {
    return encodeTyped(value, index);
  }

  return Result.fail(
    parameterError(index, "UnsupportedParameter", kindOf(value))
  );
};

/**
 * Build the one-row Arrow parameter table ADBC binds, one column per
 * positional `?` in order (`p1`, `p2`, …). Succeeds with `undefined` when
 * there are no parameters. Failures name the parameter position and a coarse
 * value kind, never the value.
 * @since 0.4.0
 */
export const encodeParameters = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Compiled effect/sql statements yield unknown bind values; each is classified before use.
  parameters: readonly unknown[]
): Result.Result<Table | undefined, SnowflakeTypesError> =>
  Result.gen(function* encodeBinds() {
    if (parameters.length === 0) {
      return;
    }

    const columns: Record<string, Vector> = {};

    for (let index = 0; index < parameters.length; index += 1) {
      columns[`p${index + 1}`] = yield* Result.try({
        catch: () => parameterError(index, "InvalidParameter", "object"),
        try: () => encodeParameter(parameters[index], index),
      }).pipe(Result.flatMap((encoded) => encoded));
    }

    return new Table(columns);
  });
