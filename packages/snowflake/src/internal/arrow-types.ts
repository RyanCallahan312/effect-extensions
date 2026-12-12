import type { SnowflakeField, SnowflakeValue } from "../values.ts";
import { check } from "./arrow-flatbuffer.ts";
import type { FlatTable, MetadataReader } from "./arrow-flatbuffer.ts";
import {
  formatTime,
  formatTimestamp,
  isTemporal,
  isTimestamp,
  temporalScale,
  tickSize,
  unitScale,
  validateTimestampOffset,
} from "./arrow-temporal.ts";

// Arrow Type union discriminants from format/Schema.fbs.
const arrowType = {
  binary: 4,
  boolean: 6,
  date: 8,
  decimal: 7,
  float: 3,
  integer: 2,
  null: 1,
  text: 5,
  time: 9,
  timestamp: 10,
} as const;

const maxDecimalPrecision = 38;
const maxScale = 38;

type FixedRead = (view: DataView, index: number) => SnowflakeValue;

type Metadata = ReadonlyMap<string, string | null>;

export type ArrowLayout =
  | { readonly kind: "null" }
  | { readonly kind: "boolean" }
  | { readonly kind: "fixed"; readonly read: FixedRead; readonly width: number }
  | {
      readonly kind: "variable";
      readonly encoding: "utf-8" | "binary";
    };

const metadataInteger = (metadata: Metadata, key: string) => {
  const value = metadata.get(key);

  if (value === undefined) {
    return;
  }

  check(
    value !== null && /^-?\d+$/u.test(value),
    "invalid numeric type metadata"
  );

  const parsed = Number(value);
  check(Number.isSafeInteger(parsed), "invalid numeric type metadata");

  return parsed;
};

const canonicalLogicalType = (type: string) => {
  switch (type.toUpperCase()) {
    case "NUMBER":
    case "NUMERIC":
    case "DECIMAL":
    case "INT":
    case "INTEGER":
    case "BIGINT":
    case "SMALLINT":
    case "TINYINT":
    case "BYTEINT": {
      return "FIXED";
    }

    case "FLOAT":
    case "DOUBLE":
    case "DOUBLE PRECISION": {
      return "REAL";
    }

    case "CHAR":
    case "VARCHAR":
    case "STRING": {
      return "TEXT";
    }

    case "VARBINARY": {
      return "BINARY";
    }

    default: {
      return type.toUpperCase();
    }
  }
};

const intervalYearMonth = "INTERVAL_YEAR_MONTH";
const intervalDayTime = "INTERVAL_DAY_TIME";
const yearMonthLimit = 12_000_000_000n;
const dayTimeLimit = 86_400_000_000_000_000_000_000n;

const isInterval = (logical: string) =>
  logical === intervalYearMonth || logical === intervalDayTime;

const intervalScale = (metadata: Metadata) => {
  const scale = metadataInteger(metadata, "scale");

  check(
    scale === undefined || (scale >= 0 && scale <= 9),
    "invalid interval scale"
  );
};

const intervalCount = (value: bigint, exclusiveMax: bigint) => {
  check(
    value > -exclusiveMax && value < exclusiveMax,
    "interval value exceeds range"
  );

  return String(value);
};

/** Cross-check SQL metadata without treating unrelated charLength/precision as scale. */
export const reconcileColumn = (
  metadata: Map<string, string | null>,
  expected: SnowflakeField
) => {
  const logical = canonicalLogicalType(expected.type);
  const declared = metadata.get("logicalType");

  // Snowflake describes GeoJSON as OBJECT in rowtype and can label its
  // UTF-8 Arrow field TEXT. The manifest still exposes both reported names.
  if (logical === "OBJECT" && declared?.toUpperCase() === "TEXT") {
    const extended = expected.extTypeName?.toUpperCase();

    if (extended === "GEOGRAPHY" || extended === "GEOMETRY") {
      return;
    }
  }

  check(
    declared === undefined ||
      (declared !== null && canonicalLogicalType(declared) === logical),
    "connector and Arrow logical type mismatch"
  );

  metadata.set("logicalType", logical);

  if (logical === "FIXED" || isTemporal(logical) || isInterval(logical)) {
    const supplied = {
      precision: logical === "FIXED" ? expected.precision : undefined,
      scale: expected.scale,
    };

    for (const [key, value] of Object.entries(supplied)) {
      if (value !== undefined && value !== null) {
        const embedded = metadataInteger(metadata, key);
        check(
          Number.isSafeInteger(value) &&
            (embedded === undefined || embedded === value),
          "connector and Arrow numeric metadata mismatch"
        );
        metadata.set(key, String(value));
      }
    }
  }
};

const ensureLogicalType = (metadata: Metadata, expected: string) => {
  const logical = metadata.get("logicalType");
  check(
    logical === undefined ||
      (logical !== null && canonicalLogicalType(logical) === expected),
    "unsupported logical type or physical layout"
  );
};

export const logicalType = (metadata: Metadata) => {
  const declared = metadata.get("logicalType");
  check(declared !== null, "invalid logical type metadata");

  return declared === undefined ? undefined : canonicalLogicalType(declared);
};

/** MAP keys are VARCHAR or scale-zero NUMBER in Snowflake. */
export const checkArrowMapKey = (
  physicalType: number,
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata
) => {
  const logical = logicalType(metadata);

  const text =
    physicalType === arrowType.text &&
    (logical === undefined || logical === "TEXT");

  const integer =
    (physicalType === arrowType.integer ||
      physicalType === arrowType.decimal) &&
    (logical === undefined || logical === "FIXED") &&
    (metadataInteger(metadata, "scale") ?? 0) === 0 &&
    (physicalType !== arrowType.decimal || meta.scalar(type, 1, 4) === 0);

  check(text || integer, "unsupported MAP key type");
};

export const fieldScale = (metadata: Metadata) =>
  temporalScale(metadataInteger(metadata, "scale"));

export const signedWidth = (meta: MetadataReader, type: FlatTable) => {
  check(meta.scalar(type, 1, 1) === 1, "expected signed integer");

  return meta.scalar(type, 0, 4);
};

const readI32 = (view: DataView, row: number) =>
  BigInt(view.getInt32(row * 4, true));

const readI64 = (view: DataView, row: number) =>
  view.getBigInt64(row * 8, true);

const temporalInteger = (
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata,
  logical: string
): ArrowLayout => {
  const bits = signedWidth(meta, type);
  const scale = fieldScale(metadata);
  check(scale !== undefined, "missing temporal integer scale");
  check(
    bits === 64 || (bits === 32 && logical === "TIME"),
    "invalid temporal integer width"
  );
  const read = bits === 64 ? readI64 : readI32;
  const factor = tickSize(scale);
  const format = logical === "TIME" ? formatTime : formatTimestamp;

  return {
    kind: "fixed",
    read: (view, row) => format(read(view, row) * factor),
    width: bits / 8,
  };
};

const date = (
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata
): ArrowLayout => {
  ensureLogicalType(metadata, "DATE");
  const scale = fieldScale(metadata);
  check(scale === undefined || scale === 0, "invalid DATE scale");
  const unit = meta.field(type, 0, 2);
  const days = unit !== null && meta.view.getInt16(unit, true) === 0;

  if (days) {
    return {
      kind: "fixed",
      read: (view, row) => view.getInt32(row * 4, true).toString(),
      width: 4,
    };
  }

  check(
    unit === null || meta.view.getInt16(unit, true) === 1,
    "unsupported Arrow date unit"
  );

  return {
    kind: "fixed",
    read(view, row) {
      const millis = readI64(view, row);
      check(millis % 86_400_000n === 0n, "DATE64 is not on a day boundary");

      return (millis / 86_400_000n).toString();
    },
    width: 8,
  };
};

const standardTemporal = (
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata,
  time: boolean
): ArrowLayout => {
  const unit = meta.field(type, 0, 2);
  const defaultUnit = time ? 1 : 0;

  const scale = unitScale(
    unit === null ? defaultUnit : meta.view.getInt16(unit, true)
  );

  const declaredScale = fieldScale(metadata);
  const factor = tickSize(scale);
  const alignment = declaredScale === undefined ? 1n : tickSize(declaredScale);

  if (time) {
    ensureLogicalType(metadata, "TIME");
    const bitWidthField = meta.field(type, 1, 4);

    const bits =
      bitWidthField === null ? 32 : meta.view.getInt32(bitWidthField, true);

    check(bits === (scale <= 3 ? 32 : 64), "invalid Arrow time width");
    const read = bits === 64 ? readI64 : readI32;

    return {
      kind: "fixed",
      read: (view, row) => {
        const nanos = read(view, row) * factor;
        check(nanos % alignment === 0n, "TIME exceeds declared scale");

        return formatTime(nanos);
      },
      width: bits / 8,
    };
  }

  const timezone = meta.reference(type, 1) === null ? "" : meta.string(type, 1);

  const logical =
    logicalType(metadata) ?? (timezone ? "TIMESTAMP_LTZ" : "TIMESTAMP_NTZ");

  check(isTimestamp(logical), "unsupported timestamp logical type");
  check(
    logical !== "TIMESTAMP_NTZ" || timezone === "",
    "timezone on TIMESTAMP_NTZ"
  );
  let offset: number | undefined;

  if (logical === "TIMESTAMP_TZ") {
    const parts = /^(?<sign>[+-])(?<hours>\d\d):(?<minutes>\d\d)$/u.exec(
      timezone
    )?.groups;

    if (timezone === "UTC" || timezone === "Etc/UTC" || timezone === "Z") {
      offset = 1440;
    } else {
      check(
        parts !== undefined && Number(parts.minutes) < 60,
        "TIMESTAMP_TZ requires a fixed timezone offset"
      );
      offset =
        1440 +
        (parts.sign === "-" ? -1 : 1) *
          (Number(parts.hours) * 60 + Number(parts.minutes));
    }

    validateTimestampOffset(offset);
  }

  return {
    kind: "fixed",
    read: (view, row) => {
      const nanos = readI64(view, row) * factor;
      check(nanos % alignment === 0n, "timestamp exceeds declared scale");

      return formatTimestamp(nanos, offset);
    },
    width: 8,
  };
};

const exactNumber = (value: bigint, scale: number) => {
  if (scale === 0) {
    return value;
  }

  if (scale < 0) {
    return value === 0n ? "0" : value.toString() + "0".repeat(-scale);
  }

  const magnitude = (value < 0n ? -value : value)
    .toString()
    .padStart(scale + 1, "0");

  return `${value < 0n ? "-" : ""}${magnitude.slice(0, -scale)}.${magnitude.slice(-scale)}`;
};

// Digits required to represent the full signed range of each Arrow width.
const signedIntegerDigits = new Map([
  [8, 3],
  [16, 5],
  [32, 10],
  [64, 19],
]);

const integerFormatter = (bits: number, precision: number | undefined) => {
  const physicalDigits = signedIntegerDigits.get(bits);

  if (
    precision === undefined ||
    physicalDigits === undefined ||
    precision >= physicalDigits
  ) {
    return exactNumber;
  }

  const exclusiveMax = 10n ** BigInt(precision);
  const exclusiveMin = -exclusiveMax;

  return (value: bigint, scale: number) => {
    check(
      value < 0n ? value > exclusiveMin : value < exclusiveMax,
      "integer value exceeds precision"
    );

    return exactNumber(value, scale);
  };
};

const integerLayout = (
  bitWidth: number,
  format: (value: bigint, scale: number) => SnowflakeValue,
  scale: number
): ArrowLayout => {
  switch (bitWidth) {
    case 8: {
      return {
        kind: "fixed",
        read: (view, index) => format(BigInt(view.getInt8(index)), scale),
        width: 1,
      };
    }

    case 16: {
      return {
        kind: "fixed",
        read: (view, index) =>
          format(BigInt(view.getInt16(index * 2, true)), scale),
        width: 2,
      };
    }

    case 32: {
      return {
        kind: "fixed",
        read: (view, index) =>
          format(BigInt(view.getInt32(index * 4, true)), scale),
        width: 4,
      };
    }

    case 64: {
      return {
        kind: "fixed",
        read: (view, index) => format(view.getBigInt64(index * 8, true), scale),
        width: 8,
      };
    }

    default: {
      throw new Error("Invalid or unsupported Arrow IPC: integer bit width");
    }
  }
};

const integer = (
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata
): ArrowLayout => {
  const logical = logicalType(metadata);

  if (
    logical === "TIME" ||
    logical === "TIMESTAMP_NTZ" ||
    logical === "TIMESTAMP_LTZ"
  ) {
    return temporalInteger(meta, type, metadata, logical);
  }

  if (logical === intervalYearMonth || logical === intervalDayTime) {
    intervalScale(metadata);
    const bits = signedWidth(meta, type);

    const limit = logical === intervalYearMonth ? yearMonthLimit : dayTimeLimit;

    return integerLayout(bits, (value) => intervalCount(value, limit), 0);
  }

  ensureLogicalType(metadata, "FIXED");
  check(meta.scalar(type, 1, 1) === 1, "expected signed integer");

  const bitWidth = meta.scalar(type, 0, 4);
  const scaleMetadata = metadataInteger(metadata, "scale");
  check(
    scaleMetadata !== undefined || !metadata.has("logicalType"),
    "missing fixed integer scale"
  );

  const scale = scaleMetadata ?? 0;
  check(Math.abs(scale) <= maxScale, "unsupported fixed integer scale");

  const precision = metadataInteger(metadata, "precision");
  check(
    precision === undefined ||
      (precision > 0 && precision <= maxDecimalPrecision),
    "invalid fixed integer precision"
  );

  const format = integerFormatter(bitWidth, precision);

  return integerLayout(bitWidth, format, scale);
};

const decimal = (
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata
): ArrowLayout => {
  const logical = logicalType(metadata);
  const interval = logical !== undefined && isInterval(logical);

  if (interval) {
    intervalScale(metadata);
  } else {
    ensureLogicalType(metadata, "FIXED");
  }

  const widthField = meta.field(type, 2, 4);
  check(
    widthField === null || meta.view.getInt32(widthField, true) === 128,
    "expected Decimal128"
  );

  const precision = meta.scalar(type, 0, 4);
  const scale = meta.scalar(type, 1, 4);
  check(
    precision > 0 &&
      precision <= maxDecimalPrecision &&
      Math.abs(scale) <= maxScale,
    "invalid Decimal128 precision or scale"
  );

  if (!interval) {
    check(
      (metadataInteger(metadata, "precision") ?? precision) === precision &&
        (metadataInteger(metadata, "scale") ?? scale) === scale,
      "Decimal128 metadata mismatch"
    );
  }

  const exclusiveMax = 10n ** BigInt(precision);
  const exclusiveMin = -exclusiveMax;

  return {
    kind: "fixed",
    read(view, index) {
      const offset = index * 16;

      const high = view.getBigInt64(offset + 8, true);
      const low = view.getBigUint64(offset, true);
      // The signed upper word carries the Decimal128 sign extension.
      // oxlint-disable-next-line eslint/no-bitwise -- Join the Arrow two's-complement words without rounding.
      const value = (high << 64n) | low;

      check(
        high < 0n ? value > exclusiveMin : value < exclusiveMax,
        "Decimal128 value exceeds precision"
      );

      // Snowflake's interval converters read the mantissa as a whole count.
      // Neither the Arrow decimal scale nor the qualifier rescales it.
      if (interval) {
        return intervalCount(
          value,
          logical === intervalYearMonth ? yearMonthLimit : dayTimeLimit
        );
      }

      return exactNumber(value, scale);
    },
    width: 16,
  };
};

const half = (view: DataView, index: number) => {
  const bits = view.getUint16(index * 2, true);
  const sign = bits >= 32_768 ? -1 : 1;
  const exponent = Math.floor(bits / 1024) % 32;
  const fraction = bits % 1024;

  if (exponent === 31) {
    return fraction === 0 ? sign * Infinity : Number.NaN;
  }

  if (exponent === 0) {
    return sign * fraction * 2 ** -24;
  }

  return sign * (1 + fraction / 1024) * 2 ** (exponent - 15);
};

const floating = (
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata
): ArrowLayout => {
  ensureLogicalType(metadata, "REAL");
  const precision = meta.scalar(type, 0, 2);

  switch (precision) {
    case 0: {
      return { kind: "fixed", read: half, width: 2 };
    }

    case 1: {
      return {
        kind: "fixed",
        read: (view, index) => view.getFloat32(index * 4, true),
        width: 4,
      };
    }

    case 2: {
      return {
        kind: "fixed",
        read: (view, index) => view.getFloat64(index * 8, true),
        width: 8,
      };
    }

    default: {
      throw new Error(
        "Invalid or unsupported Arrow IPC: floating-point precision"
      );
    }
  }
};

const parameterless = (
  type: FlatTable,
  metadata: Metadata,
  logical: string
) => {
  ensureLogicalType(metadata, logical);
  check(type.vtableSize === 4, "unexpected physical type parameters");
};

export const arrowLayout = (
  physicalType: number,
  meta: MetadataReader,
  type: FlatTable,
  metadata: Metadata
): ArrowLayout => {
  switch (physicalType) {
    case arrowType.null: {
      parameterless(type, metadata, "NULL");

      return { kind: "null" };
    }

    case arrowType.boolean: {
      parameterless(type, metadata, "BOOLEAN");

      return { kind: "boolean" };
    }

    case arrowType.text: {
      const logical = logicalType(metadata);
      check(
        logical === undefined ||
          logical === "TEXT" ||
          logical === "VARIANT" ||
          logical === "OBJECT" ||
          logical === "MAP" ||
          logical === "ARRAY",
        "unsupported logical type or physical layout"
      );
      check(type.vtableSize === 4, "unexpected physical type parameters");

      return {
        encoding: "utf-8",
        kind: "variable",
      };
    }

    case arrowType.binary: {
      parameterless(type, metadata, "BINARY");

      return { encoding: "binary", kind: "variable" };
    }

    case arrowType.integer: {
      return integer(meta, type, metadata);
    }

    case arrowType.date: {
      return date(meta, type, metadata);
    }

    case arrowType.time:
    case arrowType.timestamp: {
      return standardTemporal(
        meta,
        type,
        metadata,
        physicalType === arrowType.time
      );
    }

    case arrowType.decimal: {
      return decimal(meta, type, metadata);
    }

    case arrowType.float: {
      return floating(meta, type, metadata);
    }

    default: {
      throw new Error("Invalid or unsupported Arrow IPC: physical type");
    }
  }
};
