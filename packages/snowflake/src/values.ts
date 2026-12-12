import { Effect, Predicate } from "effect";

import { encodeBinding, unsupportedBinding } from "./bindings.ts";
import type { SnowflakeEncodedBinding } from "./bindings.ts";
import {
  applyColumnCodec,
  badCell,
  prepareProjection,
  resultCodecError,
  SnowflakeValueError,
} from "./internal/values.ts";
import type { ResultNameTransform } from "./internal/values.ts";
import { decodeVector } from "./internal/vector.ts";

export { SnowflakeValueError } from "./internal/values.ts";

export type {
  SnowflakeBindingType,
  SnowflakeEncodedBinding,
} from "./bindings.ts";

/** Field metadata reported by Snowflake result manifests. */
export interface SnowflakeField {
  /** Structured element and key/value descriptors may be unnamed. */
  readonly name?: string | null;
  readonly type: string;
  /** Ordered child descriptors, when a field list is present. */
  readonly fields?: readonly SnowflakeField[];
  /** Extended SQL type name when supplied, e.g. GEOGRAPHY for an OBJECT result. */
  readonly extTypeName?: string | null;
  /** Byte length reported by the server, when provided. */
  readonly byteLength?: number | null;
  readonly length?: number | null;
  readonly scale?: number | null;
  readonly precision?: number | null;
  readonly nullable?: boolean;
  readonly vectorDimension?: number | null;
  readonly vectorElementType?: "INT" | "FLOAT";
}

/** Column metadata reported by Snowflake result manifests. */
export interface SnowflakeColumn extends SnowflakeField {
  readonly name: string;
}

/** A cell as returned by the SQL API with its default NULL handling. */
export type SnowflakeCell = string | null;

type SnowflakeScalar = string | number | bigint | boolean | Uint8Array | null;

/** A native Arrow structured OBJECT, keyed by the original Snowflake field names. */
export interface SnowflakeObject {
  readonly [name: string]: SnowflakeValue;
}

/** A native Arrow MAP with VARCHAR or scale-zero NUMBER keys. */
export type SnowflakeMap = ReadonlyMap<string | bigint, SnowflakeValue>;

/**
 * Scale-zero fixed numbers are bigint, FLOAT is number, and scaled decimals
 * use exact strings. Native Arrow containers apply the same rules recursively.
 * Structured and semi-structured cells sent as text keep their wire spelling.
 */
export type SnowflakeValue =
  | SnowflakeScalar
  | readonly SnowflakeValue[]
  | SnowflakeObject
  | SnowflakeMap;

export type SnowflakeRow = Readonly<Record<string, SnowflakeValue>>;

export type SnowflakeValueRow = readonly SnowflakeValue[];

export type SnowflakeBinding = SnowflakeScalar | Date | SnowflakeEncodedBinding;

/** Convert a non-NULL value after its exact native conversion. */
export type SnowflakeColumnCodec = (
  value: Exclude<SnowflakeValue, null>
) => SnowflakeValue;

/** Select a codec using the original column metadata and its zero-based index. */
export type SnowflakeResultCodecs = (
  column: Readonly<SnowflakeColumn>,
  columnIndex: number
) => SnowflakeColumnCodec | undefined;

const integer = /^[+-]?\d+$/u;
const decimal = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/u;
const float = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/iu;
const hexDigits = new Int8Array(128).fill(-1);

// SAFETY: fromHex is a standard optional intrinsic. Check that it is callable
// before using it on runtimes whose Uint8Array does not yet implement it.
const { fromHex: hexIntrinsic } = Uint8Array as typeof Uint8Array & {
  readonly fromHex?: (hex: string) => Uint8Array;
};

const fromHex = Predicate.isFunction(hexIntrinsic) ? hexIntrinsic : undefined;

for (const [digit, char] of [..."0123456789ABCDEF"].entries()) {
  // oxlint-disable-next-line unicorn/prefer-code-point -- Hex digits are single ASCII code units.
  hexDigits[char.charCodeAt(0)] = digit;
  // oxlint-disable-next-line unicorn/prefer-code-point -- Hex digits are single ASCII code units.
  hexDigits[char.toLowerCase().charCodeAt(0)] = digit;
}

const decodeFloat = (cell: string): number | undefined => {
  switch (cell.toLowerCase()) {
    case "nan": {
      return Number.NaN;
    }

    case "inf":
    case "+inf":
    case "infinity":
    case "+infinity": {
      return Infinity;
    }

    case "-inf":
    case "-infinity": {
      return -Infinity;
    }

    default: {
      const value = Number(cell);

      return float.test(cell) && Number.isFinite(value) ? value : undefined;
    }
  }
};

const decodeBinary = (cell: string): Uint8Array | undefined => {
  if (cell.length % 2 !== 0) {
    return undefined;
  }

  // The lookup loop is faster for short cells in runtimes that provide fromHex.
  if (cell.length >= 64 && fromHex) {
    try {
      return fromHex(cell);
    } catch (error) {
      if (error instanceof SyntaxError) {
        return undefined;
      }

      throw error;
    }
  }

  const bytes = new Uint8Array(cell.length / 2);

  for (let offset = 0; offset < cell.length; offset += 2) {
    // oxlint-disable-next-line unicorn/prefer-code-point -- Decode pairs of ASCII code units and reject non-ASCII.
    const high = hexDigits[cell.charCodeAt(offset)] ?? -1;
    // oxlint-disable-next-line unicorn/prefer-code-point -- Decode pairs of ASCII code units and reject non-ASCII.
    const low = hexDigits[cell.charCodeAt(offset + 1)] ?? -1;

    if (high < 0 || low < 0) {
      return undefined;
    }

    bytes[offset / 2] = high * 16 + low;
  }

  return bytes;
};

type CellDecoder = (cell: string) => SnowflakeValue | undefined;

const decodeBoolean: CellDecoder = (cell) => {
  if (cell === "true" || cell === "TRUE" || cell === "1") {
    return true;
  }

  if (cell === "false" || cell === "FALSE" || cell === "0") {
    return false;
  }
};

const fixedDecoder = (
  precision: SnowflakeColumn["precision"],
  scale: SnowflakeColumn["scale"]
): CellDecoder => {
  const whole = scale === 0;
  const pattern = whole ? integer : decimal;
  const digits = precision ?? 38;

  return (cell) => {
    if (!pattern.test(cell)) {
      return;
    }

    const point = whole ? -1 : cell.indexOf(".");
    const end = point < 0 ? cell.length : point;
    const fraction = point < 0 ? 0 : cell.length - point - 1;
    let start = cell[0] === "-" || cell[0] === "+" ? 1 : 0;

    while (start < end && cell[start] === "0") {
      start += 1;
    }

    // Fixed precision reserves scale places even when text omits trailing zeros.
    if (
      fraction > (scale ?? digits) ||
      end - start + (scale ?? fraction) > digits
    ) {
      return;
    }

    return whole ? BigInt(cell) : cell;
  };
};

const decodeText: CellDecoder = (cell) => cell;

const columnDecoder = (column: SnowflakeColumn): CellDecoder => {
  switch (column.type.toUpperCase()) {
    case "BOOLEAN": {
      return decodeBoolean;
    }

    case "FIXED":
    case "NUMBER":
    case "DECIMAL":
    case "NUMERIC": {
      return fixedDecoder(column.precision, column.scale);
    }

    case "INT":
    case "INTEGER": {
      return fixedDecoder(column.precision, 0);
    }

    case "REAL":
    case "FLOAT":
    case "DOUBLE": {
      return decodeFloat;
    }

    case "BINARY":
    case "VARBINARY": {
      return decodeBinary;
    }

    case "VECTOR": {
      return (cell) =>
        decodeVector(cell, column.vectorDimension, column.vectorElementType);
    }

    default: {
      return decodeText;
    }
  }
};

type RowFormat = "array" | "object";

export type SnowflakeRowDecoder<Row extends SnowflakeRow | SnowflakeValueRow> =
  (
    rows: readonly (readonly SnowflakeCell[])[]
  ) => Effect.Effect<readonly Row[], SnowflakeValueError>;

interface PreparedColumn {
  readonly decode: CellDecoder;
  readonly name: string;
}

const badRowWidth = (rowIndex: number) =>
  new SnowflakeValueError({
    decodeSource: "wire",
    message: "Snowflake row width does not match its column metadata.",
    operation: "decode",
    rowIndex,
  });

const decodePartition =
  (
    decoders: readonly PreparedColumn[],
    format: RowFormat
  ): SnowflakeRowDecoder<SnowflakeRow | SnowflakeValueRow> =>
  (rows) =>
    // Keep materialization lazy while allowing the JavaScript engine to optimize the synchronous loop.
    Effect.suspend(() => {
      const decoded: (SnowflakeRow | SnowflakeValueRow)[] = [];
      let rowIndex = 0;

      for (const row of rows) {
        if (row.length !== decoders.length) {
          return Effect.fail(badRowWidth(rowIndex));
        }

        const output: SnowflakeValue[] | Record<string, SnowflakeValue> =
          format === "array" ? [] : {};

        let columnIndex = 0;

        for (const { decode, name } of decoders) {
          const cell = row[columnIndex];
          let value: SnowflakeValue | undefined;

          if (cell === null) {
            value = null;
          } else if (Predicate.isString(cell)) {
            try {
              value = decode(cell);
            } catch (error) {
              return Effect.fail(
                error instanceof SnowflakeValueError
                  ? resultCodecError(columnIndex, rowIndex)
                  : badCell(rowIndex, columnIndex)
              );
            }
          }

          if (value === undefined) {
            return Effect.fail(badCell(rowIndex, columnIndex));
          }

          if (Array.isArray(output)) {
            output.push(value);
          } else if (name === "__proto__") {
            Object.defineProperty(output, name, {
              configurable: true,
              enumerable: true,
              value,
              writable: true,
            });
          } else {
            output[name] = value;
          }

          columnIndex += 1;
        }

        decoded.push(output);
        rowIndex += 1;
      }

      return Effect.succeed(decoded);
    });

const prepareRowDecoder = (
  columns: readonly SnowflakeColumn[],
  format: RowFormat,
  transformResultNames?: ResultNameTransform,
  resultCodecs?: SnowflakeResultCodecs
) =>
  Effect.gen(function* prepareNamesAndDecoders() {
    const { names, codecs } = yield* prepareProjection(
      columns,
      format === "object" ? columns.map(({ name }) => name) : undefined,
      transformResultNames,
      resultCodecs
    );

    const columnsWithDecoders = columns.map((column, index): PreparedColumn => {
      const read = columnDecoder(column);
      const codec = codecs?.[index];

      return {
        decode:
          codec === undefined
            ? read
            : (cell) => {
                const value = read(cell);

                if (value === undefined || value === null) {
                  return value;
                }

                try {
                  return applyColumnCodec(codec, value);
                } catch {
                  throw resultCodecError(index);
                }
              },
        name: names?.[index] ?? column.name,
      };
    });

    return decodePartition(columnsWithDecoders, format);
  });

/** Prepare the named-row decoder once for all partitions sharing a schema. */
export function prepareSnowflakeRowDecoder(
  columns: readonly SnowflakeColumn[],
  format?: "object",
  transformResultNames?: ResultNameTransform,
  resultCodecs?: SnowflakeResultCodecs
): Effect.Effect<SnowflakeRowDecoder<SnowflakeRow>, SnowflakeValueError>;

/** Prepare a positional decoder. Names and name transforms do not affect values. */
export function prepareSnowflakeRowDecoder(
  columns: readonly SnowflakeColumn[],
  format: "array",
  transformResultNames?: ResultNameTransform,
  resultCodecs?: SnowflakeResultCodecs
): Effect.Effect<SnowflakeRowDecoder<SnowflakeValueRow>, SnowflakeValueError>;

export function prepareSnowflakeRowDecoder(
  columns: readonly SnowflakeColumn[],
  format: RowFormat = "object",
  transformResultNames?: ResultNameTransform,
  resultCodecs?: SnowflakeResultCodecs
): Effect.Effect<
  SnowflakeRowDecoder<SnowflakeRow | SnowflakeValueRow>,
  SnowflakeValueError
> {
  return prepareRowDecoder(columns, format, transformResultNames, resultCodecs);
}

/** Decode a partition as named rows, rejecting duplicate column names. */
export function decodeSnowflakeRows(
  columns: readonly SnowflakeColumn[],
  rows: readonly (readonly SnowflakeCell[])[],
  format?: "object"
): Effect.Effect<readonly SnowflakeRow[], SnowflakeValueError>;

/** Decode a partition as positional rows, retaining duplicate column names. */
export function decodeSnowflakeRows(
  columns: readonly SnowflakeColumn[],
  rows: readonly (readonly SnowflakeCell[])[],
  format: "array"
): Effect.Effect<readonly SnowflakeValueRow[], SnowflakeValueError>;

export function decodeSnowflakeRows(
  columns: readonly SnowflakeColumn[],
  rows: readonly (readonly SnowflakeCell[])[],
  format: RowFormat = "object"
): Effect.Effect<
  readonly (SnowflakeRow | SnowflakeValueRow)[],
  SnowflakeValueError
> {
  return Effect.flatMap(prepareRowDecoder(columns, format), (decode) =>
    decode(rows)
  );
}

const encodeAt = (bindings: readonly unknown[], index: number) => {
  try {
    return Object.hasOwn(bindings, index)
      ? encodeBinding(bindings[index])
      : undefined;
  } catch {
    // A JavaScript binding accessor can throw before encodeBinding runs.
  }
};

/** Encode positional parameters into the API's one-based bindings object. */
export const encodeSnowflakeBindings = Effect.fnUntraced(
  function* encodeSnowflakeBindings(bindings: readonly unknown[]) {
    if (!Array.isArray(bindings)) {
      return yield* new SnowflakeValueError({
        message: "Snowflake bindings must be a dense array.",
        operation: "bind",
      });
    }

    const encoded: Record<string, SnowflakeEncodedBinding> = {};

    for (
      let parameterIndex = 0;
      parameterIndex < bindings.length;
      parameterIndex += 1
    ) {
      const binding = encodeAt(bindings, parameterIndex);

      if (binding === undefined) {
        return yield* new SnowflakeValueError({
          message: unsupportedBinding,
          operation: "bind",
          parameterIndex,
        });
      }

      encoded[String(parameterIndex + 1)] = binding;
    }

    return encoded;
  }
);
