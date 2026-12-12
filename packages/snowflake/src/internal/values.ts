import { Context, Effect, Predicate, Schema } from "effect";
import { constVoid } from "effect/Function";

import { isUint8Array } from "../bindings.ts";
import type {
  SnowflakeColumn,
  SnowflakeColumnCodec,
  SnowflakeResultCodecs,
  SnowflakeValue,
} from "../values.ts";

/** The indexes are zero-based. Errors omit column names, cells, and bindings. */
// oxlint-disable-next-line unicorn/throw-new-error -- Schema.TaggedError is a class factory.
export class SnowflakeValueError extends Schema.TaggedError<
  SnowflakeValueError,
  { readonly brand: unique symbol }
>()("SnowflakeValueError", {
  columnIndex: Schema.optionalKey(Schema.Int),
  decodeSource: Schema.optionalKey(Schema.Literals(["codec", "wire"])),
  message: Schema.String,
  operation: Schema.Literals(["bind", "decode"]),
  parameterIndex: Schema.optionalKey(Schema.Int),
  partitionIndex: Schema.optionalKey(Schema.Int),
  rowIndex: Schema.optionalKey(Schema.Int),
  statementHandle: Schema.optionalKey(Schema.String),
}) {}

export type ResultNameTransform = (name: string) => string;

/** All column callbacks are synchronous. Observe native Promise rejection
 * without calling an arbitrary thenable or propagating application errors. */
export const synchronous = <A>(value: A): A => {
  if (Predicate.isPromiseLike(value)) {
    if (
      value instanceof Promise ||
      Object.prototype.toString.call(value) === "[object Promise]"
    ) {
      // oxlint-disable-next-line promise/prefer-await-to-then, promise/spec-only -- Use the standard intrinsic in this synchronous callback boundary.
      void Promise.prototype.then.call(value, undefined, constVoid);
    }

    throw new TypeError("Snowflake column callbacks must be synchronous.");
  }

  return value;
};

const ResultCodecsEnabled = Context.Reference(
  "@rc312/snowflake/ResultCodecsEnabled",
  {
    defaultValue: () => true,
  }
);

/** Keep driver-owned result schemas independent of application codecs. */
export const withoutResultCodecs = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.provideService(effect, ResultCodecsEnabled, false);

export const resultCodecError = (columnIndex: number, rowIndex?: number) =>
  new SnowflakeValueError({
    columnIndex,
    decodeSource: "codec",
    message: "Snowflake result codec failed.",
    operation: "decode",
    ...(rowIndex !== undefined && { rowIndex }),
  });

export const badCell = (rowIndex: number, columnIndex: number) =>
  new SnowflakeValueError({
    columnIndex,
    decodeSource: "wire",
    message: "Snowflake cell does not match its column type.",
    operation: "decode",
    rowIndex,
  });

export const locateSqlApiDecodeError = (
  error: SnowflakeValueError,
  statementHandle: string,
  partitionIndex?: number
) =>
  new SnowflakeValueError({
    ...error,
    message: error.message,
    ...(partitionIndex !== undefined && { partitionIndex }),
    statementHandle,
  });

export const prepareColumnCodecs = (
  columns: readonly SnowflakeColumn[],
  select?: SnowflakeResultCodecs
) => {
  if (select === undefined) {
    return Effect.undefined;
  }

  return Effect.gen(function* selectCodecs() {
    if (!(yield* ResultCodecsEnabled)) {
      return;
    }

    let matched = false;
    const codecs: (SnowflakeColumnCodec | undefined)[] = [];

    for (const [index, column] of columns.entries()) {
      const codec = yield* Effect.try({
        catch: () => resultCodecError(index),
        try: () => synchronous(select(Object.freeze({ ...column }), index)),
      });

      if (codec !== undefined && !Predicate.isFunction(codec)) {
        return yield* resultCodecError(index);
      }

      matched ||= codec !== undefined;
      codecs.push(codec);
    }

    return matched ? codecs : undefined;
  });
};

const isResultContainer = (value: Exclude<SnowflakeValue, null>) => {
  const prototype = Object.getPrototypeOf(value);

  // Accept ordinary and null-prototype records, including other realms.
  if (prototype === null || Object.getPrototypeOf(prototype) === null) {
    return true;
  }

  if (Object.prototype.toString.call(value) !== "[object Map]") {
    return false;
  }

  // A user-provided Symbol.toStringTag cannot substitute for Map slots.
  Map.prototype.has.call(value, "");

  return true;
};

export const applyColumnCodec = (
  codec: SnowflakeColumnCodec,
  value: Exclude<SnowflakeValue, null>
) => {
  const decoded = synchronous(codec(value));

  if (
    decoded === undefined ||
    Predicate.isSymbol(decoded) ||
    Predicate.isFunction(decoded) ||
    (Predicate.isObject(decoded) &&
      !Array.isArray(decoded) &&
      !isUint8Array(decoded) &&
      !isResultContainer(decoded))
  ) {
    throw new TypeError(
      "Snowflake column codec returned an unsupported value."
    );
  }

  return decoded;
};

/** @internal */
export const prepareSnowflakeResultNames = (
  names: readonly string[],
  transformResultNames?: ResultNameTransform
) =>
  Effect.gen(function* prepareNames() {
    const sourceNames = new Set<string>();
    const mappedNames = new Set<string>();
    const prepared: string[] = [];

    for (const [columnIndex, name] of names.entries()) {
      if (sourceNames.has(name)) {
        return yield* new SnowflakeValueError({
          columnIndex,
          message:
            "Snowflake result has duplicate column names. Use positional rows.",
          operation: "decode",
        });
      }

      sourceNames.add(name);

      if (transformResultNames === undefined) {
        prepared.push(name);
        continue;
      }

      const mapped = yield* Effect.try({
        catch: () =>
          new SnowflakeValueError({
            columnIndex,
            message: "Snowflake result name transform failed.",
            operation: "decode",
          }),
        try: () => synchronous(transformResultNames(name)),
      });

      if (!Predicate.isString(mapped)) {
        return yield* new SnowflakeValueError({
          columnIndex,
          message: "Snowflake result name transform must return a string.",
          operation: "decode",
        });
      }

      if (mappedNames.has(mapped)) {
        return yield* new SnowflakeValueError({
          columnIndex,
          message:
            "Snowflake result name transform produced duplicate column names. Use positional rows.",
          operation: "decode",
        });
      }

      mappedNames.add(mapped);
      prepared.push(mapped);
    }

    return prepared;
  });

/** A result has one projection, independent of chunk, batch or page boundaries. */
export const prepareProjection = Effect.fnUntraced(function* prepareProjection(
  columns: readonly SnowflakeColumn[],
  names: readonly string[] | undefined,
  transformResultNames?: ResultNameTransform,
  resultCodecs?: SnowflakeResultCodecs
) {
  const projected =
    names === undefined
      ? undefined
      : yield* prepareSnowflakeResultNames(names, transformResultNames);

  const codecs = yield* prepareColumnCodecs(columns, resultCodecs);

  return { codecs, names: projected };
});
