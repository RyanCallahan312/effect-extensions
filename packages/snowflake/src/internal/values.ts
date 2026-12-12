import { Context, Effect, Predicate, Schema } from "effect";
import { constVoid } from "effect/Function";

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
        try: () => select(Object.freeze({ ...column }), index),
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

export const applyColumnCodec = (
  codec: SnowflakeColumnCodec,
  value: Exclude<SnowflakeValue, null>
) => {
  const decoded = codec(value);

  if (Predicate.isPromiseLike(decoded)) {
    if (
      decoded instanceof Promise ||
      Object.prototype.toString.call(decoded) === "[object Promise]"
    ) {
      // Observe a native rejected Promise without invoking an arbitrary thenable.
      // oxlint-disable-next-line promise/prefer-await-to-then, promise/spec-only -- Use the standard intrinsic in this synchronous codec boundary.
      void Promise.prototype.then.call(decoded, undefined, constVoid);
    }

    throw new TypeError("Snowflake column codecs must be synchronous.");
  }

  if (
    decoded === undefined ||
    Predicate.isSymbol(decoded) ||
    Predicate.isFunction(decoded) ||
    decoded instanceof Date ||
    (Predicate.isObject(decoded) &&
      Object.prototype.toString.call(decoded) === "[object Date]")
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
        try: () => transformResultNames(name),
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
