import { Predicate, Schema } from "effect";
import { Hex } from "effect/encoding";

const BindingType = Schema.Literals([
  "FIXED",
  "REAL",
  "DECFLOAT",
  "TEXT",
  "BINARY",
  "BOOLEAN",
  "DATE",
  "TIME",
  "TIMESTAMP_TZ",
  "TIMESTAMP_LTZ",
  "TIMESTAMP_NTZ",
]);

export type SnowflakeBindingType = typeof BindingType.Type;

/** Explicit binding in SQL API format. Snowflake validates the string for its type. */
export interface SnowflakeEncodedBinding {
  readonly type: SnowflakeBindingType;
  readonly value: string | null;
}

export const unsupportedBinding =
  "Unsupported Snowflake binding. Use bigint for exact large integers or an explicit binding for SQL API wire values.";

// The intrinsic tag distinguishes Uint8Array from other views across realms,
// including when an object provides its own Symbol.toStringTag.
const typedArrayTag = Object.getOwnPropertyDescriptor(
  Object.getPrototypeOf(Uint8Array.prototype),
  Symbol.toStringTag
)?.get;

export const isUint8Array = <T>(value: T): value is T & Uint8Array =>
  ArrayBuffer.isView(value) && typedArrayTag?.call(value) === "Uint8Array";

// oxlint-disable-next-line anti-slop/no-object-parameters -- Date brand detection must accept arbitrary objects, including dates from another realm.
const dateMilliseconds = (value: object): number | undefined => {
  // Skip ordinary wire-binding objects without throwing. A Date can supply a
  // custom tag, so verify those objects with the intrinsic as well.
  if (
    !(Symbol.toStringTag in value) &&
    Object.prototype.toString.call(value) !== "[object Date]"
  ) {
    return;
  }

  try {
    return Date.prototype.getTime.call(value);
  } catch {
    // Objects can advertise a Date tag without owning a Date internal slot.
  }
};

const isExplicitBinding = Schema.is(
  Schema.Struct({
    type: BindingType,
    value: Schema.NullOr(Schema.String),
  })
);

export const encodeBinding = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Effect SQL passes untyped interpolations. This is their runtime parser.
  value: unknown
): SnowflakeEncodedBinding | undefined => {
  if (value === null) {
    return { type: "TEXT", value: null };
  }

  if (Predicate.isString(value)) {
    return { type: "TEXT", value };
  }

  if (Predicate.isBoolean(value)) {
    return { type: "BOOLEAN", value: value.toString() };
  }

  if (Predicate.isBigInt(value)) {
    return { type: "FIXED", value: value.toString() };
  }

  if (Predicate.isNumber(value)) {
    if (
      !Number.isFinite(value) ||
      (Number.isInteger(value) && !Number.isSafeInteger(value))
    ) {
      return undefined;
    }

    if (Object.is(value, -0)) {
      return { type: "REAL", value: "-0" };
    }

    return {
      type: Number.isInteger(value) ? "FIXED" : "REAL",
      value: value.toString(),
    };
  }

  try {
    if (!Predicate.isObject(value)) {
      return;
    }

    if (isUint8Array(value)) {
      // A detached view also reports zero bytes. Validate it before treating it as empty.
      if (value.byteLength === 0) {
        Uint8Array.prototype.values.call(value);
      }

      return { type: "BINARY", value: Hex.encode(value) };
    }

    const milliseconds = dateMilliseconds(value);

    if (milliseconds !== undefined) {
      return Number.isFinite(milliseconds)
        ? {
            type: "TIMESTAMP_NTZ",
            value: (BigInt(milliseconds) * 1_000_000n).toString(),
          }
        : undefined;
    }

    if ("type" in value && "value" in value) {
      // Copy once so validation and serialization see the same property values.
      const binding = { type: value.type, value: value.value };

      return isExplicitBinding(binding) ? binding : undefined;
    }
  } catch {
    // Untrusted JavaScript getters and proxies can throw while reading a bind.
    return undefined;
  }
};
