import { Option, Predicate, Schema } from "effect";

import type { SnowflakeOperationLabel } from "./operations.ts";

/**
 * SQLSTATE: five characters from `[0-9A-Z]`. Anything else is dropped, so free
 * text cannot travel through this field.
 * @since 0.4.0
 */
export const SqlState = Schema.String.check(Schema.isPattern(/^[0-9A-Z]{5}$/u));

/**
 * Snowflake error number (`000606`, `390100`, …) as a safe integer.
 * @since 0.4.0
 */
export const VendorCode = Schema.Int;

/**
 * ADBC status names as the `@apache-arrow/adbc-driver-manager` binding reports
 * them: the Rust `adbc_core::error::Status` variant names (`format!("{status:?}")`
 * in the binding's `build_adbc_err`). `UNKNOWN` is the JS wrapper's fallback in
 * `AdbcError.fromError`.
 * @since 0.4.0
 */
export const AdbcStatus = Schema.Literals([
  "Unknown",
  "UNKNOWN",
  "NotImplemented",
  "NotFound",
  "AlreadyExists",
  "InvalidArguments",
  "InvalidState",
  "InvalidData",
  "Integrity",
  "Internal",
  "IO",
  "Cancelled",
  "Timeout",
  "Unauthenticated",
  "Unauthorized",
]);

/**
 * Why a bind value or result column could not be mapped (the
 * `SnowflakeTypesError` reason).
 * @since 0.4.0
 */
export const MappingReason = Schema.Literals([
  "InvalidArrowData",
  "InvalidParameter",
  "UnsupportedArrowType",
  "UnsupportedParameter",
]);

/**
 * Coarse kind of a rejected bind value: `Date` (invalid), the kind of an
 * unsupported value, or `typed` for a `param(type, value)` its Arrow type
 * cannot hold unchanged.
 * @since 0.4.0
 */
export const ValueKind = Schema.Literals([
  "Date",
  "array",
  "function",
  "object",
  "symbol",
  "typed",
]);

/**
 * Sanitized native failure with an operation label and a generic message.
 * Only the SQLSTATE, Snowflake vendor code, and ADBC status name are kept, each
 * validated against a closed shape. Raw native messages, SQL, bind values,
 * credentials, and original causes are intentionally excluded. A bind or
 * decode failure also keeps its mapping reason, the zero-based parameter or
 * column position, and the value kind (fixed enums and integers only).
 * @since 0.1.0
 */
// oxlint-disable-next-line unicorn/throw-new-error -- Schema.TaggedError is a class factory.
export class SnowflakeError extends Schema.TaggedError<
  SnowflakeError,
  { readonly brand: unique symbol }
>()("SnowflakeError", {
  code: Schema.optionalKey(AdbcStatus),
  columnIndex: Schema.optionalKey(Schema.Int),
  mappingReason: Schema.optionalKey(MappingReason),
  message: Schema.String,
  operation: Schema.String,
  parameterIndex: Schema.optionalKey(Schema.Int),
  sqlState: Schema.optionalKey(SqlState),
  valueKind: Schema.optionalKey(ValueKind),
  vendorCode: Schema.optionalKey(VendorCode),
}) {}

export const failure = (operation: SnowflakeOperationLabel) => () =>
  new SnowflakeError({ message: `Snowflake ${operation} failed`, operation });

const isSqlState = Schema.is(SqlState);
const isVendorCode = Schema.is(VendorCode);
const isAdbcStatus = Schema.is(AdbcStatus);

const getOwnDescriptor = Option.liftThrowable((cause: unknown, key: string) =>
  Predicate.isObject(cause)
    ? Object.getOwnPropertyDescriptor(cause, key)
    : undefined
);

/**
 * Read an own data property without running getters or inherited accessors.
 * Proxies and exotic objects that throw are treated as carrying nothing.
 */
// oxlint-disable-next-line anti-slop/no-unknown-returns -- Callers validate the extracted data property with its schema.
const ownValue = (cause: unknown, key: string): unknown => {
  const descriptor = Option.getOrUndefined(getOwnDescriptor(cause, key));

  return descriptor !== undefined && Object.hasOwn(descriptor, "value")
    ? descriptor.value
    : undefined;
};

const sqlStateOf = (cause: unknown) => {
  const value = ownValue(cause, "sqlState");

  // "00000" is ADBC's "not set" marker.
  return isSqlState(value) && value !== "00000" ? value : undefined;
};

const vendorCodeOf = (cause: unknown) => {
  const value = ownValue(cause, "vendorCode");

  // 0 carries no Snowflake error number; ADBC omits i32::MIN itself.
  return isVendorCode(value) && value !== 0 ? value : undefined;
};

const adbcStatusOf = (cause: unknown) => {
  const value = ownValue(cause, "code");

  return isAdbcStatus(value) ? value : undefined;
};

type Fields = ConstructorParameters<typeof SnowflakeError>[0];

type MutableFields = { -readonly [Key in keyof Fields]: Fields[Key] };

/**
 * Derive a sanitized `SnowflakeError` from any thrown value. Only own
 * `sqlState`, `vendorCode`, and `code` data properties are read, and each is
 * kept only when it matches its closed shape.
 * @since 0.4.0
 */
export const fromNativeFailure = (
  cause: unknown,
  operation: SnowflakeOperationLabel
) => {
  const fields: MutableFields = {
    message: `Snowflake ${operation} failed`,
    operation,
  };

  const code = adbcStatusOf(cause);
  const sqlState = sqlStateOf(cause);
  const vendorCode = vendorCodeOf(cause);

  // Absent signals stay absent keys, so renderings show only what was read.
  if (code !== undefined) {
    fields.code = code;
  }

  if (sqlState !== undefined) {
    fields.sqlState = sqlState;
  }

  if (vendorCode !== undefined) {
    fields.vendorCode = vendorCode;
  }

  return new SnowflakeError(fields);
};
