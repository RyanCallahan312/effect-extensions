import { Schema } from "effect";
/**
 * The one place native Snowflake/ADBC failures become `effect/sql` `SqlError`s.
 *
 * Signals are read only through `fromNativeFailure`, which keeps a validated
 * SQLSTATE, Snowflake vendor code, and ADBC status name and nothing else.
 * Precedence, first decisive signal wins:
 *
 * 1. Vendor code. Snowflake reuses broad SQLSTATEs (NOT NULL violations are
 *    `22000`, lock-waiter aborts are `57014`, JWT failures arrive as `08001`,
 *    `08004`, or `08006` depending on the client), so a known number overrides
 *    its SQLSTATE. An unknown number defers to the SQLSTATE.
 * 2. SQLSTATE, exact code then class. A present SQLSTATE is always decisive:
 *    unmapped codes are `UnknownError`.
 * 3. A vendor code without a SQLSTATE is a gosnowflake client error (config,
 *    OCSP, converter): `UnknownError`.
 * 4. ADBC status. The Go driver picks it per call site (query failures are
 *    `Internal`, updates and database open are `IO`), so it is only consulted
 *    when the failure carried no Snowflake error at all, e.g. a transport error.
 * 5. `fallback`: `connection` while opening, `unknown` elsewhere (as mssql).
 *
 * Retryability comes from the reason class (fixed `isRetryable` getters), so
 * each row picks the class whose retry semantics are true for Snowflake. One
 * rule overrides every row: a failure whose outcome is unknown (a failed
 * COMMIT) is never retryable (see {@link outcomeUnknown}).
 * Sources for every code are listed in the package's error classification notes.
 */
import {
  AuthenticationError,
  AuthorizationError,
  ConnectionError,
  ConstraintError,
  LockTimeoutError,
  SerializationError,
  SqlError,
  SqlSyntaxError,
  StatementTimeoutError,
  UniqueViolation,
  UnknownError,
} from "effect/sql/SqlError";

import type { SnowflakeOperationLabel } from "../operations.ts";
import type { AdbcStatus } from "../snowflake-error.ts";
import {
  fromNativeFailure,
  SnowflakeError,
  ValueKind,
} from "../snowflake-error.ts";
import type { SnowflakeTypesError } from "../snowflake-types.ts";

type ReasonKind =
  | "Authentication"
  | "Authorization"
  | "Connection"
  | "Constraint"
  | "LockTimeout"
  | "Serialization"
  | "SqlSyntax"
  | "StatementTimeout"
  | "UniqueViolation"
  | "Unknown";

/** Snowflake error numbers whose meaning is narrower than their SQLSTATE. */
const vendorCodes: ReadonlyMap<number, ReasonKind> = new Map([
  // SQL compilation: syntax error (42000), invalid identifier (42000).
  [1003, "SqlSyntax"],
  [904, "SqlSyntax"],
  // Object does not exist or not authorized (42S02, or 02000 for stages);
  // object does not exist or operation cannot be performed (02000).
  [2003, "SqlSyntax"],
  [2043, "SqlSyntax"],
  // Insufficient privileges (42501).
  [3001, "Authorization"],
  // No active warehouse (57P03): configuration, never transient.
  [606, "Unknown"],
  // SQL execution canceled; statement or warehouse timeout (both 57014).
  [604, "StatementTimeout"],
  [630, "StatementTimeout"],
  // Aborted: waiters for a table lock exceeded the limit (57014).
  [625, "LockTimeout"],
  // NULL result in a non-nullable column (22000).
  [100_072, "Constraint"],
  // Login: incorrect username or password (08004); JWT invalid (08001/08004/08006);
  // JWT failure details; invalid or expired OAuth access token.
  [390_100, "Authentication"],
  [390_144, "Authentication"],
  [394_300, "Authentication"],
  [394_301, "Authentication"],
  [394_302, "Authentication"],
  [394_303, "Authentication"],
  [394_304, "Authentication"],
  [394_305, "Authentication"],
  [394_306, "Authentication"],
  [394_307, "Authentication"],
  [390_303, "Authentication"],
  [390_318, "Authentication"],
  // Role does not exist or is not granted.
  [390_189, "Authorization"],
  // Session gone; session token expired; master token expired (08001).
  // Credentials are fine: a fresh connection re-authenticates.
  [390_111, "Connection"],
  [390_112, "Connection"],
  [390_114, "Connection"],
]);

const sqlStateCodes: ReadonlyMap<string, ReasonKind> = new Map([
  // gosnowflake tags every rejected login (HTTP 401/403, server auth failure) 08004.
  ["08004", "Authentication"],
  ["23505", "UniqueViolation"],
  ["40001", "Serialization"],
  ["42501", "Authorization"],
  ["57014", "StatementTimeout"],
]);

const sqlStateClasses: ReadonlyMap<string, ReasonKind> = new Map([
  ["08", "Connection"],
  ["22", "Unknown"],
  ["23", "Constraint"],
  ["28", "Authentication"],
  ["42", "SqlSyntax"],
]);

const adbcStatuses: ReadonlyMap<typeof AdbcStatus.Type, ReasonKind> = new Map([
  ["AlreadyExists", "SqlSyntax"],
  ["Cancelled", "Unknown"],
  ["IO", "Connection"],
  ["Integrity", "Constraint"],
  ["InvalidArguments", "Unknown"],
  ["InvalidData", "Unknown"],
  ["InvalidState", "Unknown"],
  ["NotFound", "SqlSyntax"],
  ["NotImplemented", "Unknown"],
  ["Timeout", "StatementTimeout"],
  ["Unauthenticated", "Authentication"],
  ["Unauthorized", "Authorization"],
]);

const classify = (error: SnowflakeError): ReasonKind | undefined => {
  const byVendor =
    error.vendorCode === undefined
      ? undefined
      : vendorCodes.get(error.vendorCode);

  if (byVendor !== undefined) {
    return byVendor;
  }

  if (error.sqlState !== undefined) {
    return (
      sqlStateCodes.get(error.sqlState) ??
      sqlStateClasses.get(error.sqlState.slice(0, 2)) ??
      "Unknown"
    );
  }

  if (error.vendorCode !== undefined) {
    return "Unknown";
  }

  return error.code === undefined ? undefined : adbcStatuses.get(error.code);
};

interface ReasonProps {
  readonly cause: unknown;
  readonly message: string;
  readonly operation: string;
}

const makeReason = (kind: ReasonKind, props: ReasonProps) => {
  switch (kind) {
    case "Authentication": {
      return new AuthenticationError(props);
    }

    case "Authorization": {
      return new AuthorizationError(props);
    }

    case "Connection": {
      return new ConnectionError(props);
    }

    case "Constraint": {
      return new ConstraintError(props);
    }

    case "LockTimeout": {
      return new LockTimeoutError(props);
    }

    case "Serialization": {
      return new SerializationError(props);
    }

    case "SqlSyntax": {
      return new SqlSyntaxError(props);
    }

    case "StatementTimeout": {
      return new StatementTimeoutError(props);
    }

    case "UniqueViolation": {
      // Constraint names live only in native messages, which are never read.
      return new UniqueViolation({ ...props, constraint: "unknown" });
    }

    case "Unknown": {
      return new UnknownError(props);
    }

    default: {
      return kind satisfies never;
    }
  }
};

/** Reason for a failure no rule recognised. */
export type ClassifyFallback = "connection" | "unknown";

/** @since 0.4.0 */
export interface ClassifyOptions {
  /** Put the raw native error on `reason.cause` instead of the sanitized value. */
  readonly exposeRawCause?: boolean | undefined;
  /** Defaults to `unknown`; use `connection` while opening a connection. */
  readonly fallback?: ClassifyFallback | undefined;
}

/**
 * Classify a native ADBC/Snowflake failure. The reason's `cause` is a sanitized
 * `SnowflakeError` unless `exposeRawCause` is set; `message` is generic.
 * @since 0.4.0
 */
export const classifyError = (
  cause: unknown,
  operation: SnowflakeOperationLabel,
  options?: ClassifyOptions
) => {
  const sanitized = fromNativeFailure(cause, operation);

  const kind =
    classify(sanitized) ??
    (options?.fallback === "connection" ? "Connection" : "Unknown");

  return new SqlError({
    reason: makeReason(kind, {
      cause: options?.exposeRawCause === true ? cause : sanitized,
      message: sanitized.message,
      operation,
    }),
  });
};

const isValueKind = Schema.is(ValueKind);

type Fields = ConstructorParameters<typeof SnowflakeError>[0];

type MutableFields = { -readonly [Key in keyof Fields]: Fields[Key] };

/**
 * A bind or decode failure (`SnowflakeTypesError`). The sanitized cause keeps
 * the mapping reason, the parameter or column position, and the value kind;
 * a typed parameter's kind is `typed`, never its Arrow type text. Like a
 * failure with no signal: `UnknownError`, or `ConnectionError` with the
 * `connection` fallback.
 * @since 0.4.0
 */
export const mappingError = (
  error: SnowflakeTypesError,
  operation: SnowflakeOperationLabel,
  options?: ClassifyOptions
) => {
  const fields: MutableFields = {
    mappingReason: error.reason,
    message: `Snowflake ${operation} failed`,
    operation,
  };

  if (error.parameterIndex !== undefined) {
    fields.parameterIndex = error.parameterIndex;
  }

  if (error.columnIndex !== undefined) {
    fields.columnIndex = error.columnIndex;
  }

  if (error.valueKind !== undefined) {
    fields.valueKind = isValueKind(error.valueKind) ? error.valueKind : "typed";
  }

  const sanitized = new SnowflakeError(fields);

  return new SqlError({
    reason: makeReason(
      options?.fallback === "connection" ? "Connection" : "Unknown",
      {
        cause: options?.exposeRawCause === true ? error : sanitized,
        message: sanitized.message,
        operation,
      }
    ),
  });
};

/**
 * A failure whose outcome is unknown, such as a failed COMMIT: it may have
 * taken effect on the server. Whatever the failure classified as (a
 * `ConnectionError` for IO or SQLSTATE 08, a `StatementTimeoutError` for
 * 57014, `closed` at shutdown, …), it becomes an `UnknownError`, which is not
 * retryable, for `operation`: retrying could apply the work twice. The
 * reason's `cause` is kept as it was (sanitized, with its SQLSTATE, vendor
 * code and ADBC status, or raw with `exposeRawCause`).
 * @since 0.4.0
 */
export const outcomeUnknown = (
  error: SqlError,
  operation: SnowflakeOperationLabel
) =>
  new SqlError({
    reason: new UnknownError({
      cause: error.reason.cause,
      message: `Snowflake ${operation} failed`,
      operation,
    }),
  });

/**
 * A failure the driver itself detected (closed client, nested transaction,
 * pool acquire timeout): no native error exists, so `cause` is always a
 * code-less `SnowflakeError`.
 * @since 0.4.0
 */
export const driverError = (
  operation: SnowflakeOperationLabel,
  kind: ClassifyFallback
) => {
  const cause = new SnowflakeError({
    message: `Snowflake ${operation} failed`,
    operation,
  });

  return new SqlError({
    reason: makeReason(kind === "connection" ? "Connection" : "Unknown", {
      cause,
      message: cause.message,
      operation,
    }),
  });
};
