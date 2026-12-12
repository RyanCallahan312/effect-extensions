import { isSqlError } from "effect/sql/SqlError";

import { SessionError } from "./internal/session-error.ts";
import { SnowflakeValueError } from "./internal/values.ts";
import { SnowflakeError } from "./js.ts";
import { SnowflakeTransportError } from "./transport.ts";

export { TraceQueryTag } from "./internal/tracing.ts";

export interface SnowflakeDiagnostics {
  readonly operation: string;
  readonly kind: SessionError["kind"] | SnowflakeTransportError["kind"];
  readonly outcome:
    | "timeout"
    | "rejected"
    | "acknowledgement-unknown"
    | "execution-unknown"
    | "commit-unknown"
    | "overloaded"
    | "failed";
  readonly acknowledgementUnknown?: true;
  readonly queryOutcomeUnknown?: true;
  readonly timedOut?: true;
  readonly code?: string;
  readonly sqlState?: string;
  readonly status?: number;
  /** A SQL API statement identity, available after acknowledgement. */
  readonly statementHandle?: string;
  /** Native connector query identity. SQL API callers can use statementHandle. */
  readonly queryId?: string;
  readonly requestId?: string;
  readonly batchIndex?: number;
  readonly chunkIndex?: number;
  readonly columnIndex?: number;
  readonly decodeSource?: "codec" | "wire";
  readonly parameterIndex?: number;
  readonly partitionIndex?: number;
  readonly rowIndex?: number;
}

const outcomeOf = (
  error: SessionError | SnowflakeTransportError,
  timedOut: boolean
): SnowflakeDiagnostics["outcome"] => {
  if (error instanceof SessionError && error.commitUnknown === true) {
    return "commit-unknown";
  }

  if (error.queryOutcomeUnknown === true) {
    return "execution-unknown";
  }

  if (timedOut) {
    return "timeout";
  }

  if (error.acknowledgementUnknown === true) {
    return "acknowledgement-unknown";
  }

  if (error.kind === "capacity") {
    return "overloaded";
  }

  if (
    error.kind === "statement" ||
    (error.kind === "http" &&
      error.operation !== "partition" &&
      error.operation !== "poll" &&
      error.status !== undefined &&
      error.status >= 400 &&
      error.status < 500)
  ) {
    return "rejected";
  }

  return "failed";
};

const safeId = (id: string | undefined) =>
  id !== undefined && /^[\w-]{1,128}$/u.test(id) ? id : undefined;

const connectionIds = (error: SessionError | SnowflakeTransportError) => {
  const ids: Pick<
    MutableDiagnostics,
    "queryId" | "requestId" | "statementHandle"
  > = {};

  const queryId = safeId(error.queryId);
  const { requestId } = error;

  if (queryId !== undefined) {
    ids.queryId = queryId;

    if (error instanceof SnowflakeTransportError) {
      ids.statementHandle = queryId;
    }
  }

  if (
    requestId !== undefined &&
    /^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/iu.test(requestId)
  ) {
    ids.requestId = requestId;
  }

  return ids;
};

type MutableDiagnostics = {
  -readonly [Key in keyof SnowflakeDiagnostics]: SnowflakeDiagnostics[Key];
};

const indexKeys = [
  "batchIndex",
  "chunkIndex",
  "columnIndex",
  "parameterIndex",
  "partitionIndex",
  "rowIndex",
] as const;

type IndexKey = (typeof indexKeys)[number];

const errorIndexes = (error: Partial<Record<IndexKey, number | undefined>>) => {
  const indexes: Pick<MutableDiagnostics, IndexKey> = {};

  for (const key of indexKeys) {
    const value = error[key];

    if (value !== undefined && Number.isSafeInteger(value) && value >= 0) {
      indexes[key] = value;
    }
  }

  return indexes;
};

const valueDiagnostics = (error: SnowflakeValueError): SnowflakeDiagnostics => {
  const statementHandle = safeId(error.statementHandle);

  return {
    ...errorIndexes(error),
    ...(error.decodeSource !== undefined && {
      decodeSource: error.decodeSource,
    }),
    kind: error.operation === "bind" ? "configuration" : "protocol",
    operation: error.operation,
    outcome: "failed",
    ...(statementHandle !== undefined && { statementHandle }),
  };
};

const transportFields = (error: SessionError | SnowflakeTransportError) => ({
  ...connectionIds(error),
  ...errorIndexes(error),
  ...(error instanceof SessionError &&
    error.decodeSource !== undefined && {
      decodeSource: error.decodeSource,
    }),
  ...(error.queryOutcomeUnknown === true &&
    ({ queryOutcomeUnknown: true } as const)),
});

/** Extract bounded diagnostic fields without copying error messages, causes, or request data. */
export const getSnowflakeDiagnostics = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Accept caught values from JavaScript and TypeScript.
  failure: unknown
): SnowflakeDiagnostics | undefined => {
  const candidate = failure instanceof SnowflakeError ? failure.cause : failure;

  const error = isSqlError(candidate) ? candidate.reason.cause : candidate;

  if (error instanceof SnowflakeValueError) {
    return valueDiagnostics(error);
  }

  if (
    !(error instanceof SessionError || error instanceof SnowflakeTransportError)
  ) {
    return undefined;
  }

  const timedOut =
    error.timedOut === true || error.status === 408 || error.code === "000630";

  const { acknowledgementUnknown, code, kind, operation, sqlState, status } =
    error;

  const diagnostics: MutableDiagnostics = {
    ...transportFields(error),
    kind,
    operation,
    outcome: outcomeOf(error, timedOut),
  };

  if (acknowledgementUnknown === true) {
    diagnostics.acknowledgementUnknown = true;
  }

  if (timedOut) {
    diagnostics.timedOut = true;
  }

  if (code !== undefined && /^\d{1,9}$/u.test(code)) {
    diagnostics.code = code;
  }

  if (sqlState !== undefined && /^[A-Z\d]{5}$/u.test(sqlState)) {
    diagnostics.sqlState = sqlState;
  }

  if (
    status !== undefined &&
    Number.isInteger(status) &&
    status >= 100 &&
    status <= 599
  ) {
    diagnostics.status = status;
  }

  return diagnostics;
};
