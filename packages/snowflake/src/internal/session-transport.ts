import {
  Cause,
  Clock,
  Context,
  Duration,
  Effect,
  Exit,
  Option,
  Predicate,
  Redacted,
  Schema,
  Semaphore,
} from "effect";
import { SecureRandom } from "effect/crypto";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import type { HttpClientResponse } from "effect/http";

import { isAccountIdentifier, snowflakeOrigin } from "../account.ts";
import type { SnowflakeEncodedArrayBinding } from "../insert.ts";
import { CurrentQueryTag } from "../query-tag.ts";
import type {
  SnowflakeCell,
  SnowflakeColumn,
  SnowflakeEncodedBinding,
} from "../values.ts";
import { readBoundedJson } from "./http-json.ts";
import { resultColumn, ResultColumn } from "./result-column.ts";
import { readRetryAfter } from "./retry-after.ts";
import {
  ChunkDescriptor,
  prepareChunks,
  RowCount,
  StorageHeaders,
} from "./session-chunks.ts";
import type { SessionArrowChunk, SessionChunk } from "./session-chunks.ts";
import { SessionError } from "./session-error.ts";
import {
  parsePending,
  pollDelay,
  sessionTimeout,
  SessionQueryId,
} from "./session-polling.ts";
import type { PendingQuery, QueryProgress } from "./session-polling.ts";
import {
  decodeQueryStatus,
  isQueryUuid,
  sameQueryId,
  validateQueryUuid,
} from "./session-query-status.ts";
import { SessionRenewalObserver } from "./session-renewal-observer.ts";
import {
  // oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- A gate is private to each physical session.
  makeSessionReservation,
  transactionControlTimeout,
} from "./session-reservation.ts";
import {
  isQuerySessionState,
  originalSessionContext,
  reusableStatement,
  sessionAutocommit,
  transactionStatement,
} from "./session-state.ts";
import {
  isCommandStatus,
  isDmlStatement,
  SelectStatement,
} from "./statement-result.ts";
import { traceQueryId, traceSubmission } from "./tracing.ts";

interface SubmissionProgress extends QueryProgress {
  requestId?: string;
  responseQueryId?: string;
  awaitingRenewal?: boolean;
  timedOut?: boolean;
}

interface QuerySubmission {
  readonly requestId: string;
  readonly progress: SubmissionProgress;
}

const connectionTimedOut = (
  message = "Snowflake connector connection timed out"
) =>
  Effect.fail(
    new SessionError({
      kind: "transport",
      message,
      operation: "login",
      timedOut: true,
    })
  );

const failedQueryExchange = (error: SessionError) =>
  error.operation === "query" &&
  (error.kind === "transport" ||
    error.kind === "protocol" ||
    error.kind === "http");

const unknownQueryStage = (
  error: SessionError,
  progress: SubmissionProgress
) => {
  if (
    progress.terminal ||
    progress.awaitingRenewal ||
    progress.responseQueryId !== undefined ||
    !failedQueryExchange(error)
  ) {
    return;
  }

  if (progress.acknowledged) {
    return "execution";
  }

  if (
    progress.requestId !== undefined &&
    (error.kind !== "http" || (error.status ?? 0) >= 500)
  ) {
    return "acknowledgement";
  }
};

const correlateQueryFailure = (
  error: SessionError,
  progress: SubmissionProgress,
  mode: "query" | "describe" | "submit" | "transaction"
) => {
  const requestId = error.requestId ?? progress.requestId;
  const queryId = error.queryId ?? progress.queryId ?? progress.responseQueryId;

  const operation = error.operation === "query" ? mode : error.operation;
  const unknownStage = unknownQueryStage(error, progress);

  if (
    requestId === error.requestId &&
    queryId === error.queryId &&
    operation === error.operation &&
    unknownStage === undefined
  ) {
    return error;
  }

  return new SessionError({
    ...error,
    acknowledgementUnknown:
      unknownStage === "acknowledgement" || error.acknowledgementUnknown,
    message: error.message,
    operation,
    queryId,
    queryOutcomeUnknown:
      unknownStage === "execution" || error.queryOutcomeUnknown,
    requestId,
  });
};

export type { SessionArrowChunk, SessionChunk } from "./session-chunks.ts";

export { SessionError } from "./session-error.ts";

export interface SessionTransportOptions {
  readonly account: string;
  readonly username: string;
  readonly host?: string;
  readonly database?: string;
  readonly schema?: string;
  readonly warehouse?: string;
  readonly role?: string;
  /** Snowflake session parameters sent at login. Names are case-insensitive. */
  readonly parameters?: Readonly<Record<string, string | number | boolean>>;
  /** Preferred connector result encoding. The service can return either format. */
  readonly resultFormat?: "arrow" | "json";
  /** Optional local deadline for query submission and polling after acquiring the session permit. */
  readonly queryTimeout?: Duration.Input;
  /** Deadline for credentials and login on each new physical session. */
  readonly connectTimeout?: Duration.Input;
  readonly auth: {
    readonly type: "OAUTH" | "PROGRAMMATIC_ACCESS_TOKEN" | "SNOWFLAKE_JWT";
    readonly token:
      | Redacted.Redacted<string>
      | Effect.Effect<Redacted.Redacted<string>, SessionError>;
  };
}

export interface SessionArrowResult {
  readonly format: "arrow";
  readonly queryId: string;
  /** Inline IPC, which may be empty for zero-row or wholly remote results. */
  readonly bytes: Uint8Array;
  readonly chunks?: readonly SessionArrowChunk[] | undefined;
  readonly columns: readonly SnowflakeColumn[];
  readonly total?: number | undefined;
  readonly statementTypeId?: number | undefined;
}

export interface SessionJsonResult {
  readonly format: "json";
  readonly queryId: string;
  readonly columns: readonly SnowflakeColumn[];
  readonly rows: readonly (readonly SnowflakeCell[])[];
  readonly chunks?: readonly SessionChunk[] | undefined;
  /** Effective number of result rows when external chunks are present. */
  readonly total?: number | undefined;
  readonly statementTypeId?: number | undefined;
}

export type SessionResult = SessionArrowResult | SessionJsonResult;

export interface SessionDescription {
  readonly queryId: string;
  readonly columns: readonly SnowflakeColumn[];
  readonly numberOfBinds?: number;
}

export type ConnectorBindMap = Readonly<
  Record<string, SnowflakeEncodedBinding | SnowflakeEncodedArrayBinding>
>;

interface SessionTransport {
  readonly cancelQuery: (queryId: string) => Effect.Effect<void, SessionError>;
  readonly control: (sqlText: string) => Effect.Effect<void, SessionError>;
  readonly submitAsync: (
    sqlText: string,
    bindings?: ConnectorBindMap
  ) => Effect.Effect<string, SessionError>;
  readonly getResult: (
    queryId: string
  ) => Effect.Effect<SessionResult, SessionError>;
  readonly getQueryStatus: (
    queryId: string
  ) => Effect.Effect<string, SessionError>;
  readonly describe: (
    sqlText: string,
    bindings?: Readonly<Record<string, SnowflakeEncodedBinding>>
  ) => Effect.Effect<SessionDescription, SessionError>;
  /** SQL may execute before the response can be validated as inline Arrow. */
  readonly query: (
    sqlText: string,
    bindings?: ConnectorBindMap
  ) => Effect.Effect<SessionResult, SessionError>;
}

type NetworkOperation =
  | "login"
  | "renew"
  | "query"
  | "status"
  | "cancel"
  | "logout";

const terminalAsyncStatuses = new Set([
  "SUCCESS",
  "FAILED_WITH_ERROR",
  "ABORTED",
  "FAILED_WITH_INCIDENT",
]);

const ClientId = "effect-snowflake";
const ClientVersion = "0.1.0";
const controlBodyBytes = 1024 * 1024;
const resultBodyBytes = 128 * 1024 * 1024;
const inlineArrowBytes = 64 * 1024 * 1024;
const ParameterName = /^[A-Za-z_][A-Za-z\d_]{0,254}$/u;

const DriverParameters = new Set([
  "CLIENT_OUT_OF_BAND_TELEMETRY_ENABLED",
  "CLIENT_SESSION_KEEP_ALIVE",
  "CLIENT_SESSION_KEEP_ALIVE_HEARTBEAT_FREQUENCY",
  "CLIENT_TELEMETRY_ENABLED",
  "MULTI_STATEMENT_COUNT",
]);

const invalidParameters = () =>
  new SessionError({
    kind: "configuration",
    message:
      "Invalid, duplicate, or reserved Snowflake connector session parameter",
    operation: "configure",
  });

const sessionParameters = ({
  parameters,
  resultFormat = "arrow",
}: Pick<SessionTransportOptions, "parameters" | "resultFormat">) =>
  Effect.try({
    catch: invalidParameters,
    try: (): NonNullable<SessionTransportOptions["parameters"]> => {
      const defaults = {
        CLIENT_TELEMETRY_ENABLED: false,
        PYTHON_CONNECTOR_QUERY_RESULT_FORMAT: resultFormat.toUpperCase(),
      };

      if (parameters === undefined) {
        return defaults;
      }

      if (!Predicate.isObject(parameters)) {
        throw invalidParameters();
      }

      const prototype = Object.getPrototypeOf(parameters);

      if (prototype !== null && prototype !== Object.prototype) {
        throw invalidParameters();
      }

      const normalized: Record<string, string | number | boolean> = {};

      for (const key of Reflect.ownKeys(parameters)) {
        if (!Predicate.isString(key) || !ParameterName.test(key)) {
          throw invalidParameters();
        }

        const name = key.toUpperCase();
        const property = Object.getOwnPropertyDescriptor(parameters, key);
        const value: unknown = property?.value;

        if (
          !property?.enumerable ||
          Object.hasOwn(normalized, name) ||
          DriverParameters.has(name) ||
          name === "QUERY_RESULT_FORMAT" ||
          name.endsWith("_QUERY_RESULT_FORMAT") ||
          !(
            Predicate.isString(value) ||
            Predicate.isBoolean(value) ||
            (Predicate.isNumber(value) &&
              Math.abs(value) <= Number.MAX_SAFE_INTEGER)
          )
        ) {
          throw invalidParameters();
        }

        normalized[name] = value;
      }

      return { ...normalized, ...defaults };
    },
  });

const Code = Schema.String.check(Schema.isPattern(/^\d{1,9}$/u));
const SqlState = Schema.String.check(Schema.isPattern(/^[A-Z\d]{5}$/u));

const QueryId = SessionQueryId;

const SessionToken = Schema.String.check(
  Schema.isPattern(/^[\u0021\u0023-\u005B\u005D-\u007E]+$/u)
);

const rejectedBeforeExecution = Schema.is(
  Schema.NullishOr(
    Schema.Struct({
      getResultUrl: Schema.optionalKey(Schema.Null),
      queryId: Schema.optionalKey(Schema.Null),
    })
  )
);

const Envelope = Schema.Struct({
  code: Schema.optionalKey(Schema.NullOr(Schema.String)),
  data: Schema.optionalKey(Schema.Unknown),
  success: Schema.Boolean,
});

const ReportedQuery = Schema.Struct({
  queryId: Schema.optionalKey(Schema.Unknown),
  sqlState: Schema.optionalKey(Schema.Unknown),
});

const HttpDiagnostic = Schema.Struct({
  code: Schema.optionalKey(Schema.Unknown),
  data: Schema.optionalKey(Schema.Unknown),
});

const safeDiagnostic = (payload: typeof HttpDiagnostic.Type) => {
  const diagnostic = Schema.is(ReportedQuery)(payload.data)
    ? payload.data
    : undefined;

  return {
    code: Schema.is(Code)(payload.code) ? payload.code : undefined,
    queryId: Schema.is(QueryId)(diagnostic?.queryId)
      ? diagnostic.queryId
      : undefined,
    sqlState: Schema.is(SqlState)(diagnostic?.sqlState)
      ? diagnostic.sqlState
      : undefined,
  };
};

const LoginData = Schema.Struct({
  masterToken: Schema.optionalKey(Schema.Unknown),
  parameters: Schema.optionalKey(Schema.Unknown),
  sessionInfo: Schema.optionalKey(Schema.Unknown),
  token: SessionToken,
});

const RenewalData = Schema.Struct({
  masterToken: Schema.optionalKey(Schema.Unknown),
  sessionToken: SessionToken,
});

// Only retain a credential that can safely be used in a Snowflake Token header.
const optionalMasterToken = (data: { readonly masterToken?: unknown }) =>
  Schema.is(SessionToken)(data.masterToken)
    ? Redacted.make(data.masterToken)
    : undefined;

const ChunkFields = {
  chunkHeaders: Schema.optionalKey(Schema.NullOr(StorageHeaders)),
  chunks: Schema.optionalKey(Schema.NullOr(Schema.Array(ChunkDescriptor))),
  qrmk: Schema.optionalKey(Schema.NullOr(Schema.String)),
};

const ArrowData = Schema.Struct({
  ...ChunkFields,
  queryId: QueryId,
  rowsetBase64: Schema.optionalKey(Schema.NullOr(Schema.String)),
  rowtype: Schema.optionalKey(Schema.NullOr(Schema.Array(ResultColumn))),
  total: Schema.optionalKey(Schema.Unknown),
});

const EmptyRows = Schema.optionalKey(Schema.NullOr(Schema.Tuple([])));
const EmptyResultText = Schema.optionalKey(Schema.NullOr(Schema.Literal("")));
const EmptyRowCount = Schema.optionalKey(Schema.NullOr(Schema.Literal(0)));

const DescriptionData = Schema.Struct({
  chunks: EmptyRows,
  numberOfBinds: Schema.optionalKey(RowCount),
  queryId: QueryId,
  resultIds: EmptyResultText,
  returned: EmptyRowCount,
  rowset: EmptyRows,
  rowsetBase64: EmptyResultText,
  rowtype: Schema.Array(ResultColumn),
  total: EmptyRowCount,
});

const ResultFormat = Schema.Struct({
  queryResultFormat: Schema.optionalKey(Schema.NullOr(Schema.String)),
  resultIds: Schema.optionalKey(Schema.NullOr(Schema.String)),
  rowset: Schema.optionalKey(Schema.Unknown),
  rowsetBase64: Schema.optionalKey(Schema.Unknown),
  statementTypeId: Schema.optionalKey(Schema.NullOr(Schema.Int)),
});

const JsonData = Schema.Struct({
  ...ChunkFields,
  rowset: Schema.optionalKey(
    Schema.NullOr(Schema.Array(Schema.Array(Schema.NullOr(Schema.String))))
  ),
  rowsetBase64: Schema.optionalKey(Schema.NullOr(Schema.Literal(""))),
  rowtype: Schema.optionalKey(Schema.NullOr(Schema.Array(ResultColumn))),
  total: Schema.optionalKey(Schema.Unknown),
});

const protocolError = (operation: NetworkOperation, message: string) =>
  new SessionError({ kind: "protocol", message, operation });

const readConnectorJson = (
  response: HttpClientResponse.HttpClientResponse,
  operation: NetworkOperation,
  maxBytes: number
) =>
  readBoundedJson(response, maxBytes).pipe(
    Effect.mapError(({ reason }) => {
      if (reason === "unreadable") {
        return new SessionError({
          kind: "transport",
          message: "Snowflake connector response body could not be read",
          operation,
        });
      }

      return protocolError(
        operation,
        reason === "oversized"
          ? "Snowflake connector response exceeded its byte limit"
          : "Snowflake returned invalid connector JSON"
      );
    })
  );

const queryBodyTimeout = <A>(
  read: Effect.Effect<A, SessionError>,
  duration: Duration.Input,
  message: string,
  submission?: QuerySubmission
) =>
  read.pipe(
    Effect.timeoutOrElse({
      duration,
      orElse: () => {
        if (submission !== undefined) {
          submission.progress.timedOut = true;
        }

        return Effect.fail(
          new SessionError({
            kind: "transport",
            message,
            operation: "query",
            timedOut: true,
          })
        );
      },
    })
  );

const unsupportedResult = (queryId?: string) =>
  new SessionError({
    kind: "unsupported",
    message: "Snowflake connector returned an unsupported statement result",
    operation: "query",
    queryId,
  });

const pendingCode = (code: string | null | undefined) =>
  code === "333333" || code === "333334";

const keepsSession = (cause: Cause.Cause<SessionError>) => {
  if (Cause.hasInterrupts(cause) || Cause.hasDies(cause)) {
    return false;
  }

  const error = Option.getOrUndefined(Cause.findErrorOption(cause));

  if (error?.operation !== "query") {
    return false;
  }

  return (
    // A completed response may be unusable to this client without leaving work active.
    (error?.kind === "unsupported" && error.queryId !== undefined) ||
    // Connector auth/session errors use 39xxxx. Keep only confirmed statement failures.
    (error?.kind === "statement" &&
      error.code !== undefined &&
      !error.code.startsWith("39") &&
      /^(?:2[23]|42|57014$)/u.test(error.sqlState ?? ""))
  );
};

const decode = <S extends Schema.Top & { readonly DecodingServices: never }>(
  schema: S,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- The supplied schema validates each response at the HTTP boundary.
  payload: unknown,
  operation: NetworkOperation,
  message: string
) =>
  Schema.decodeUnknownEffect(schema)(payload).pipe(
    Effect.mapError(() => protocolError(operation, message))
  );

const ensureSuccess = (
  payload: typeof Envelope.Type,
  operation: NetworkOperation
) => {
  if (payload.success) {
    return Effect.void;
  }

  return Effect.fail(
    new SessionError({
      ...safeDiagnostic(payload),
      kind: "statement",
      message: "Snowflake rejected the connector request",
      operation,
      status: 200,
    })
  );
};

const formatOf = (data: typeof ResultFormat.Type) => {
  if (!Predicate.isNullish(data.queryResultFormat)) {
    return data.queryResultFormat.toLowerCase();
  }

  if (Predicate.isString(data.rowsetBase64)) {
    return "arrow";
  }

  const statementTypeId = data.statementTypeId ?? undefined;

  if (
    data.rowset !== undefined ||
    isCommandStatus(statementTypeId) ||
    isDmlStatement(statementTypeId)
  ) {
    return "json";
  }
};

const validArrowRowCounts = (
  arrow: typeof ArrowData.Type,
  total: number | undefined,
  allowEmpty: boolean
) => {
  const descriptors = arrow.chunks ?? [];

  const remoteRows = descriptors.reduce(
    (rows, chunk) => rows + chunk.rowCount,
    0
  );

  const hasInline = Boolean(arrow.rowsetBase64);

  if (!Number.isSafeInteger(remoteRows)) {
    return false;
  }

  if (total !== undefined) {
    return hasInline ? remoteRows <= total : remoteRows === total;
  }

  return allowEmpty || hasInline || descriptors.length > 0;
};

// CR and LF accepted by the Base64 decoder only reduce the decoded length.
const inlineArrowSizeUpperBound = (encoded: string) => {
  const padding =
    Number(encoded.endsWith("=")) + Number(encoded.endsWith("=="));

  return Math.floor(encoded.length / 4) * 3 - padding;
};

const arrowResult = Effect.fnUntraced(function* arrowResult(
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Parsed with ArrowData below.
  data: unknown,
  statementTypeId: number | undefined,
  origin: string,
  fetch: typeof globalThis.fetch | undefined
) {
  const arrow = yield* decode(
    ArrowData,
    data,
    "query",
    "Snowflake returned invalid Arrow result metadata"
  );

  const encoded = arrow.rowsetBase64 ?? "";
  const descriptors = arrow.chunks ?? [];
  // DML total may count affected rows rather than rows of output.
  const countsRows = !isDmlStatement(statementTypeId);
  const allowEmpty = !countsRows || isCommandStatus(statementTypeId);

  const total =
    countsRows && Schema.is(RowCount)(arrow.total) ? arrow.total : undefined;

  if (
    (countsRows && !Predicate.isNullish(arrow.total) && total === undefined) ||
    !validArrowRowCounts(arrow, total, allowEmpty)
  ) {
    return yield* protocolError(
      "query",
      "Snowflake returned inconsistent Arrow row counts"
    );
  }

  if (
    Predicate.isNullish(arrow.rowtype) &&
    (!allowEmpty || encoded !== "" || descriptors.length > 0)
  ) {
    return yield* protocolError(
      "query",
      "Snowflake omitted Arrow column metadata"
    );
  }

  if (inlineArrowSizeUpperBound(encoded) > inlineArrowBytes) {
    return yield* protocolError(
      "query",
      "Snowflake inline Arrow exceeded its byte limit"
    );
  }

  const bytes = yield* decode(
    Schema.Uint8ArrayFromBase64,
    encoded,
    "query",
    "Snowflake returned invalid inline Arrow data"
  );

  const result = {
    bytes,
    columns: arrow.rowtype?.map(resultColumn) ?? [],
    format: "arrow" as const,
    queryId: arrow.queryId,
    statementTypeId,
    total,
  };

  if (descriptors.length === 0) {
    return result;
  }

  const chunks = yield* prepareChunks(
    arrow.queryId,
    descriptors,
    origin,
    fetch,
    arrow.chunkHeaders ?? undefined,
    arrow.qrmk ?? undefined
  );

  return { ...result, chunks };
});

const jsonCountsRows = (statementTypeId: number | undefined) =>
  !isCommandStatus(statementTypeId) && !isDmlStatement(statementTypeId);

const validJsonTotal = (
  reported: (typeof JsonData.Type)["total"],
  total: number,
  statementTypeId: number | undefined,
  hasChunks: boolean
) =>
  Number.isSafeInteger(total) &&
  (Predicate.isNullish(reported) ||
    (statementTypeId !== SelectStatement &&
      (!hasChunks || !jsonCountsRows(statementTypeId))) ||
    reported === total);

const jsonResult = Effect.fnUntraced(function* jsonResult(
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Parsed with JsonData below.
  data: unknown,
  queryId: string,
  statementTypeId: number | undefined,
  origin: string,
  fetch: typeof globalThis.fetch | undefined
) {
  const invalid = (message: string) =>
    new SessionError({
      kind: "protocol",
      message,
      operation: "query",
      queryId,
    });

  const result = yield* Schema.decodeUnknownEffect(JsonData)(data).pipe(
    Effect.mapError(() =>
      invalid("Snowflake returned invalid JSON result metadata")
    )
  );

  const columns = result.rowtype?.map(resultColumn) ?? [];
  const rows = result.rowset ?? [];
  const descriptors = result.chunks ?? [];
  const hasChunks = descriptors.length > 0;

  const total = descriptors.reduce(
    (sum, chunk) => sum + chunk.rowCount,
    rows.length
  );

  if (
    (Predicate.isNullish(result.rowset) &&
      result.total !== 0 &&
      !hasChunks &&
      jsonCountsRows(statementTypeId)) ||
    rows.some((row) => row.length !== columns.length) ||
    (hasChunks && columns.length === 0) ||
    !validJsonTotal(result.total, total, statementTypeId, hasChunks)
  ) {
    return yield* invalid("Snowflake returned inconsistent JSON result rows");
  }

  const inline = {
    columns,
    format: "json" as const,
    queryId,
    rows,
    statementTypeId,
  };

  if (!hasChunks) {
    return inline;
  }

  const chunks = yield* prepareChunks(
    queryId,
    descriptors,
    origin,
    fetch,
    result.chunkHeaders ?? undefined,
    result.qrmk ?? undefined
  );

  return { ...inline, chunks, total };
});

const verifyStatementId = Effect.fnUntraced(function* verifyStatementId(
  payload: typeof Envelope.Type,
  progress: SubmissionProgress
) {
  const diagnostic = Schema.is(ReportedQuery)(payload.data)
    ? payload.data
    : undefined;

  const queryId = diagnostic?.queryId;
  const verifiedId = Schema.is(QueryId)(queryId) ? queryId : undefined;

  if (
    (payload.success && verifiedId === undefined) ||
    (!Predicate.isNullish(queryId) &&
      (verifiedId === undefined ||
        (progress.queryId !== undefined &&
          !sameQueryId(verifiedId, progress.queryId))))
  ) {
    return yield* protocolError(
      "query",
      "Snowflake returned a missing or mismatched terminal query ID"
    );
  }

  yield* ensureSuccess(payload, "query");

  if (verifiedId !== undefined) {
    progress.responseQueryId = verifiedId;
    yield* traceQueryId(verifiedId);
  }

  return verifiedId;
});

const describeResult = Effect.fnUntraced(function* describeResult(
  payload: typeof Envelope.Type,
  progress: SubmissionProgress
) {
  yield* verifyStatementId(payload, progress);

  const { numberOfBinds, queryId, rowtype } = yield* decode(
    DescriptionData,
    payload.data,
    "query",
    "Snowflake returned invalid connector description metadata"
  );

  progress.terminal = true;

  const columns = Object.freeze(
    rowtype.map((column) => Object.freeze(resultColumn(column)))
  );

  return Object.freeze(
    numberOfBinds === undefined
      ? { columns, queryId }
      : { columns, numberOfBinds, queryId }
  );
});

type TerminalResult<A> = (
  payload: typeof Envelope.Type,
  progress: SubmissionProgress
) => Effect.Effect<A, SessionError>;

const statementResult = Effect.fnUntraced(function* statementResult(
  payload: typeof Envelope.Type,
  progress: SubmissionProgress,
  origin: string,
  fetch: typeof globalThis.fetch | undefined
) {
  const verifiedId = yield* verifyStatementId(payload, progress);

  const wire = yield* decode(
    ResultFormat,
    payload.data,
    "query",
    "Snowflake returned invalid connector result metadata"
  );

  const statementTypeId = wire.statementTypeId ?? undefined;
  const format = formatOf(wire);

  if (format === "arrow" || format === "json") {
    progress.terminal = true;

    if (!wire.resultIds && verifiedId !== undefined) {
      return format === "arrow"
        ? yield* arrowResult(payload.data, statementTypeId, origin, fetch)
        : yield* jsonResult(
            payload.data,
            verifiedId,
            statementTypeId,
            origin,
            fetch
          );
    }
  }

  return yield* unsupportedResult(verifiedId);
});

const authorize = (
  request: HttpClientRequest.HttpClientRequest,
  token: Redacted.Redacted<string>
) =>
  HttpClientRequest.setHeader(
    request,
    "authorization",
    `Snowflake Token="${Redacted.value(token)}"`
  );

export const validateSessionSettings = Effect.fnUntraced(
  function* validateSessionSettings(
    options: Omit<SessionTransportOptions, "auth">
  ) {
    const { account, username } = options;

    const origin = isAccountIdentifier(account)
      ? snowflakeOrigin(account, options.host)
      : undefined;

    if (
      origin === undefined ||
      !Predicate.isString(username) ||
      username.trim().length === 0 ||
      username.includes("\0") ||
      [options.database, options.role, options.schema, options.warehouse].some(
        (value) =>
          value !== undefined &&
          (!Predicate.isString(value) || value.includes("\0"))
      )
    ) {
      return yield* new SessionError({
        kind: "configuration",
        message:
          "Invalid Snowflake connector account, host or session settings",
        operation: "configure",
      });
    }

    const timeout = yield* sessionTimeout(options.queryTimeout, "query");

    const connectTimeout = yield* sessionTimeout(
      options.connectTimeout,
      "connect"
    );

    const pollingOrigin = origin.toLowerCase();

    if (
      options.resultFormat !== undefined &&
      options.resultFormat !== "arrow" &&
      options.resultFormat !== "json"
    ) {
      return yield* new SessionError({
        kind: "configuration",
        message: "Snowflake connector resultFormat must be arrow or json",
        operation: "configure",
      });
    }

    const parameters = yield* sessionParameters(options);

    return { connectTimeout, origin, parameters, pollingOrigin, timeout };
  }
);

export const makeSessionTransport = Effect.fnUntraced(
  function* makeSessionTransport(options: SessionTransportOptions) {
    const { account, auth, username } = options;

    const { connectTimeout, origin, parameters, pollingOrigin, timeout } =
      yield* validateSessionSettings(options);

    if (
      !Predicate.isObject(auth) ||
      (auth.type !== "OAUTH" &&
        auth.type !== "PROGRAMMATIC_ACCESS_TOKEN" &&
        auth.type !== "SNOWFLAKE_JWT")
    ) {
      return yield* new SessionError({
        kind: "configuration",
        message: "Invalid Snowflake connector authentication",
        operation: "configure",
      });
    }

    const fetch = Context.getOrUndefined(
      yield* Effect.context(),
      FetchHttpClient.Fetch
    );

    const http = yield* HttpClient.HttpClient;

    const suppliedRandom = yield* Effect.serviceOption(
      SecureRandom.SecureRandom
    );

    const random = Option.isSome(suppliedRandom)
      ? suppliedRandom.value
      : yield* SecureRandom.SecureRandom.pipe(
          Effect.provide(SecureRandom.layerWebCrypto)
        );

    let usable = true;
    let poolable = true;
    let sequenceId = 0;
    let awaitingAsyncAck = false;
    let unresolvedAsyncSubmission = false;
    const detachedQueries = new Set<string>();

    // Monitoring bypasses the statement permit and shares only credential renewal.
    const renewalPermit = yield* Semaphore.make(1);
    const observeRenewal = yield* SessionRenewalObserver;

    const send = Effect.fnUntraced(
      function* send(
        request: HttpClientRequest.HttpClientRequest,
        operation: NetworkOperation,
        submission?: QuerySubmission
      ) {
        if (submission !== undefined) {
          submission.progress.requestId = submission.requestId;
          submission.progress.awaitingRenewal = false;
        }

        const response = yield* request.pipe(
          HttpClientRequest.setHeaders({
            accept: "application/snowflake",
            "user-agent": `${ClientId}/${ClientVersion}`,
          }),
          HttpClient.withScope(http).execute,
          Effect.provideService(FetchHttpClient.RequestInit, {
            credentials: "omit",
            redirect: "error",
            referrerPolicy: "no-referrer",
          }),
          Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
          Effect.mapError(
            () =>
              new SessionError({
                acknowledgementUnknown:
                  operation === "cancel" ? true : undefined,
                kind: "transport",
                message: "Snowflake connector request failed",
                operation,
              })
          )
        );

        if (
          response.status !== 200 &&
          !(
            operation === "query" &&
            (response.status === 202 ||
              (request.method === "GET" &&
                (response.status === 429 || response.status === 503)))
          )
        ) {
          const diagnostic = yield* readBoundedJson(
            response,
            controlBodyBytes
          ).pipe(
            Effect.interruptible,
            Effect.timeout("1 second"),
            Effect.option,
            Effect.map(Option.getOrUndefined)
          );

          const details = Schema.is(HttpDiagnostic)(diagnostic)
            ? safeDiagnostic(diagnostic)
            : undefined;

          return yield* new SessionError({
            ...details,
            acknowledgementUnknown:
              operation === "cancel" && response.status >= 500
                ? true
                : undefined,
            kind: "http",
            message: "Snowflake connector returned an unsuccessful HTTP status",
            operation,
            status: response.status,
          });
        }

        return response;
      },
      (effect, request, operation, _submission?: QuerySubmission) =>
        effect.pipe(
          Effect.withSpan(
            request.method === "GET" && operation === "query"
              ? "Snowflake.Connector.poll"
              : `Snowflake.Connector.http.${operation}`
          )
        )
    );

    const read = Effect.fnUntraced(function* read(
      response: HttpClientResponse.HttpClientResponse,
      operation: NetworkOperation
    ) {
      const body = yield* readConnectorJson(
        response,
        operation,
        operation === "query" ? resultBodyBytes : controlBodyBytes
      );

      return yield* decode(
        Envelope,
        body,
        operation,
        "Snowflake returned an invalid connector response"
      );
    });

    const logout = (token: Redacted.Redacted<string>) =>
      Effect.gen(function* logoutSession() {
        usable = false;
        const requestId = yield* random.uuidV4();

        const request = HttpClientRequest.post(`${origin}/session`, {
          urlParams: { delete: "true", requestId },
        });

        const response = yield* send(authorize(request, token), "logout");
        const payload = yield* read(response, "logout");

        yield* ensureSuccess(payload, "logout");
      }).pipe(
        Effect.withSpan("Snowflake.Connector.close"),
        Effect.scoped,
        Effect.interruptible,
        Effect.timeout("5 seconds"),
        // oxlint-disable-next-line promise/prefer-await-to-then -- This catches an Effect failure, not a Promise rejection.
        Effect.catch(() =>
          Effect.logWarning("Snowflake connector logout failed")
        )
      );

    const abortByQueryId = (queryId: string) =>
      HttpClientRequest.post(`${origin}/queries/${queryId}/abort-request`);

    const abort = (
      token: Redacted.Redacted<string>,
      requestId: string,
      queryId?: string
    ) =>
      Effect.gen(function* abortQuery() {
        const request =
          queryId === undefined
            ? yield* HttpClientRequest.post(
                `${origin}/queries/v1/abort-request`
              ).pipe(HttpClientRequest.bodyJson({ requestId }))
            : abortByQueryId(queryId);

        const response = yield* send(authorize(request, token), "cancel");
        const payload = yield* read(response, "cancel");

        yield* ensureSuccess(payload, "cancel");
      }).pipe(
        Effect.scoped,
        Effect.interruptible,
        Effect.timeout("5 seconds"),
        Effect.as(true),
        // oxlint-disable-next-line promise/prefer-await-to-then -- This catches an Effect failure, not a Promise rejection.
        Effect.catch(() =>
          Effect.logWarning("Snowflake connector query abort failed").pipe(
            Effect.as(false)
          )
        )
      );

    const loginDeadline =
      connectTimeout === undefined
        ? undefined
        : (yield* Clock.currentTimeNanos) +
          Duration.toNanosUnsafe(connectTimeout);

    const beforeLoginDeadline = <A, R>(
      effect: Effect.Effect<A, SessionError, R>,
      fallback?: { readonly duration: Duration.Input; readonly message: string }
    ) => {
      if (loginDeadline === undefined) {
        return fallback === undefined
          ? effect
          : effect.pipe(
              Effect.timeoutOrElse({
                duration: fallback.duration,
                orElse: () => connectionTimedOut(fallback.message),
              })
            );
      }

      return Clock.currentTimeNanos.pipe(
        Effect.flatMap((now) => {
          const remaining = loginDeadline - now;

          return remaining <= 0n
            ? connectionTimedOut()
            : effect.pipe(
                Effect.timeoutOrElse({
                  duration: Duration.nanos(remaining),
                  orElse: connectionTimedOut,
                })
              );
        })
      );
    };

    const loginRequest = yield* beforeLoginDeadline(
      Effect.gen(function* buildLoginRequest() {
        const credential = yield* Effect.isEffect(auth.token)
          ? auth.token.pipe(
              Effect.mapError(
                () =>
                  new SessionError({
                    kind: "configuration",
                    message:
                      "Could not acquire a Snowflake connector credential",
                    operation: "login",
                  })
              )
            )
          : Effect.succeed(auth.token);

        const token = Redacted.isRedacted(credential)
          ? Redacted.value(credential)
          : undefined;

        if (!Predicate.isString(token) || token.length === 0) {
          return yield* new SessionError({
            kind: "configuration",
            message: "Missing Snowflake connector credential",
            operation: "login",
          });
        }

        const requestId = yield* random.uuidV4();

        return yield* HttpClientRequest.post(
          `${origin}/session/v1/login-request`,
          {
            headers: {
              client_app_id: ClientId,
              client_app_version: ClientVersion,
            },
            urlParams: {
              databaseName: options.database,
              requestId,
              roleName: options.role,
              schemaName: options.schema,
              warehouse: options.warehouse,
            },
          }
        ).pipe(
          HttpClientRequest.bodyJson({
            data: {
              ACCOUNT_NAME: account,
              AUTHENTICATOR: auth.type,
              CLIENT_APP_ID: ClientId,
              CLIENT_APP_VERSION: ClientVersion,
              LOGIN_NAME: username,
              SESSION_PARAMETERS: parameters,
              TOKEN: token,
            },
          }),
          Effect.mapError(() =>
            protocolError(
              "login",
              "Could not encode the Snowflake connector login"
            )
          )
        );
      })
    );

    const { closeSession, credentials } = yield* Effect.uninterruptibleMask(
      (restore) =>
        Effect.gen(function* acquireSession() {
          const tokens = yield* Effect.gen(function* readLogin() {
            const response = yield* restore(
              beforeLoginDeadline(send(loginRequest, "login"), {
                duration: "30 seconds",
                message: "Snowflake connector login timed out",
              })
            );

            // Once accepted, capture the credential before honoring interruption.
            const payload = yield* beforeLoginDeadline(
              read(response, "login").pipe(Effect.interruptible),
              {
                duration: "5 seconds",
                message: "Snowflake connector login body timed out",
              }
            );

            yield* ensureSuccess(payload, "login");

            const data = yield* decode(
              LoginData,
              payload.data,
              "login",
              "Snowflake did not return a connector session token"
            );

            return {
              autocommit: sessionAutocommit(
                data.parameters,
                parameters.AUTOCOMMIT
              ),
              masterToken: optionalMasterToken(data),
              sessionInfo: data.sessionInfo,
              token: Redacted.make(data.token),
            };
          }).pipe(Effect.scoped);

          // Retirement and the normal scope finalizer share one bounded logout
          // attempt. Server logout cancels detached queries. Keep the remote
          // session alive while any acknowledged job may still be running.
          const close = yield* Effect.cached(
            Effect.sync(() => {
              usable = false;
            }).pipe(
              Effect.andThen(
                renewalPermit.withPermit(
                  Effect.suspend(() =>
                    awaitingAsyncAck ||
                    unresolvedAsyncSubmission ||
                    detachedQueries.size > 0
                      ? Effect.void
                      : logout(tokens.token)
                  )
                )
              )
            )
          );

          const releaseSession = Effect.uninterruptible(close);
          yield* Effect.addFinalizer(() => releaseSession);

          return { closeSession: releaseSession, credentials: tokens };
        })
    );

    const getSessionToken = () => credentials.token;

    const gate = yield* makeSessionReservation(
      () =>
        protocolError(
          "query",
          "Snowflake connector session reservation is unavailable"
        ),
      closeSession,
      Effect.suspend(() => {
        if (!usable) {
          return Effect.fail(
            new SessionError({
              kind: "protocol",
              message: "Snowflake connector session is closed",
              operation: "transaction",
            })
          );
        }

        return detachedQueries.size === 0
          ? Effect.void
          : Effect.fail(
              new SessionError({
                kind: "unsupported",
                message:
                  "Snowflake connector cannot begin a transaction while detached statements are unresolved",
                operation: "transaction",
              })
            );
      })
    );

    const renew = Effect.fnUntraced(
      function* renew(masterToken: Redacted.Redacted<string>) {
        const requestId = yield* random.uuidV4();

        const request = yield* HttpClientRequest.post(
          `${origin}/session/token-request`,
          {
            urlParams: { requestId },
          }
        ).pipe(
          HttpClientRequest.bodyJson({
            oldSessionToken: Redacted.value(credentials.token),
            requestType: "RENEW",
          }),
          Effect.mapError(() =>
            protocolError(
              "renew",
              "Could not encode the Snowflake session renewal"
            )
          )
        );

        const response = yield* send(authorize(request, masterToken), "renew");
        const payload = yield* read(response, "renew");
        yield* ensureSuccess(payload, "renew");

        const data = yield* decode(
          RenewalData,
          payload.data,
          "renew",
          "Snowflake returned invalid session renewal credentials"
        );

        credentials.token = Redacted.make(data.sessionToken);
        credentials.masterToken = optionalMasterToken(data);
      },
      Effect.scoped,
      Effect.timeoutOrElse({
        duration: "30 seconds",
        orElse: () =>
          Effect.fail(
            protocolError("renew", "Snowflake session renewal timed out")
          ),
      }),
      Effect.tap(() => Effect.sync(() => observeRenewal("success"))),
      Effect.tapError(() => Effect.sync(() => observeRenewal("failure")))
    );

    const renewExpired = (
      sentToken: Redacted.Redacted<string>,
      checkAccess: Effect.Effect<void, SessionError> = Effect.void
    ) =>
      renewalPermit.withPermit(
        checkAccess.pipe(
          Effect.andThen(
            Effect.suspend(() => {
              if (!usable) {
                return Effect.fail(
                  protocolError(
                    "renew",
                    "Snowflake connector session is closed"
                  )
                );
              }

              if (sentToken !== getSessionToken()) {
                return Effect.succeed(true);
              }

              const { masterToken } = credentials;

              return masterToken === undefined
                ? Effect.succeed(false)
                : renew(masterToken).pipe(Effect.as(true));
            })
          )
        )
      );

    const sendQueryRequest = Effect.fnUntraced(function* sendQueryRequest(
      request: HttpClientRequest.HttpClientRequest,
      token: Redacted.Redacted<string>,
      submission?: QuerySubmission
    ) {
      const response = yield* send(
        authorize(request, token),
        "query",
        submission
      );

      const retryAfter = yield* readRetryAfter(response.headers["retry-after"]);

      if (response.status === 429 || response.status === 503) {
        return {
          kind: "throttled" as const,
          retryAfter,
          status: response.status,
        };
      }

      if (response.status === 202) {
        // A 202 response need not carry the normal success envelope.
        const body = yield* queryBodyTimeout(
          readConnectorJson(response, "query", controlBodyBytes),
          "5 seconds",
          "Snowflake connector pending response body timed out",
          submission
        );

        return {
          kind: "pending" as const,
          payload: body,
          retryAfter,
          status: 202 as const,
        };
      }

      const payload = yield* queryBodyTimeout(
        read(response, "query"),
        "60 seconds",
        "Snowflake connector result response body timed out",
        submission
      );

      return {
        kind: "result" as const,
        payload,
        retryAfter,
        status: 200 as const,
      };
    }, Effect.scoped);

    const queryExchange = Effect.fnUntraced(function* queryExchange(
      request: HttpClientRequest.HttpClientRequest,
      submission?: QuerySubmission,
      access: Effect.Effect<void, SessionError> = Effect.void
    ) {
      yield* access;
      const token = getSessionToken();
      const exchange = yield* sendQueryRequest(request, token, submission);

      if (
        exchange.kind === "result" &&
        !exchange.payload.success &&
        exchange.payload.code === "390112" &&
        (credentials.masterToken !== undefined ||
          token !== getSessionToken()) &&
        (request.method === "GET" ||
          rejectedBeforeExecution(exchange.payload.data))
      ) {
        // Only an explicit session-expired rejection can replay a submission.
        // The immutable request preserves its original UUID, sequence and body.
        if (submission !== undefined) {
          submission.progress.awaitingRenewal = true;
        }

        if (yield* renewExpired(token, access)) {
          yield* access;

          return yield* sendQueryRequest(
            request,
            getSessionToken(),
            submission
          );
        }
      }

      return exchange;
    });

    const controlExchange = Effect.fnUntraced(function* controlExchange(
      request: HttpClientRequest.HttpClientRequest,
      token: Redacted.Redacted<string>,
      operation: "status" | "cancel"
    ) {
      yield* gate.checkAccess;

      if (!usable) {
        return yield* protocolError(
          operation,
          "Snowflake connector session is closed"
        );
      }

      const response = yield* send(authorize(request, token), operation);

      return yield* read(response, operation);
    }, Effect.scoped);

    const queryControl = Effect.fnUntraced(function* queryControl(
      request: HttpClientRequest.HttpClientRequest,
      operation: "status" | "cancel"
    ) {
      const token = getSessionToken();
      let payload = yield* controlExchange(request, token, operation);

      if (
        !payload.success &&
        payload.code === "390112" &&
        (yield* renewExpired(token, gate.checkAccess))
      ) {
        payload = yield* controlExchange(request, getSessionToken(), operation);
      }

      yield* ensureSuccess(payload, operation);

      return payload;
    });

    // Acknowledgement alone does not prove the query is terminal.
    const cancelQuery: SessionTransport["cancelQuery"] = (value) =>
      validateQueryUuid(value, "cancel").pipe(
        Effect.flatMap((queryId) =>
          queryControl(abortByQueryId(queryId), "cancel").pipe(
            Effect.asVoid,
            Effect.timeoutOrElse({
              duration: "5 seconds",
              orElse: () =>
                Effect.fail(
                  new SessionError({
                    acknowledgementUnknown: true,
                    kind: "transport",
                    message: "Snowflake connector cancellation timed out",
                    operation: "cancel",
                    timedOut: true,
                  })
                ),
            }),
            Effect.mapError(
              // oxlint-disable-next-line promise/prefer-await-to-callbacks -- This maps the typed Effect failure channel.
              (error) =>
                new SessionError({
                  ...error,
                  message: error.message,
                  operation: "cancel",
                  queryId,
                })
            )
          )
        )
      );

    const readStatus = Effect.fnUntraced(function* readStatus(queryId: string) {
      const requestGuid = yield* random.uuidV4();

      const request = HttpClientRequest.get(
        `${origin}/monitoring/queries/${queryId}`,
        {
          urlParams: { request_guid: requestGuid },
        }
      );

      const payload = yield* queryControl(request, "status");

      const status = yield* decodeQueryStatus(queryId, payload.data);

      if (terminalAsyncStatuses.has(status)) {
        detachedQueries.delete(queryId.toLowerCase());
      }

      return status;
    });

    const getQueryStatus: SessionTransport["getQueryStatus"] = (value) =>
      validateQueryUuid(value).pipe(
        Effect.flatMap((queryId) => {
          const lookup = readStatus(queryId).pipe(
            Effect.mapError(
              // oxlint-disable-next-line promise/prefer-await-to-callbacks -- This maps the typed Effect failure channel.
              (error) =>
                new SessionError({
                  ...error,
                  message: error.message,
                  operation: "status",
                  queryId,
                })
            )
          );

          return timeout === undefined
            ? lookup
            : lookup.pipe(
                Effect.timeoutOrElse({
                  duration: timeout,
                  orElse: () =>
                    Effect.fail(
                      new SessionError({
                        kind: "transport",
                        message: "Snowflake connector query status timed out",
                        operation: "status",
                        queryId,
                        timedOut: true,
                      })
                    ),
                })
              );
        })
      );

    type QueryExchange = Effect.Success<ReturnType<typeof queryExchange>>;

    const acceptsPendingAck = Schema.is(
      Schema.Struct({
        code: Schema.optionalKey(
          Schema.NullOr(Schema.Literals(["333333", "333334"]))
        ),
        success: Schema.optionalKey(Schema.Boolean),
      })
    );

    const acceptAsyncSubmission = Effect.fnUntraced(
      function* acceptAsyncSubmission(
        exchange: QueryExchange,
        progress: SubmissionProgress
      ) {
        if (exchange.kind === "throttled") {
          return yield* new SessionError({
            kind: "http",
            message:
              "Snowflake connector did not acknowledge the async submission",
            operation: "query",
            status: exchange.status,
          });
        }

        if (exchange.kind === "result" && !pendingCode(exchange.payload.code)) {
          if (
            !exchange.payload.success &&
            exchange.payload.code === "390112" &&
            rejectedBeforeExecution(exchange.payload.data)
          ) {
            progress.awaitingRenewal = true;
          }

          const queryId = yield* verifyStatementId(exchange.payload, progress);

          if (isQueryUuid(queryId)) {
            progress.terminal = true;

            return queryId.toLowerCase();
          }
        } else {
          if (
            exchange.kind === "pending" &&
            (!acceptsPendingAck(exchange.payload) ||
              (exchange.payload.success === false &&
                !pendingCode(exchange.payload.code)))
          ) {
            return yield* protocolError(
              "query",
              "Snowflake returned an invalid async acknowledgement"
            );
          }

          const pending = yield* parsePending(
            exchange.payload,
            pollingOrigin,
            {}
          );

          yield* traceQueryId(pending.queryId);

          if (isQueryUuid(pending.queryId)) {
            const queryId = pending.queryId.toLowerCase();
            progress.queryId = queryId;
            progress.acknowledged = true;

            return queryId;
          }
        }

        return yield* protocolError(
          "query",
          "Snowflake returned an invalid async query UUID"
        );
      }
    );

    type StatementMode<A> =
      | {
          readonly operation: "query" | "describe" | "transaction";
          readonly complete: TerminalResult<A>;
        }
      | {
          readonly operation: "submit";
          readonly accept: (
            exchange: QueryExchange,
            progress: SubmissionProgress
          ) => Effect.Effect<A, SessionError>;
        };

    const awaitQuery = Effect.fnUntraced(function* awaitQuery<A>(
      initial: ReturnType<typeof queryExchange>,
      progress: SubmissionProgress,
      complete: TerminalResult<A>,
      describeOnly?: boolean,
      knownResult?: PendingQuery,
      access?: Effect.Effect<void, SessionError>
    ) {
      let exchange = yield* initial;
      let pending = knownResult;
      let consecutiveThrottles = 0;
      let polls = 0;

      while (true) {
        if (exchange.kind === "result" && !pendingCode(exchange.payload.code)) {
          const { data } = exchange.payload;

          if (describeOnly !== undefined && poolable) {
            if (isQuerySessionState(data)) {
              const managedControl =
                !describeOnly &&
                transactionStatement(data) &&
                (yield* gate.isControl);

              poolable =
                originalSessionContext(credentials.sessionInfo, data) &&
                (describeOnly ||
                  reusableStatement(
                    data,
                    managedControl,
                    exchange.payload.success && credentials.autocommit
                  ));
            } else {
              poolable = false;
            }
          }

          return yield* complete(exchange.payload, progress);
        }

        if (exchange.kind === "throttled") {
          consecutiveThrottles += 1;

          if (pending === undefined || consecutiveThrottles > 3) {
            return yield* new SessionError({
              kind: "http",
              message: "Snowflake connector status polling was throttled",
              operation: "query",
              queryId: progress.queryId,
              status: exchange.status,
            });
          }
        } else {
          pending = yield* parsePending(
            exchange.payload,
            pollingOrigin,
            progress,
            pending
          );
          yield* traceQueryId(pending.queryId);
          consecutiveThrottles = 0;
        }

        const delay = pollDelay(polls, exchange.retryAfter);

        if (!Duration.isZero(delay)) {
          yield* Effect.sleep(delay);
        }

        exchange = yield* queryExchange(
          HttpClientRequest.get(pending.url),
          undefined,
          access
        );
        polls += 1;
      }
    });

    const execute = Effect.fnUntraced(function* execute<A>(
      progress: SubmissionProgress,
      sqlText: string,
      bindings: ConnectorBindMap | undefined,
      mode: StatementMode<A>
    ) {
      const queryTag = yield* CurrentQueryTag;

      if (queryTag !== undefined && !Predicate.isString(queryTag)) {
        return yield* new SessionError({
          kind: "configuration",
          message: "Invalid Snowflake query tag",
          operation: "configure",
        });
      }

      const requestId = yield* random.uuidV4();
      yield* traceSubmission(requestId, queryTag);
      const querySubmissionTime = yield* Clock.currentTimeMillis;
      sequenceId += 1;

      const statementParameters =
        queryTag === undefined
          ? { MULTI_STATEMENT_COUNT: 1 }
          : { MULTI_STATEMENT_COUNT: 1, QUERY_TAG: queryTag };

      const request = yield* HttpClientRequest.post(
        `${origin}/queries/v1/query-request`,
        { urlParams: { requestId } }
      ).pipe(
        HttpClientRequest.bodyJson({
          asyncExec: mode.operation === "submit",
          bindings,
          describeOnly: mode.operation === "describe" ? true : undefined,
          parameters: statementParameters,
          querySubmissionTime,
          sequenceId,
          sqlText,
        }),
        Effect.mapError(() =>
          protocolError(
            "query",
            "Could not encode the Snowflake connector query"
          )
        )
      );

      const exchange = queryExchange(request, { progress, requestId });

      if (mode.operation === "submit") {
        return yield* mode.accept(yield* exchange, progress);
      }

      return yield* awaitQuery(
        exchange,
        progress,
        mode.complete,
        mode.operation === "describe"
      );
    });

    const run = <A>(
      sqlText: string,
      bindings: ConnectorBindMap | undefined,
      mode: StatementMode<A>
    ) => {
      const deadline =
        mode.operation === "transaction"
          ? Duration.min(
              timeout ?? transactionControlTimeout,
              transactionControlTimeout
            )
          : timeout;

      return gate
        .run(
          Effect.suspend(() => {
            if (!usable) {
              return Effect.fail(
                protocolError("query", "Snowflake connector session is closed")
              );
            }

            const progress: SubmissionProgress = {};

            const execution = execute(progress, sqlText, bindings, mode);

            const guarded =
              mode.operation === "submit"
                ? gate.checkAsyncSubmission.pipe(
                    Effect.andThen(
                      Effect.sync(() => {
                        awaitingAsyncAck = true;
                      })
                    ),
                    Effect.andThen(execution)
                  )
                : execution;

            const bounded =
              deadline === undefined
                ? guarded
                : (mode.operation === "transaction"
                    ? Effect.interruptible(guarded)
                    : guarded
                  ).pipe(
                    Effect.timeoutOrElse({
                      duration: deadline,
                      orElse: () => {
                        progress.timedOut = true;

                        return Effect.fail(
                          new SessionError({
                            kind: "transport",
                            message:
                              mode.operation === "transaction"
                                ? "Snowflake transaction control timed out"
                                : "Snowflake connector query timed out",
                            operation: "query",
                            queryId: progress.queryId,
                            requestId: progress.requestId,
                            timedOut: true,
                          })
                        );
                      },
                    })
                  );

            return bounded.pipe(
              Effect.onExit((exit) => {
                if (mode.operation === "submit") {
                  awaitingAsyncAck = false;

                  if (Exit.isSuccess(exit)) {
                    // The acknowledgement carries no verified final session state.
                    poolable = false;

                    if (!progress.terminal && progress.queryId !== undefined) {
                      detachedQueries.add(progress.queryId.toLowerCase());
                    }
                  }
                }

                if (
                  Exit.isSuccess(exit) ||
                  progress.terminal ||
                  progress.requestId === undefined ||
                  keepsSession(exit.cause)
                ) {
                  return Effect.void;
                }

                usable = false;

                if (mode.operation === "submit" && !progress.awaitingRenewal) {
                  unresolvedAsyncSubmission = true;
                }

                if (
                  progress.queryId !== undefined ||
                  (!progress.awaitingRenewal &&
                    (progress.timedOut || Cause.hasInterrupts(exit.cause)))
                ) {
                  return abort(
                    getSessionToken(),
                    progress.requestId,
                    progress.queryId
                  ).pipe(
                    Effect.tap((aborted) =>
                      Effect.sync(() => {
                        if (aborted && mode.operation === "submit") {
                          unresolvedAsyncSubmission = false;
                        }
                      })
                    )
                  );
                }

                return Effect.void;
              }),
              // oxlint-disable-next-line promise/prefer-await-to-callbacks -- This transforms the typed Effect failure channel after cleanup.
              Effect.mapError((error) =>
                correlateQueryFailure(error, progress, mode.operation)
              )
            );
          })
        )
        .pipe(
          Effect.withSpan(`Snowflake.Connector.statement.${mode.operation}`)
        );
    };

    const completeStatement: TerminalResult<SessionResult> = (
      payload,
      progress
    ) => statementResult(payload, progress, origin, fetch);

    const getResult: SessionTransport["getResult"] = Effect.fnUntraced(
      function* getResult(value) {
        const validatedId = yield* validateQueryUuid(value, "result");
        const queryId = validatedId.toLowerCase();
        const requestGuid = yield* random.uuidV4();

        const pending = {
          queryId,
          url: `${origin}/queries/${queryId}/result?request_guid=${requestGuid}`,
        };

        const access = gate.checkAccess.pipe(
          Effect.andThen(
            Effect.suspend(() =>
              usable
                ? Effect.void
                : Effect.fail(
                    protocolError(
                      "query",
                      "Snowflake connector session is closed"
                    )
                  )
            )
          )
        );

        const progress: SubmissionProgress = { queryId };

        const lookup = awaitQuery(
          queryExchange(HttpClientRequest.get(pending.url), undefined, access),
          progress,
          completeStatement,
          undefined,
          pending,
          access
        ).pipe(
          Effect.onExit((exit) =>
            Effect.sync(() => {
              if (Exit.isSuccess(exit) || progress.terminal) {
                detachedQueries.delete(queryId);
              }
            })
          ),
          Effect.mapError(
            // oxlint-disable-next-line promise/prefer-await-to-callbacks -- This maps a typed Effect failure.
            (error) =>
              new SessionError({
                ...error,
                message: error.message,
                operation: "result",
                queryId,
              })
          )
        );

        return yield* timeout === undefined
          ? lookup
          : lookup.pipe(
              Effect.timeoutOrElse({
                duration: timeout,
                orElse: () =>
                  Effect.fail(
                    new SessionError({
                      kind: "transport",
                      message: "Snowflake connector result retrieval timed out",
                      operation: "result",
                      queryId,
                      timedOut: true,
                    })
                  ),
              })
            );
      }
    );

    const query: SessionTransport["query"] = (sqlText, bindings) =>
      run(sqlText, bindings, {
        complete: completeStatement,
        operation: "query",
      });

    const control: SessionTransport["control"] = (sqlText) =>
      run(sqlText, undefined, {
        complete: Effect.fnUntraced(
          function* acknowledgeControl(payload, progress) {
            yield* verifyStatementId(payload, progress);
            progress.terminal = true;
          }
        ),
        operation: "transaction",
      });

    const describe: SessionTransport["describe"] = (sqlText, bindings) =>
      run(sqlText, bindings, {
        complete: describeResult,
        operation: "describe",
      });

    const submitAsync: SessionTransport["submitAsync"] = (sqlText, bindings) =>
      run(sqlText, bindings, {
        accept: acceptAsyncSubmission,
        operation: "submit",
      });

    return {
      cancelQuery,
      close: closeSession,
      control,
      describe,
      getQueryStatus,
      getResult,
      query,
      reservation: gate.reservation,
      reusable: Effect.sync(
        () =>
          usable && poolable && !awaitingAsyncAck && detachedQueries.size === 0
      ),
      submitAsync,
    };
  }
);
