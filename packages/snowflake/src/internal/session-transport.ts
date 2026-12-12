import {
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
import {
  FetchHttpClient,
  HttpClient,
  HttpClientError,
  HttpClientRequest,
} from "effect/http";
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
  ChunkBudget,
  ChunkDescriptor,
  chunkBudgetState,
  prepareChunks,
  RowCount,
  StorageHeaders,
} from "./session-chunks.ts";
import type { SessionArrowChunk, SessionChunk } from "./session-chunks.ts";
import { SessionError } from "./session-error.ts";
import {
  parsePending,
  pendingCode,
  pollDelay,
  readWithRetry,
  sessionFailure,
  sessionTimeout,
  SessionQueryId,
} from "./session-polling.ts";
import type { PendingQuery } from "./session-polling.ts";
import {
  decodeQueryStatus,
  isQueryUuid,
  sameQueryId,
  queryMethod,
} from "./session-query-status.ts";
import type { ConnectorQueryId } from "./session-query-status.ts";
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
  correlateQueryFailure,
  failedSubmission,
  Submission,
} from "./session-submission.ts";
import type { SubmissionProgress } from "./session-submission.ts";
import { isCommandStatus, isDmlStatement } from "./statement-result.ts";
import { traceQueryId, traceSubmission } from "./tracing.ts";
import { driverVersion as ClientVersion } from "./version.ts";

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
  readonly remoteRows?: number;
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
}).check(
  Schema.makeFilter((payload) => payload.success || Boolean(payload.code))
);

const sessionExpired = (payload: typeof Envelope.Type) =>
  !payload.success && payload.code === "390112";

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

const EmptyRows = Schema.optionalKey(Schema.NullOr(Schema.Tuple([])));

const ArrowData = Schema.Struct({
  ...ChunkFields,
  queryId: QueryId,
  rowset: EmptyRows,
  rowsetBase64: Schema.optionalKey(Schema.NullOr(Schema.String)),
  rowtype: Schema.optionalKey(Schema.NullOr(Schema.Array(ResultColumn))),
  total: Schema.optionalKey(Schema.Unknown),
});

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

// The HTTP body already belongs to this statement. Check the wire cells in
// place so Schema does not allocate a second nested array before decoding.
const InlineRows = Schema.declare<SessionJsonResult["rows"]>(
  (value): value is SessionJsonResult["rows"] => {
    if (!Array.isArray(value)) {
      return false;
    }

    for (const row of value) {
      if (!Array.isArray(row)) {
        return false;
      }

      for (const cell of row) {
        if (cell !== null && !Predicate.isString(cell)) {
          return false;
        }
      }
    }

    return true;
  }
);

const JsonData = Schema.Struct({
  ...ChunkFields,
  rowset: Schema.optionalKey(Schema.NullOr(InlineRows)),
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
  message: string
) =>
  read.pipe(
    Effect.timeoutOrElse({
      duration,
      orElse: () =>
        Effect.fail(
          new SessionError({
            kind: "transport",
            message,
            operation: "query",
            timedOut: true,
          })
        ),
    })
  );

const unsupportedResult = (queryId?: string) =>
  new SessionError({
    kind: "unsupported",
    message: "Snowflake connector returned an unsupported statement result",
    operation: "query",
    queryId,
  });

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

  if (
    Predicate.isString(data.rowsetBase64) &&
    !(
      data.rowsetBase64 === "" &&
      Array.isArray(data.rowset) &&
      data.rowset.length > 0
    )
  ) {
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
  remoteRows: number,
  allowEmpty: boolean
) => {
  const descriptors = arrow.chunks ?? [];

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

  const remoteRows = descriptors.reduce(
    (rows, chunk) => rows + chunk.rowCount,
    0
  );

  // DML total may count affected rows rather than rows of output.
  const countsRows = !isDmlStatement(statementTypeId);
  const allowEmpty = !countsRows || isCommandStatus(statementTypeId);

  const total =
    countsRows && Schema.is(RowCount)(arrow.total) ? arrow.total : undefined;

  if (
    (countsRows && !Predicate.isNullish(arrow.total) && total === undefined) ||
    !validArrowRowCounts(arrow, total, remoteRows, allowEmpty)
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

  return { ...result, chunks, remoteRows };
});

const jsonCountsRows = (statementTypeId: number | undefined) =>
  !isCommandStatus(statementTypeId) && !isDmlStatement(statementTypeId);

const validJsonTotal = (
  reported: (typeof JsonData.Type)["total"],
  total: number,
  statementTypeId: number | undefined
) =>
  Number.isSafeInteger(total) &&
  (Predicate.isNullish(reported) ||
    !jsonCountsRows(statementTypeId) ||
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
    !validJsonTotal(result.total, total, statementTypeId)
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
  const known = progress.state.queryId;

  if (
    !Predicate.isNullish(queryId) &&
    (verifiedId === undefined ||
      (known !== undefined && !sameQueryId(verifiedId, known)))
  ) {
    return yield* protocolError(
      "query",
      "Snowflake returned a missing or mismatched terminal query ID"
    );
  }

  if (!payload.success) {
    if (!Schema.is(Code)(payload.code)) {
      return yield* protocolError(
        "query",
        "Snowflake returned an invalid statement rejection"
      );
    }

    // An authentication failure while polling says nothing about the
    // execution outcome. Only a correlated statement rejection resolves it.
    if (payload.code.startsWith("39")) {
      if (known === undefined) {
        progress.state =
          verifiedId === undefined
            ? Submission.Refused({})
            : Submission.Unconfirmed({ queryId: verifiedId });
      }
    } else if (known === undefined || verifiedId !== undefined) {
      progress.state = Submission.Rejected({ queryId: known ?? verifiedId });
    } else {
      return yield* protocolError(
        "query",
        "Snowflake returned an uncorrelated statement rejection"
      );
    }

    yield* ensureSuccess(payload, "query");
  }

  if (verifiedId === undefined) {
    return yield* protocolError(
      "query",
      "Snowflake did not acknowledge a query ID"
    );
  }

  progress.state = Submission.Received({ queryId: known ?? verifiedId });
  yield* traceQueryId(verifiedId);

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

  progress.state = Submission.Completed({ queryId });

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
    progress.state = Submission.Completed({ queryId: verifiedId });

    if (!wire.resultIds) {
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

    // Validated once per standalone client or pool, before physical logins.
    const chunkBudget = (yield* ChunkBudget) ?? chunkBudgetState();

    return {
      chunkBudget,
      connectTimeout,
      origin,
      parameters,
      pollingOrigin,
      timeout,
    };
  }
);

export const makeSessionTransport = Effect.fnUntraced(
  function* makeSessionTransport(
    options: SessionTransportOptions,
    prepared?: Effect.Success<ReturnType<typeof validateSessionSettings>>
  ) {
    const { account, auth, username } = options;

    const {
      chunkBudget,
      connectTimeout,
      origin,
      parameters,
      pollingOrigin,
      timeout,
    } = prepared ?? (yield* validateSessionSettings(options));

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

    const dispatch = Effect.fnUntraced(
      function* dispatch(
        request: HttpClientRequest.HttpClientRequest,
        operation: NetworkOperation,
        submission?: QuerySubmission
      ) {
        if (submission !== undefined) {
          submission.progress.requestId = submission.requestId;
          submission.progress.state = Submission.Dispatched({});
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
          Effect.catch(({ reason }) => {
            // Respect status-filtering HttpClients. In particular a denied
            // GET must never turn into a retryable network failure.
            if (
              request.method === "GET" &&
              // @effect-diagnostics-next-line unstableApiUsage:off
              reason instanceof HttpClientError.StatusCodeError &&
              reason.response.status >= 400
            ) {
              return Effect.succeed(reason.response);
            }

            const transport =
              request.method !== "GET" ||
              // @effect-diagnostics-next-line unstableApiUsage:off
              reason instanceof HttpClientError.TransportError;

            return Effect.fail(
              new SessionError({
                acknowledgementUnknown:
                  operation === "cancel" ? true : undefined,
                kind: transport ? "transport" : "protocol",
                message: "Snowflake connector request failed",
                operation,
              })
            );
          })
        );

        if (
          response.status !== 200 &&
          !(operation === "query" && response.status === 202)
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

          const error = new SessionError({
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

          return yield* Effect.fail({
            error,
            retryAfter:
              request.method === "GET"
                ? yield* readRetryAfter(response.headers["retry-after"])
                : undefined,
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

    const send = (
      request: HttpClientRequest.HttpClientRequest,
      operation: NetworkOperation
    ) => dispatch(request, operation).pipe(Effect.mapError(sessionFailure));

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
        : (yield* Clock.monotonicTimeNanos) +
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

      return Clock.monotonicTimeNanos.pipe(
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
      Effect.onError(() =>
        Effect.sync(() => {
          // The credential that required renewal is already expired.
          usable = false;
        })
      ),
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

    const sendQueryRequest = Effect.fnUntraced(
      function* sendQueryRequest(
        request: HttpClientRequest.HttpClientRequest,
        token: Redacted.Redacted<string>,
        access: Effect.Effect<void, SessionError>,
        submission?: QuerySubmission
      ) {
        yield* access;

        const response = yield* dispatch(
          authorize(request, token),
          "query",
          submission
        );

        const retryAfter = yield* readRetryAfter(
          response.headers["retry-after"]
        );

        if (response.status === 202) {
          // A 202 response need not carry the normal success envelope.
          const body = yield* queryBodyTimeout(
            readConnectorJson(response, "query", controlBodyBytes),
            "5 seconds",
            "Snowflake connector pending response body timed out"
          );

          return {
            kind: "pending" as const,
            payload: body,
            retryAfter,
          };
        }

        const payload = yield* queryBodyTimeout(
          read(response, "query"),
          "60 seconds",
          "Snowflake connector result response body timed out"
        );

        return {
          kind: "result" as const,
          payload,
          retryAfter,
        };
      },
      (attempt, request) =>
        readWithRetry(Effect.scoped(attempt), request.method, "query")
    );

    const queryExchange = Effect.fnUntraced(function* queryExchange(
      request: HttpClientRequest.HttpClientRequest,
      submission?: QuerySubmission,
      access: Effect.Effect<void, SessionError> = Effect.void
    ) {
      const token = getSessionToken();

      let exchange = yield* sendQueryRequest(
        request,
        token,
        access,
        submission
      );

      if (
        exchange.kind === "result" &&
        sessionExpired(exchange.payload) &&
        (request.method === "GET" ||
          rejectedBeforeExecution(exchange.payload.data))
      ) {
        // Only an explicit session-expired rejection can replay a submission.
        // The immutable request preserves its original UUID, sequence and body.
        if (submission !== undefined) {
          submission.progress.state = Submission.Refused({});
        }

        if (yield* renewExpired(token, access)) {
          exchange = yield* sendQueryRequest(
            request,
            getSessionToken(),
            access,
            submission
          );
        }
      }

      if (exchange.kind === "result" && sessionExpired(exchange.payload)) {
        usable = false;
      }

      return exchange;
    });

    const controlExchange = Effect.fnUntraced(
      function* controlExchange(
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

        const response = yield* dispatch(authorize(request, token), operation);

        return yield* read(response, operation).pipe(
          Effect.mapError((error) =>
            operation === "cancel"
              ? new SessionError({
                  ...error,
                  acknowledgementUnknown: true,
                  message: error.message,
                })
              : error
          )
        );
      },
      (attempt, request, _token, operation) =>
        readWithRetry(Effect.scoped(attempt), request.method, operation)
    );

    const queryControl = Effect.fnUntraced(function* queryControl(
      request: HttpClientRequest.HttpClientRequest,
      operation: "status" | "cancel"
    ) {
      const token = getSessionToken();
      let payload = yield* controlExchange(request, token, operation);

      if (
        sessionExpired(payload) &&
        (yield* renewExpired(token, gate.checkAccess))
      ) {
        payload = yield* controlExchange(request, getSessionToken(), operation);
      }

      if (sessionExpired(payload)) {
        usable = false;
      }

      yield* ensureSuccess(payload, operation);

      return payload;
    });

    // Acknowledgement alone does not prove the query is terminal.
    const cancelQuery = (queryId: ConnectorQueryId) =>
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

    const getQueryStatus = (queryId: ConnectorQueryId) => {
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
    };

    type QueryExchange = Effect.Success<ReturnType<typeof queryExchange>>;

    const classifySession = Effect.fnUntraced(function* classifySession(
      payload: typeof Envelope.Type,
      describeOnly: boolean
    ) {
      if (!poolable) {
        return;
      }

      const { data } = payload;

      if (
        !isQuerySessionState(data) ||
        !originalSessionContext(credentials.sessionInfo, data)
      ) {
        poolable = false;

        return;
      }

      if (!describeOnly) {
        poolable = reusableStatement(
          data,
          transactionStatement(data) && (yield* gate.isControl),
          payload.success && credentials.autocommit
        );
      }
    });

    const acceptAsyncSubmission = Effect.fnUntraced(
      function* acceptAsyncSubmission(
        exchange: QueryExchange,
        progress: SubmissionProgress
      ) {
        if (exchange.kind === "result" && !pendingCode(exchange.payload.code)) {
          yield* classifySession(exchange.payload, false);
          const queryId = yield* verifyStatementId(exchange.payload, progress);

          if (isQueryUuid(queryId)) {
            progress.state = Submission.Completed({ queryId });

            return queryId.toLowerCase();
          }

          progress.state = Submission.Unconfirmed({ queryId });
        } else {
          const pending = yield* parsePending(exchange.payload, pollingOrigin);

          if (isQueryUuid(pending.queryId)) {
            const queryId = pending.queryId.toLowerCase();
            progress.state = Submission.Detached({ queryId });
            yield* traceQueryId(queryId);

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
      let polls = 0;

      while (true) {
        if (exchange.kind === "result" && !pendingCode(exchange.payload.code)) {
          if (describeOnly !== undefined) {
            yield* classifySession(exchange.payload, describeOnly);
          }

          return yield* complete(exchange.payload, progress);
        }

        pending = yield* parsePending(
          exchange.payload,
          pollingOrigin,
          pending
        ).pipe(
          // A safe query ID can be used to abort even when its supplied URL
          // is unusable. Never replace an earlier acknowledged ID.
          Effect.tapError((error) =>
            Effect.sync(() => {
              if (
                progress.state.queryId === undefined &&
                error.queryId !== undefined
              ) {
                progress.state = Submission.Pending({
                  queryId: error.queryId,
                });
              }
            })
          )
        );
        progress.state = Submission.Pending({ queryId: pending.queryId });
        yield* traceQueryId(pending.queryId);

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

            const progress: SubmissionProgress = {
              state: Submission.Prepared({}),
            };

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
                      orElse: () =>
                        Effect.fail(
                          new SessionError({
                            kind: "transport",
                            message:
                              mode.operation === "transaction"
                                ? "Snowflake transaction control timed out"
                                : "Snowflake connector query timed out",
                            operation: "query",
                            queryId: progress.state.queryId,
                            requestId: progress.requestId,
                            timedOut: true,
                          })
                        ),
                    })
                  );

            return bounded.pipe(
              Effect.onExit((exit) => {
                const { requestId, state } = progress;

                if (mode.operation === "submit") {
                  awaitingAsyncAck = false;

                  if (Submission.$is("Detached")(state)) {
                    // A detached job has no verified final session state.
                    poolable = false;
                    detachedQueries.add(state.queryId);
                  } else if (Exit.isSuccess(exit)) {
                    poolable = false;
                  }
                }

                if (Exit.isSuccess(exit) || requestId === undefined) {
                  return Effect.void;
                }

                const decision = failedSubmission(state, exit.cause);

                if (decision === "settled") {
                  return Effect.void;
                }

                usable = false;

                if (
                  mode.operation === "submit" &&
                  (decision === "unresolved" || decision === "cancel")
                ) {
                  unresolvedAsyncSubmission = true;
                }

                if (decision !== "cancel") {
                  return Effect.void;
                }

                return abort(getSessionToken(), requestId, state.queryId).pipe(
                  Effect.tap((aborted) =>
                    Effect.sync(() => {
                      if (aborted && mode.operation === "submit") {
                        unresolvedAsyncSubmission = false;
                      }
                    })
                  )
                );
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
    ) =>
      statementResult(payload, progress, origin, fetch).pipe(
        Effect.provideService(ChunkBudget, chunkBudget)
      );

    const getResult = Effect.fnUntraced(function* getResult(
      validatedId: ConnectorQueryId
    ) {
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

      const progress: SubmissionProgress = {
        state: Submission.Pending({ queryId }),
      };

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
            if (
              Exit.isSuccess(exit) ||
              Submission.$is("Completed")(progress.state)
            ) {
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
    });

    const query: SessionTransport["query"] = (sqlText, bindings) =>
      run(sqlText, bindings, {
        complete: completeStatement,
        operation: "query",
      });

    const control: SessionTransport["control"] = (sqlText) =>
      run(sqlText, undefined, {
        complete: Effect.fnUntraced(
          function* acknowledgeControl(payload, progress) {
            const queryId = yield* verifyStatementId(payload, progress);
            progress.state = Submission.Completed({ queryId });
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
      cancelQuery: queryMethod("cancel", cancelQuery),
      close: closeSession,
      control,
      describe,
      getQueryStatus: queryMethod("status", getQueryStatus),
      getResult: queryMethod("result", getResult),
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
