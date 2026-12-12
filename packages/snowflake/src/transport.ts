import {
  Clock,
  Data,
  Duration,
  Effect,
  Exit,
  Option,
  Predicate,
  Redacted,
  Ref,
  Schedule,
  Schema,
  Stream,
} from "effect";
import { SecureRandom } from "effect/crypto";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import type { HttpClientResponse } from "effect/http";

import { readBoundedJson } from "./internal/http-json.ts";
import { resultColumn, ResultColumn } from "./internal/result-column.ts";
import { readRetryAfter } from "./internal/retry-after.ts";
import { traceQueryId, traceSubmission } from "./internal/tracing.ts";
import { driverVersion } from "./internal/version.ts";
import { CurrentQueryTag } from "./query-tag.ts";
import type {
  SnowflakeCell,
  SnowflakeColumn,
  SnowflakeEncodedBinding,
} from "./values.ts";

export type SnowflakeTokenType =
  | "OAUTH"
  | "KEYPAIR_JWT"
  | "PROGRAMMATIC_ACCESS_TOKEN";

export interface SnowflakeTransportOptions {
  readonly url: string;
  readonly async?: boolean | undefined;
  readonly token:
    | Redacted.Redacted<string>
    | Effect.Effect<Redacted.Redacted<string>, SnowflakeTransportError>;
  readonly tokenType?: SnowflakeTokenType | undefined;
  readonly pollInterval?: Duration.Input | undefined;
  /** Overall local SQL API deadline. Numbers are milliseconds. */
  readonly queryTimeout?: Duration.Input | undefined;
}

export interface SnowflakeStatement {
  readonly statement: string;
  readonly bindings?:
    | Readonly<Record<string, SnowflakeEncodedBinding>>
    | undefined;
  readonly database?: string | undefined;
  readonly schema?: string | undefined;
  readonly warehouse?: string | undefined;
  readonly role?: string | undefined;
  readonly timeout?: number | undefined;
  readonly parameters?: Readonly<Record<string, string>> | undefined;
}

export interface SnowflakeSubmission {
  readonly requestId: string;
  readonly retry?: boolean | undefined;
}

const applyQueryTag = (
  statement: SnowflakeStatement,
  tag: string | undefined
): SnowflakeStatement => {
  if (tag === undefined) {
    return statement;
  }

  const parameters = Object.fromEntries(
    Object.entries(statement.parameters ?? {}).filter(
      ([key]) => key.toLowerCase() !== "query_tag"
    )
  );

  return { ...statement, parameters: { ...parameters, query_tag: tag } };
};

export type SnowflakePartition = readonly (readonly SnowflakeCell[])[];

export interface SnowflakeRawBatch {
  readonly columns: readonly SnowflakeColumn[];
  readonly partitionCount: number;
  readonly partitionIndex: number;
  readonly rows: SnowflakePartition;
  readonly statementHandle: string;
}

export interface SnowflakeResultSet {
  readonly queryId: string;
  readonly rowType: readonly SnowflakeColumn[];
  readonly rows: SnowflakePartition;
  readonly partitionCount: number;
  readonly fetchPartition: (
    index: number
  ) => Effect.Effect<SnowflakePartition, SnowflakeTransportError>;
}

type ResultMetadata = Pick<
  SnowflakeRawBatch,
  "columns" | "partitionCount" | "statementHandle"
>;

type FetchPartition = SnowflakeResultSet["fetchPartition"];

interface ParsedResult {
  readonly firstRows: SnowflakePartition;
  readonly metadata: ResultMetadata;
  readonly fetchTail: FetchPartition;
}

type Operation = "configure" | "submit" | "poll" | "partition" | "cancel";

interface ResultRequest {
  readonly deadline: bigint | undefined;
  readonly requestId?: string | undefined;
}

export class SnowflakeTransportError extends Data.TaggedError(
  "SnowflakeTransportError"
)<{
  readonly operation: Operation;
  readonly kind:
    | "configuration"
    | "transport"
    | "http"
    | "protocol"
    | "statement";
  readonly message: string;
  readonly status?: number | undefined;
  readonly code?: string | undefined;
  readonly sqlState?: string | undefined;
  readonly queryId?: string | undefined;
  readonly requestId?: string | undefined;
  readonly retryAfter?: Duration.Duration | undefined;
  readonly partitionIndex?: number | undefined;
  readonly timedOut?: true;
  readonly acknowledgementUnknown?: true | undefined;
  readonly queryOutcomeUnknown?: true | undefined;
}> {}

const StatementsPath = "/api/v2/statements";
const controlBodyBytes = 1024 * 1024;
const resultBodyBytes = 128 * 1024 * 1024;
const Handle = Schema.String.check(Schema.isPattern(/^[a-zA-Z0-9_-]{1,128}$/u));
const isHandle = Schema.is(Handle);
const Status = Schema.Struct({ statementHandle: Handle });
const isStatus = Schema.is(Status);

const isTokenType = Schema.is(
  Schema.Literals(["OAUTH", "KEYPAIR_JWT", "PROGRAMMATIC_ACCESS_TOKEN"])
);

const readToken = Option.liftThrowable(
  (credential: Redacted.Redacted<unknown>) =>
    Redacted.isRedacted(credential) ? Redacted.value(credential) : undefined
);

const tokenValue = (credential: Redacted.Redacted<unknown>) => {
  const value = Option.getOrUndefined(readToken(credential));

  return Predicate.isString(value) && /^[!-~]+$/u.test(value)
    ? value
    : undefined;
};

const RunningStatus = Schema.Struct({
  code: Schema.Literal("333334"),
  statementHandle: Handle,
});

const isRunningStatus = Schema.is(RunningStatus);

const Submission = Schema.Struct({
  requestId: Schema.String.check(Schema.isGUID()),
  retry: Schema.optional(Schema.Boolean),
});

const validateSubmission = Schema.is(Submission);

const VendorCode = Schema.String.check(Schema.isPattern(/^\d{1,9}$/u));
const SqlState = Schema.String.check(Schema.isPattern(/^[A-Z\d]{5}$/u));

const Diagnostic = Schema.Struct({
  code: Schema.optionalKey(Schema.Unknown),
  sqlState: Schema.optionalKey(Schema.Unknown),
  statementHandle: Schema.optionalKey(Schema.Unknown),
});

const RetryFailure = Schema.Struct({
  code: VendorCode,
  data: Schema.optionalKey(Schema.Null),
  resultSetMetaData: Schema.optionalKey(Schema.Never),
  sqlState: SqlState,
  statementHandle: Handle,
  statementHandles: Schema.optionalKey(Schema.Never),
});

const isRetryFailure = Schema.is(RetryFailure);

const Partition = Schema.Struct({
  data: Schema.Unknown,
  statementHandle: Schema.optionalKey(Handle),
});

const Result = Schema.Struct({
  ...Partition.fields,
  code: Schema.optionalKey(Schema.String),
  resultSetMetaData: Schema.Struct({
    numRows: Schema.optionalKey(
      Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))
    ),
    partitionInfo: Schema.optionalKey(
      Schema.Array(
        Schema.Struct({
          rowCount: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
        })
      )
    ),
    rowType: Schema.Array(ResultColumn),
  }),
  statementHandle: Handle,
});

const Batch = Schema.Struct({
  statementHandle: Schema.optionalKey(Handle),
  statementHandles: Schema.Array(Handle),
});

const validRows = (data: unknown, width: number): data is SnowflakePartition =>
  Array.isArray(data) &&
  data.every(
    (row) =>
      Array.isArray(row) &&
      row.length === width &&
      row.every((cell) => cell === null || Predicate.isString(cell))
  );

interface ResponsePayload {
  readonly body: unknown;
}

const protocolError = (
  operation: Operation,
  message: string,
  queryId?: string
) =>
  new SnowflakeTransportError({
    kind: "protocol",
    message,
    operation,
    queryId,
  });

const configurationError = (
  operation: Operation,
  message: string,
  queryId?: string
) =>
  new SnowflakeTransportError({
    kind: "configuration",
    message,
    operation,
    queryId,
  });

const localTimeout = (
  operation: Operation,
  queryId?: string,
  requestId?: string,
  dispatched?: boolean
) =>
  new SnowflakeTransportError({
    acknowledgementUnknown: dispatched ? true : undefined,
    kind: "transport",
    message: "Snowflake SQL API local query deadline elapsed",
    operation,
    queryId,
    requestId,
    timedOut: true,
  });

const positiveQueryTimeout = (input: Duration.Input | undefined) => {
  if (input === undefined) {
    return Effect.undefined;
  }

  const nanos = Option.getOrUndefined(Duration.toNanos(input));

  return nanos !== undefined && nanos > 0n
    ? Effect.succeed(nanos)
    : Effect.fail(
        configurationError(
          "configure",
          "Snowflake SQL API queryTimeout must be a finite, positive duration"
        )
      );
};

const beforeDeadline = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  deadline: bigint | undefined,
  onTimeout: () => SnowflakeTransportError
) =>
  deadline === undefined
    ? effect
    : Clock.monotonicTimeNanos.pipe(
        Effect.flatMap((now) => {
          const remaining = deadline - now;

          return remaining <= 0n
            ? Effect.fail(onTimeout())
            : effect.pipe(
                Effect.timeoutOrElse({
                  duration: Duration.nanos(remaining),
                  orElse: () => Effect.fail(onTimeout()),
                })
              );
        })
      );

const readDiagnostics = (response: HttpClientResponse.HttpClientResponse) =>
  readBoundedJson(response, controlBodyBytes).pipe(
    Effect.timeout("1 second"),
    Effect.option,
    Effect.map(Option.getOrUndefined)
  );

const transportError = (operation: Operation, queryId?: string) =>
  new SnowflakeTransportError({
    acknowledgementUnknown:
      operation === "submit" || operation === "cancel" ? true : undefined,
    kind: "transport",
    message: `Snowflake ${operation} request failed`,
    operation,
    queryId,
  });

const readStatementBody = (
  response: HttpClientResponse.HttpClientResponse,
  operation: Operation,
  queryId?: string
) =>
  readBoundedJson(
    response,
    response.status === 202 ? controlBodyBytes : resultBodyBytes
  ).pipe(
    Effect.mapError(({ reason }) => {
      if (reason === "unreadable") {
        return transportError(operation, queryId);
      }

      return protocolError(
        operation,
        reason === "oversized"
          ? "Snowflake response exceeded its byte limit"
          : "Snowflake returned invalid JSON",
        queryId
      );
    })
  );

const readTimedStatementBody = (
  response: HttpClientResponse.HttpClientResponse,
  operation: Operation,
  queryId?: string
) =>
  readStatementBody(response, operation, queryId).pipe(
    Effect.timeoutOrElse({
      duration: response.status === 202 ? "5 seconds" : "60 seconds",
      orElse: () =>
        Effect.fail(
          new SnowflakeTransportError({
            acknowledgementUnknown: operation === "submit" ? true : undefined,
            kind: "transport",
            message: "Snowflake response body timed out",
            operation,
            queryId,
            timedOut: true,
          })
        ),
    })
  );

const cachedResultSet = ({
  firstRows,
  metadata,
  fetchTail,
}: ParsedResult): SnowflakeResultSet => ({
  fetchPartition: (index) =>
    index === 0 ? Effect.succeed(firstRows) : fetchTail(index),
  partitionCount: metadata.partitionCount,
  queryId: metadata.statementHandle,
  rowType: metadata.columns,
  rows: firstRows,
});

const emitPartitions = (
  metadata: ResultMetadata,
  fetchTail: FetchPartition,
  firstRows: Ref.Ref<SnowflakePartition>,
  concurrency: number
) =>
  Stream.range(0, metadata.partitionCount - 1).pipe(
    Stream.mapEffect(
      (partitionIndex) =>
        (partitionIndex === 0
          ? Ref.getAndSet(firstRows, [])
          : fetchTail(partitionIndex)
        ).pipe(
          Effect.map(
            (rows) =>
              ({
                ...metadata,
                partitionIndex,
                rows,
              }) satisfies SnowflakeRawBatch
          )
        ),
      { concurrency }
    )
  );

const streamPartitions = (
  result: Effect.Effect<ParsedResult, SnowflakeTransportError>,
  concurrency: number
) =>
  Stream.unwrap(
    Effect.gen(function* openPartitions() {
      if (
        !Number.isSafeInteger(concurrency) ||
        concurrency < 1 ||
        concurrency > 64
      ) {
        return yield* protocolError(
          "partition",
          "Snowflake partition concurrency must be between 1 and 64"
        );
      }

      const { firstRows, metadata, fetchTail } = yield* result;

      // The tail fetch only retains metadata. Drop the streaming cache after the first pull.
      const first = yield* Ref.make(firstRows);

      return emitPartitions(metadata, fetchTail, first, concurrency);
    })
  );

const responseError = (
  operation: Operation,
  status: number,
  payload: ResponsePayload,
  queryId?: string,
  retryAfter?: Duration.Duration
) => {
  const diagnostic = Option.getOrUndefined(
    Schema.decodeUnknownOption(Diagnostic)(payload.body)
  );

  const terminal = status === 408 || status === 422;
  const reportedHandle = diagnostic?.statementHandle;

  if (
    queryId !== undefined &&
    (reportedHandle !== undefined || (terminal && operation === "poll")) &&
    reportedHandle !== queryId
  ) {
    return protocolError(
      operation,
      "Snowflake returned an error for a missing or different statement handle",
      queryId
    );
  }

  const handle =
    queryId ?? (isHandle(reportedHandle) ? reportedHandle : undefined);

  return new SnowflakeTransportError({
    acknowledgementUnknown:
      status >= 500 && (operation === "submit" || operation === "cancel")
        ? true
        : undefined,
    code: Schema.is(VendorCode)(diagnostic?.code) ? diagnostic.code : undefined,
    kind:
      terminal && (operation === "submit" || operation === "poll")
        ? "statement"
        : "http",
    message: `Snowflake ${operation} returned HTTP ${status}`,
    operation,
    queryId: handle,
    retryAfter,
    sqlState: Schema.is(SqlState)(diagnostic?.sqlState)
      ? diagnostic.sqlState
      : undefined,
    status,
  });
};

const matchesReceipt = (
  body: Schema.Json | undefined,
  queryId: string | undefined
) => isStatus(body) && body.statementHandle === queryId;

const annotateSubmitError =
  (requestId: string, unresolvedPoll = false) =>
  (error: SnowflakeTransportError) =>
    new SnowflakeTransportError({
      ...error,
      message: error.message,
      queryOutcomeUnknown:
        unresolvedPoll && error.kind !== "statement"
          ? true
          : error.queryOutcomeUnknown,
      requestId,
    });

const missingAcknowledgement = (error: SnowflakeTransportError) =>
  error.kind === "protocol" && error.queryId === undefined
    ? new SnowflakeTransportError({
        ...error,
        acknowledgementUnknown: true,
        message: error.message,
      })
    : error;

const normalizeColumn = ({
  byteLength,
  length,
  scale,
  precision,
  ...column
}: SnowflakeColumn): SnowflakeColumn => {
  const normalized: {
    name: string;
    type: string;
    byteLength?: number;
    length?: number;
    nullable?: boolean;
    scale?: number;
    precision?: number;
  } = column;

  if (byteLength !== undefined && byteLength !== null) {
    normalized.byteLength = byteLength;
  }

  if (length !== undefined && length !== null) {
    normalized.length = length;
  }

  if (scale !== undefined && scale !== null) {
    normalized.scale = scale;
  }

  if (precision !== undefined && precision !== null) {
    normalized.precision = precision;
  }

  return Object.freeze(normalized);
};

const decode = <S extends Schema.ConstraintDecoder<unknown>>(
  schema: S,
  payload: ResponsePayload,
  operation: Operation,
  queryId?: string
) =>
  Schema.decodeUnknownEffect(schema)(payload.body).pipe(
    Effect.mapError(() =>
      protocolError(
        operation,
        "Snowflake returned an unexpected response",
        queryId
      )
    )
  );

const honorRetryAfter = <
  A extends { readonly retryAfter?: Duration.Duration | undefined },
>({
  duration,
  input,
}: {
  readonly duration: Duration.Duration;
  readonly input: A;
}) =>
  Effect.succeed(
    input.retryAfter === undefined
      ? duration
      : Duration.max(duration, input.retryAfter)
  );

const safeGetRetry = {
  schedule: Schedule.exponential("250 millis").pipe(
    Schedule.jittered,
    Schedule.upTo({ times: 3 }),
    Schedule.setInputType<SnowflakeTransportError>(),
    Schedule.modifyDelay(honorRetryAfter)
  ),
  while: (error: SnowflakeTransportError) =>
    error.kind === "transport" ||
    error.status === 429 ||
    error.status === 500 ||
    error.status === 502 ||
    error.status === 503 ||
    error.status === 504,
};

export const makeTransport = Effect.fnUntraced(function* makeTransport(
  options: SnowflakeTransportOptions
) {
  if (options.tokenType !== undefined && !isTokenType(options.tokenType)) {
    return yield* configurationError(
      "configure",
      "Unsupported Snowflake SQL API token type"
    );
  }

  const token = Effect.isEffect(options.token)
    ? options.token
    : Effect.succeed(options.token);

  if (
    !Effect.isEffect(options.token) &&
    tokenValue(options.token) === undefined
  ) {
    return yield* configurationError(
      "configure",
      "Invalid Snowflake SQL API token"
    );
  }

  const base = yield* Effect.try({
    catch: () =>
      new SnowflakeTransportError({
        kind: "configuration",
        message: "Invalid Snowflake HTTPS origin",
        operation: "configure",
      }),
    try: () => new URL(options.url),
  });

  if (
    base.protocol !== "https:" ||
    base.username ||
    base.password ||
    base.search ||
    base.hash ||
    base.pathname !== "/"
  ) {
    return yield* new SnowflakeTransportError({
      kind: "configuration",
      message: "Invalid Snowflake HTTPS origin",
      operation: "configure",
    });
  }

  const pollInterval = Option.getOrUndefined(
    Duration.fromInput(options.pollInterval ?? Duration.zero)
  );

  if (
    pollInterval === undefined ||
    !Duration.isFinite(pollInterval) ||
    Duration.isNegative(pollInterval) ||
    Number.isNaN(options.pollInterval)
  ) {
    return yield* new SnowflakeTransportError({
      kind: "configuration",
      message: "Invalid Snowflake poll interval",
      operation: "configure",
    });
  }

  const queryTimeout = yield* positiveQueryTimeout(options.queryTimeout);

  const startDeadline: Effect.Effect<bigint | undefined> =
    queryTimeout === undefined
      ? Effect.undefined
      : Clock.monotonicTimeNanos.pipe(Effect.map((now) => now + queryTimeout));

  const pendingSchedule = Schedule.spaced(pollInterval).pipe(
    Schedule.setInputType<{
      readonly retryAfter?: Duration.Duration | undefined;
      readonly status: number;
    }>(),
    Schedule.modifyDelay(({ attempt, duration, input }) => {
      const delay =
        options.pollInterval === undefined
          ? Duration.millis(Math.min(1000, 12 * 2 ** (attempt - 1)))
          : duration;

      const minimum =
        input.status === 429 ? Duration.millis(250) : Duration.zero;

      return honorRetryAfter({ duration: Duration.max(delay, minimum), input });
    })
  );

  const http = HttpClient.withScope(yield* HttpClient.HttpClient);
  const randomService = yield* Effect.serviceOption(SecureRandom.SecureRandom);

  const random = yield* Option.match(randomService, {
    onNone: () =>
      SecureRandom.SecureRandom.pipe(
        Effect.provide(SecureRandom.layerWebCrypto)
      ),
    onSome: Effect.succeed,
  });

  const { origin } = base;

  const statementUrl = (queryId: string) =>
    `${origin}${StatementsPath}/${queryId}`;

  const auth = HttpClientRequest.setHeaders({
    accept: "application/json",
    "content-type": "application/json",
    "user-agent": `effect-snowflake/${driverVersion}`,
    "x-snowflake-authorization-token-type":
      options.tokenType ?? "PROGRAMMATIC_ACCESS_TOKEN",
  });

  const send = (
    request: HttpClientRequest.HttpClientRequest,
    operation: Operation,
    queryId?: string,
    onDispatch?: () => void
  ) =>
    token.pipe(
      Effect.mapError(() =>
        configurationError(
          operation,
          "Could not acquire a Snowflake authentication token",
          queryId
        )
      ),
      Effect.flatMap((resolved) =>
        Effect.fromNullishOr(tokenValue(resolved)).pipe(
          Effect.mapError(() =>
            configurationError(
              operation,
              "Invalid Snowflake SQL API token",
              queryId
            )
          )
        )
      ),
      Effect.flatMap((resolved) => {
        onDispatch?.();

        return request.pipe(
          auth,
          HttpClientRequest.bearerToken(resolved),
          http.execute,
          Effect.mapError(() => transportError(operation, queryId)),
          Effect.provideService(FetchHttpClient.RequestInit, {
            credentials: "omit",
            redirect: "error",
            referrerPolicy: "no-referrer",
          }),
          Effect.provideService(HttpClient.TracerDisabledWhen, () => true)
        );
      })
    );

  const requestJson = (
    request: HttpClientRequest.HttpClientRequest,
    operation: Operation,
    queryId?: string,
    hooks?: {
      readonly onTerminalFailure?: Effect.Effect<void>;
      readonly submission?: ResultRequest & {
        readonly onAccepted: (
          payload: ResponsePayload
        ) => Effect.Effect<void, SnowflakeTransportError>;
      };
    }
  ) =>
    Effect.scoped(
      Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* readResponse() {
          if (queryId !== undefined) {
            yield* traceQueryId(queryId);
          }

          const submission = hooks?.submission;
          let dispatched = false;

          const withinSubmission = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
            beforeDeadline(effect, submission?.deadline, () =>
              localTimeout(
                operation,
                queryId,
                submission?.requestId,
                dispatched
              )
            );

          const response = yield* restore(
            withinSubmission(
              send(request, operation, queryId, () => {
                dispatched = true;
              })
            )
          );

          const { status } = response;
          const header = response.headers["retry-after"];

          const retryAfter =
            status === 200 || header === undefined
              ? undefined
              : yield* readRetryAfter(header);

          if (status !== 200 && status !== 202) {
            const body = Option.getOrUndefined(
              yield* restore(
                withinSubmission(readDiagnostics(response)).pipe(Effect.option)
              )
            );

            // Snowflake can signal a running query or generic throttling with HTTP 429.
            if (
              status === 429 &&
              (operation === "poll" || operation === "partition") &&
              isRunningStatus(body) &&
              body.statementHandle === queryId
            ) {
              return { body, retryAfter, status };
            }

            const failure = responseError(
              operation,
              status,
              { body },
              queryId,
              retryAfter
            );

            if (failure.kind === "statement") {
              yield* hooks?.onTerminalFailure ?? Effect.void;
            }

            return yield* failure;
          }

          if (status === 202 && submission !== undefined) {
            // Once Snowflake accepts the request, record its handle before honoring interruption.
            const body = yield* withinSubmission(
              readStatementBody(response, operation, queryId).pipe(
                Effect.interruptible,
                Effect.timeoutOrElse({
                  duration: "5 seconds",
                  orElse: () =>
                    Effect.fail(
                      protocolError(
                        operation,
                        "Snowflake did not return a statement handle in time"
                      )
                    ),
                })
              )
            );

            yield* submission.onAccepted({ body });

            return { body, retryAfter, status };
          }

          const body = yield* restore(
            withinSubmission(
              readTimedStatementBody(response, operation, queryId)
            )
          );

          // An empty poll body may refer to the established request URL. A
          // supplied status must identify that same statement before repeating.
          if (
            status === 202 &&
            body !== undefined &&
            !matchesReceipt(body, queryId)
          ) {
            return yield* protocolError(
              operation,
              "Snowflake returned an invalid or mismatched pending statement handle",
              queryId
            );
          }

          return { body, retryAfter, status };
        })
      )
    ).pipe(Effect.withSpan(`Snowflake.SqlApi.${operation}`));

  const requestCancel = Effect.fnUntraced(
    function* requestCancel(queryId: string, includeDiagnostics: boolean) {
      yield* traceQueryId(queryId);

      const response = yield* send(
        HttpClientRequest.post(`${statementUrl(queryId)}/cancel`),
        "cancel",
        queryId
      );

      if (response.status === 200) {
        return;
      }

      const body = includeDiagnostics
        ? yield* readDiagnostics(response)
        : undefined;

      return yield* responseError("cancel", response.status, { body }, queryId);
    },
    Effect.scoped,
    Effect.withSpan("Snowflake.SqlApi.cancel")
  );

  const cancel = (queryId: string) =>
    requestCancel(queryId, false).pipe(
      Effect.interruptible,
      Effect.timeout("5 seconds"),
      Effect.matchEffect({
        onFailure: (error) =>
          Effect.logWarning("Snowflake statement cancellation failed", {
            queryId,
            reason:
              error instanceof SnowflakeTransportError ? error.kind : "timeout",
            status:
              error instanceof SnowflakeTransportError
                ? error.status
                : undefined,
          }),
        onSuccess: () => Effect.void,
      })
    );

  const pollUntilReady = (
    request: HttpClientRequest.HttpClientRequest,
    operation: "poll" | "partition",
    queryId: string,
    active?: Ref.Ref<string | null>
  ) =>
    requestJson(request, operation, queryId, {
      onTerminalFailure:
        active === undefined ? Effect.void : Ref.set(active, null),
    }).pipe(
      Effect.retry(safeGetRetry),
      Effect.repeat({
        schedule: pendingSchedule,
        until: ({ status }) => status === 200,
      })
    );

  const poll = (queryId: string, active?: Ref.Ref<string | null>) =>
    pollUntilReady(
      HttpClientRequest.get(statementUrl(queryId)),
      "poll",
      queryId,
      active
    );

  const trackSubmission = Effect.fnUntraced(function* trackSubmission(
    detached: boolean
  ) {
    const active = yield* Ref.make<string | null>(null);
    yield* Effect.addFinalizer((exit) =>
      detached && Exit.isSuccess(exit)
        ? Effect.void
        : Effect.flatMap(Ref.get(active), (queryId) =>
            queryId === null ? Effect.void : cancel(queryId)
          )
    );

    return active;
  });

  const submitRequest = Effect.fnUntraced(function* submitRequest(
    statement: SnowflakeStatement,
    submission: SnowflakeSubmission | undefined,
    asyncExecution: boolean,
    active: Ref.Ref<string | null>,
    deadline: bigint | undefined
  ) {
    if (submission !== undefined && !validateSubmission(submission)) {
      return yield* protocolError(
        "submit",
        "Snowflake submission requires a UUID request ID and an optional boolean retry flag"
      );
    }

    const requestId = submission?.requestId ?? (yield* random.uuidV4());
    const tag = yield* CurrentQueryTag;

    if (tag !== undefined && !Predicate.isString(tag)) {
      return yield* new SnowflakeTransportError({
        kind: "configuration",
        message: "Snowflake query tag must be a string",
        operation: "submit",
        requestId,
      });
    }

    yield* traceSubmission(requestId, tag);

    const urlParams = {
      async: String(asyncExecution),
      requestId,
      retry: submission?.retry === true ? "true" : undefined,
    };

    const request = yield* HttpClientRequest.post(
      `${origin}${StatementsPath}`,
      { urlParams }
    ).pipe(
      HttpClientRequest.bodyJson(applyQueryTag(statement, tag)),
      Effect.mapError(() =>
        protocolError("submit", "Could not encode the Snowflake request")
      ),
      Effect.mapError(annotateSubmitError(requestId))
    );

    const response = yield* requestJson(request, "submit", undefined, {
      submission: {
        deadline,
        onAccepted: (payload) =>
          decode(Status, payload, "submit").pipe(
            Effect.flatMap(({ statementHandle }) =>
              Ref.set(active, statementHandle)
            )
          ),
        requestId,
      },
    }).pipe(
      Effect.mapError(missingAcknowledgement),
      Effect.mapError(annotateSubmitError(requestId))
    );

    // A replay may return the earlier QueryFailureStatus with HTTP 200.
    const { body, status } = response;

    const receipt = isStatus(body) ? body.statementHandle : undefined;

    if (receipt !== undefined) {
      yield* traceQueryId(receipt);
    }

    if (
      submission?.retry === true &&
      status === 200 &&
      isRetryFailure(body) &&
      // Snowflake-compatible servers can report an invalid identifier as 02000.
      (!/^0[012]/u.test(body.sqlState) ||
        (body.code === "002043" && body.sqlState === "02000")) &&
      body.code !== "391908"
    ) {
      return yield* new SnowflakeTransportError({
        code: body.code,
        kind: "statement",
        message:
          "Snowflake returned a failed statement from an earlier submission",
        operation: "submit",
        queryId: body.statementHandle,
        requestId,
        sqlState: body.sqlState,
        status,
      });
    }

    return { receipt, requestId, response };
  }, Effect.withSpan("Snowflake.SqlApi.submission"));

  const pendingHandle = Effect.fnUntraced(function* pendingHandle(
    active: Ref.Ref<string | null>,
    requestId: string
  ) {
    const queryId = yield* Ref.get(active);

    if (queryId === null) {
      return yield* annotateSubmitError(requestId)(
        missingAcknowledgement(
          protocolError("submit", "Snowflake did not return a statement handle")
        )
      );
    }

    yield* traceQueryId(queryId);

    return queryId;
  });

  const submit = Effect.fnUntraced(function* submit<A>(
    statement: SnowflakeStatement,
    submission: SnowflakeSubmission | undefined,
    deadline: bigint | undefined,
    complete: (
      payload: ResponsePayload,
      operation: "submit" | "poll",
      context: ResultRequest,
      queryId?: string
    ) => Effect.Effect<A, SnowflakeTransportError>
  ) {
    const active = yield* trackSubmission(false);

    const { receipt, requestId, response } = yield* submitRequest(
      statement,
      submission,
      options.async ?? false,
      active,
      deadline
    );

    const context = { deadline, requestId };

    if (response.status === 200) {
      return yield* complete(response, "submit", context, receipt).pipe(
        Effect.mapError(missingAcknowledgement),
        Effect.mapError(annotateSubmitError(requestId))
      );
    }

    const queryId = yield* pendingHandle(active, requestId);

    const polling =
      response.retryAfter === undefined
        ? poll(queryId, active)
        : Effect.delay(poll(queryId, active), response.retryAfter);

    const payload = yield* beforeDeadline(polling, deadline, () =>
      localTimeout("poll", queryId, requestId)
    ).pipe(Effect.mapError(annotateSubmitError(requestId, true)));

    const result = yield* complete(payload, "poll", context, queryId).pipe(
      Effect.mapError(
        annotateSubmitError(requestId, !matchesReceipt(payload.body, queryId))
      )
    );

    yield* Ref.set(active, null);

    return result;
  }, Effect.scoped);

  // Use a caller-supplied request ID to recover if interrupted before the server returns a handle.
  const submitStatement = Effect.fn("Snowflake.submitStatement")(
    function* submitStatement(
      statement: SnowflakeStatement,
      submission?: SnowflakeSubmission
    ) {
      if (
        Object.entries(statement.parameters ?? {}).some(
          ([name, value]) =>
            name.toUpperCase() === "MULTI_STATEMENT_COUNT" && value !== "1"
        )
      ) {
        return yield* protocolError(
          "submit",
          "Detached submission requires a single Snowflake statement"
        );
      }

      const active = yield* trackSubmission(true);
      const deadline = yield* startDeadline;

      const { receipt, requestId, response } = yield* submitRequest(
        statement,
        submission,
        true,
        active,
        deadline
      );

      if (response.status === 202) {
        return yield* pendingHandle(active, requestId);
      }

      const { statementHandle } = yield* decode(
        Result,
        response,
        "submit",
        receipt
      ).pipe(
        Effect.mapError(missingAcknowledgement),
        Effect.mapError(annotateSubmitError(requestId))
      );

      return statementHandle;
    },
    Effect.scoped
  );

  const tailFetcher = (
    statementHandle: string,
    width: number,
    partitionInfo: readonly { readonly rowCount: number }[],
    context: ResultRequest
  ) =>
    Effect.fn("Snowflake.fetchPartition")(
      function* fetchPartition(index: number) {
        const partition = partitionInfo[index];

        if (!Number.isInteger(index) || index < 1 || partition === undefined) {
          return yield* protocolError(
            "partition",
            "Invalid Snowflake partition index",
            statementHandle
          );
        }

        const request = HttpClientRequest.get(statementUrl(statementHandle), {
          urlParams: { partition: index },
        });

        const response = yield* beforeDeadline(
          pollUntilReady(request, "partition", statementHandle),
          context.deadline,
          () => localTimeout("partition", statementHandle, context.requestId)
        );

        const received = Array.isArray(response.body)
          ? { data: response.body, statementHandle: undefined }
          : yield* decode(Partition, response, "partition", statementHandle);

        const { data: rows } = received;

        if (
          received.statementHandle !== undefined &&
          received.statementHandle !== statementHandle
        ) {
          return yield* protocolError(
            "partition",
            "Snowflake returned a partition for a different statement handle",
            statementHandle
          );
        }

        if (!validRows(rows, width) || rows.length !== partition.rowCount) {
          return yield* protocolError(
            "partition",
            "Snowflake returned invalid partition rows",
            statementHandle
          );
        }

        return rows;
      },
      (effect, index) =>
        effect.pipe(
          Effect.mapError(
            // oxlint-disable-next-line promise/prefer-await-to-callbacks -- This adds context to the typed Effect failure.
            (error) =>
              new SnowflakeTransportError({
                ...error,
                message: error.message,
                partitionIndex: index,
                requestId: context.requestId,
              })
          )
        )
    );

  const parseResult = Effect.fnUntraced(function* parseResult(
    payload: ResponsePayload,
    operation: Operation,
    context: ResultRequest,
    queryId?: string
  ) {
    const decoded = yield* decode(Result, payload, operation, queryId);
    const { statementHandle, resultSetMetaData, data } = decoded;

    if (queryId !== undefined && queryId !== statementHandle) {
      return yield* protocolError(
        operation,
        "Snowflake returned a different statement handle",
        queryId
      );
    }

    const { rowType, partitionInfo, numRows } = resultSetMetaData;
    const width = rowType.length;
    const firstCount = partitionInfo?.[0]?.rowCount ?? numRows;

    const totalCount = partitionInfo?.reduce(
      (count, partition) => count + partition.rowCount,
      0
    );

    if (
      decoded.code === "391908" ||
      (numRows !== undefined &&
        totalCount !== undefined &&
        numRows !== totalCount)
    ) {
      return yield* protocolError(
        operation,
        "Snowflake returned incomplete result metadata",
        statementHandle
      );
    }

    if (
      !validRows(data, width) ||
      (firstCount !== undefined && data.length !== firstCount)
    ) {
      return yield* protocolError(
        operation,
        "Snowflake returned invalid rows for partition 0",
        statementHandle
      );
    }

    const partitionCount = Math.max(1, partitionInfo?.length ?? 0);

    return {
      fetchTail: tailFetcher(
        statementHandle,
        width,
        partitionInfo ?? [],
        context
      ),
      firstRows: data,
      metadata: {
        columns: Object.freeze(
          rowType.map((column) => normalizeColumn(resultColumn(column)))
        ),
        partitionCount,
        statementHandle,
      },
    } satisfies ParsedResult;
  });

  const parseSubmission = (
    statement: SnowflakeStatement,
    submission?: SnowflakeSubmission
  ) =>
    startDeadline.pipe(
      Effect.flatMap((deadline) =>
        submit(statement, submission, deadline, parseResult)
      )
    );

  const parseHandleResult = Effect.fnUntraced(function* parseHandleResult(
    handle: string,
    context: ResultRequest
  ) {
    if (!isHandle(handle)) {
      return yield* protocolError("poll", "Invalid Snowflake statement handle");
    }

    const payload = yield* beforeDeadline(poll(handle), context.deadline, () =>
      localTimeout("poll", handle, context.requestId)
    );

    return yield* parseResult(payload, "poll", context, handle);
  });

  const lookup = (handle: string) =>
    startDeadline.pipe(
      Effect.flatMap((deadline) => parseHandleResult(handle, { deadline }))
    );

  const execute = Effect.fn("Snowflake.execute")(
    (statement: SnowflakeStatement, submission?: SnowflakeSubmission) =>
      parseSubmission(statement, submission).pipe(Effect.map(cachedResultSet))
  );

  const getResult = Effect.fn("Snowflake.getResult")((handle: string) =>
    lookup(handle).pipe(Effect.map(cachedResultSet))
  );

  const streamStatement = (
    statement: SnowflakeStatement,
    submission?: SnowflakeSubmission,
    concurrency = 1
  ) =>
    streamPartitions(parseSubmission(statement, submission), concurrency).pipe(
      Stream.withSpan("Snowflake.streamStatement")
    );

  const streamResult = (handle: string, concurrency = 1) =>
    streamPartitions(lookup(handle), concurrency).pipe(
      Stream.withSpan("Snowflake.streamResult")
    );

  const cancelStatement = Effect.fn("Snowflake.cancelStatement")(
    function* cancelStatement(handle: string) {
      if (!isHandle(handle)) {
        return yield* protocolError(
          "cancel",
          "Invalid Snowflake statement handle"
        );
      }

      return yield* requestCancel(handle, true).pipe(
        Effect.timeoutOrElse({
          duration: "5 seconds",
          orElse: () =>
            Effect.fail(
              new SnowflakeTransportError({
                acknowledgementUnknown: true,
                kind: "transport",
                message: "Snowflake statement cancellation timed out",
                operation: "cancel",
                queryId: handle,
                timedOut: true,
              })
            ),
        })
      );
    }
  );

  const submitBatch = Effect.fnUntraced(function* submitBatch(
    statement: Omit<SnowflakeStatement, "bindings">,
    count: number,
    submission: SnowflakeSubmission | undefined,
    deadline: bigint | undefined
  ) {
    if (!Number.isSafeInteger(count) || count < 2) {
      return yield* protocolError(
        "submit",
        "Snowflake batch must contain at least two statements"
      );
    }

    const completeBatch = Effect.fnUntraced(function* completeBatch(
      payload: ResponsePayload,
      operation: "submit" | "poll",
      context: ResultRequest,
      queryId?: string
    ) {
      const { statementHandle, statementHandles } = yield* decode(
        Batch,
        payload,
        operation,
        queryId
      );

      if (
        statementHandle !== undefined &&
        queryId !== undefined &&
        statementHandle !== queryId
      ) {
        return yield* protocolError(
          operation,
          "Snowflake returned a batch for a different statement handle",
          queryId
        );
      }

      if (statementHandles.length !== count) {
        return yield* protocolError(
          operation,
          "Snowflake returned an unexpected number of statement handles",
          queryId
        );
      }

      if (new Set(statementHandles).size !== count) {
        return yield* protocolError(
          operation,
          "Snowflake returned duplicate statement handles",
          queryId
        );
      }

      return { context, statementHandles };
    });

    return yield* submit(
      {
        ...statement,
        parameters: {
          ...statement.parameters,
          MULTI_STATEMENT_COUNT: String(count),
        },
      },
      submission,
      deadline,
      completeBatch
    );
  });

  const executeBatchHandles = Effect.fn("Snowflake.executeBatchHandles")(
    function* executeBatchHandles(
      statement: Omit<SnowflakeStatement, "bindings">,
      count: number,
      submission?: SnowflakeSubmission
    ) {
      const deadline = yield* startDeadline;

      const { statementHandles } = yield* submitBatch(
        statement,
        count,
        submission,
        deadline
      );

      return statementHandles;
    }
  );

  const executeBatch = Effect.fn("Snowflake.executeBatch")(
    function* executeBatch(
      statement: Omit<SnowflakeStatement, "bindings">,
      count: number,
      submission?: SnowflakeSubmission
    ) {
      const deadline = yield* startDeadline;

      const { context, statementHandles } = yield* submitBatch(
        statement,
        count,
        submission,
        deadline
      );

      return yield* Effect.forEach((handle: string) =>
        parseHandleResult(handle, context).pipe(Effect.map(cachedResultSet))
      )(statementHandles);
    }
  );

  return {
    cancelStatement,
    execute,
    executeBatch,
    executeBatchHandles,
    getResult,
    streamResult,
    streamStatement,
    submitStatement,
  };
});
