import type { Stream } from "effect";
import { Context, Effect, ManagedRuntime, Predicate, Redacted } from "effect";
import { isSqlError } from "effect/sql/SqlError";
import type { SqlError } from "effect/sql/SqlError";

import { layer, SnowflakeClient } from "./client.ts";
import type {
  SnowflakeConfig,
  SnowflakeInsert,
  SnowflakeService,
  SnowflakeSettings,
} from "./client.ts";
import {
  manageClient,
  rowsInBatch,
  singleBatch,
  withFetch,
} from "./internal/js-runtime.ts";
import type { SnowflakeTokenProvider } from "./internal/js-runtime.ts";
import { classifySqlError } from "./internal/sql-error.ts";
import { SnowflakeTransportError } from "./transport.ts";
import type { SnowflakeSubmission, SnowflakeTokenType } from "./transport.ts";
import { SnowflakeValueError } from "./values.ts";
import type { SnowflakeBinding } from "./values.ts";

export type { SnowflakeInsert, SnowflakeRawBatch } from "./client.ts";

export type { SnowflakeTokenProvider } from "./internal/js-runtime.ts";

export type ClientOptions = SnowflakeSettings & {
  /** A per-client Fetch implementation that honors request security settings. */
  readonly fetch?: typeof globalThis.fetch;
} & (
    | {
        readonly token: string | SnowflakeTokenProvider;
        readonly tokenType?: SnowflakeTokenType;
      }
    | {
        readonly username: string;
        readonly privateKey: string;
      }
  );

export interface RequestOptions {
  readonly signal?: AbortSignal;
  /** Use the original identifier and result-column names for this operation. */
  readonly withoutTransforms?: boolean;
}

export interface QueryOptions extends RequestOptions {
  readonly submission?: SnowflakeSubmission;
  /** Override the query tag on this statement submission. */
  readonly queryTag?: string;
}

export class SnowflakeError extends Error {
  override readonly name = "SnowflakeError";
  readonly operation?: string;
  readonly sqlState?: string;
  readonly code?: string;
  readonly queryId?: string;
  readonly statementHandle?: string;
  readonly requestId?: string;
  readonly status?: number;
  readonly rowIndex?: number;
  readonly columnIndex?: number;
  readonly parameterIndex?: number;
  readonly partitionIndex?: number;

  constructor(error: SqlError) {
    super(error.reason.message ?? "Snowflake operation failed", {
      cause: error,
    });

    if (error.reason.operation !== undefined) {
      this.operation = error.reason.operation;
    }

    const { cause } = error.reason;

    if (cause instanceof SnowflakeTransportError) {
      if (cause.requestId !== undefined) {
        this.requestId = cause.requestId;
      }

      if (cause.sqlState !== undefined) {
        this.sqlState = cause.sqlState;
      }

      if (cause.code !== undefined) {
        this.code = cause.code;
      }

      if (cause.queryId !== undefined) {
        this.queryId = cause.queryId;
        this.statementHandle = cause.queryId;
      }

      if (cause.status !== undefined) {
        this.status = cause.status;
      }
    } else if (cause instanceof SnowflakeValueError) {
      if (cause.statementHandle !== undefined) {
        this.queryId = cause.statementHandle;
        this.statementHandle = cause.statementHandle;
      }

      if (cause.partitionIndex !== undefined) {
        this.partitionIndex = cause.partitionIndex;
      }

      if (cause.rowIndex !== undefined) {
        this.rowIndex = cause.rowIndex;
      }

      if (cause.columnIndex !== undefined) {
        this.columnIndex = cause.columnIndex;
      }

      if (cause.parameterIndex !== undefined) {
        this.parameterIndex = cause.parameterIndex;
      }
    }
  }
}

const configurationError = (message: string) =>
  new SnowflakeTransportError({
    kind: "configuration",
    message,
    operation: "configure",
  });

const tokenCredential = (token: string | SnowflakeTokenProvider) => {
  if (Predicate.isString(token)) {
    return Redacted.make(token);
  }

  return Effect.tryPromise({
    catch: () => configurationError("Snowflake token provider failed"),
    try: (signal) => token(signal),
  }).pipe(Effect.map(Redacted.make));
};

const invalidOptions = () =>
  new SnowflakeError(
    classifySqlError(
      configurationError(
        "Snowflake requires a token or a username and private key"
      )
    )
  );

const clientOptions = (options: ClientOptions) => {
  let copy: ClientOptions | undefined;

  try {
    copy = Predicate.isObject(options) ? { ...options } : undefined;
  } catch {
    throw invalidOptions();
  }

  if (copy === undefined) {
    throw invalidOptions();
  }

  const { fetch, ...settings } = copy;

  if (fetch !== undefined && !Predicate.isFunction(fetch)) {
    throw new SnowflakeError(
      classifySqlError(configurationError("Snowflake fetch must be callable"))
    );
  }

  if ("token" in settings) {
    if (
      "privateKey" in settings ||
      !(
        Predicate.isString(settings.token) ||
        Predicate.isFunction(settings.token)
      )
    ) {
      throw invalidOptions();
    }

    return {
      config: {
        ...settings,
        token: tokenCredential(settings.token),
      } satisfies SnowflakeConfig,
      fetch,
    };
  }

  if (
    "tokenType" in settings ||
    !Predicate.isString(settings.username) ||
    !Predicate.isString(settings.privateKey)
  ) {
    throw invalidOptions();
  }

  return {
    config: {
      ...settings,
      privateKey: Redacted.make(settings.privateKey),
    } satisfies SnowflakeConfig,
    fetch,
  };
};

const clientFor = (client: SnowflakeService, request?: RequestOptions) =>
  request?.withoutTransforms ? client.withoutTransforms() : client;

export const createClient = (options: ClientOptions) => {
  const { config, fetch } = clientOptions(options);
  const runtime = ManagedRuntime.make(withFetch(layer(config), fetch));

  const { asAsyncIterable, close, run } = manageClient(
    runtime,
    (context, request?: RequestOptions) =>
      clientFor(Context.get(context, SnowflakeClient), request),
    {
      normalize: (failure) =>
        isSqlError(failure) ? new SnowflakeError(failure) : failure,
    }
  );

  const query = (
    sql: string,
    binds?: readonly SnowflakeBinding[],
    request?: QueryOptions
  ) => run((client) => client.query(sql, binds, request?.submission), request);

  const queryValues = (
    sql: string,
    binds?: readonly SnowflakeBinding[],
    request?: QueryOptions
  ) =>
    run(
      (client) => client.queryValues(sql, binds, request?.submission),
      request
    );

  const transactionBatch = (
    statements: readonly string[],
    request?: QueryOptions
  ) =>
    run(
      (client) => client.transactionBatch(statements, request?.submission),
      request
    );

  const fromQuery =
    <Batch, A>(
      select: (
        client: SnowflakeService
      ) => (
        sql: string,
        binds?: readonly SnowflakeBinding[],
        submission?: SnowflakeSubmission
      ) => Stream.Stream<Batch, SqlError>,
      iterate: (batch: Batch) => Iterator<A>
    ) =>
    (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      request?: QueryOptions
    ) =>
      asAsyncIterable(
        (client) => select(client)(sql, binds, request?.submission),
        iterate,
        request
      );

  const fromHandle =
    <Batch, A>(
      select: (
        client: SnowflakeService
      ) => (handle: string) => Stream.Stream<Batch, SqlError>,
      iterate: (batch: Batch) => Iterator<A>
    ) =>
    (handle: string, request?: RequestOptions) =>
      asAsyncIterable((client) => select(client)(handle), iterate, request);

  return {
    [Symbol.asyncDispose]: close,
    cancelStatement: (handle: string, request?: RequestOptions) =>
      run((client) => client.cancelStatement(handle), request),
    close,
    getResult: (handle: string, request?: RequestOptions) =>
      run((client) => client.getResult(handle), request),
    getResultValues: (handle: string, request?: RequestOptions) =>
      run((client) => client.getResultValues(handle), request),
    insertRows: (input: SnowflakeInsert, request?: QueryOptions) =>
      run((client) => client.insertRows(input, request?.submission), request),
    query,
    queryValues,
    stream: fromQuery((client) => client.streamBatches, rowsInBatch),
    streamBatches: fromQuery((client) => client.streamBatches, singleBatch),
    streamRawBatches: fromQuery(
      (client) => client.streamRawBatches,
      singleBatch
    ),
    streamRawResultBatches: fromHandle(
      (client) => client.streamRawResultBatches,
      singleBatch
    ),
    streamResult: fromHandle(
      (client) => client.streamResultBatches,
      rowsInBatch
    ),
    streamResultBatches: fromHandle(
      (client) => client.streamResultBatches,
      singleBatch
    ),
    streamResultValueBatches: fromHandle(
      (client) => client.streamResultValueBatches,
      singleBatch
    ),
    streamResultValues: fromHandle(
      (client) => client.streamResultValueBatches,
      rowsInBatch
    ),
    streamValueBatches: fromQuery(
      (client) => client.streamValueBatches,
      singleBatch
    ),
    streamValues: fromQuery((client) => client.streamValueBatches, rowsInBatch),
    submitStatement: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      request?: QueryOptions
    ) =>
      run(
        (client) => client.submitStatement(sql, binds, request?.submission),
        request
      ),
    transactionBatch,
  };
};
