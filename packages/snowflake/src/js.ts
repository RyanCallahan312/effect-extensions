import type { Stream } from "effect";
import { Context, ManagedRuntime, Predicate, Redacted } from "effect";
import { isSqlError } from "effect/sql/SqlError";
import type { SqlError } from "effect/sql/SqlError";

import { layer, SnowflakeClient } from "./client.ts";
import type {
  SnowflakeConfig,
  SnowflakeInsert,
  SnowflakeService,
  SnowflakeSettings,
} from "./client.ts";
import { credential, readOptions } from "./internal/js-options.ts";
import {
  manageClient,
  rowsInBatch,
  singleBatch,
  withFetch,
} from "./internal/js-runtime.ts";
import type { SnowflakeTokenProvider } from "./internal/js-runtime.ts";
import { classifySqlError } from "./internal/sql-error.ts";
import { snapshotParameters } from "./internal/sql-parameters.ts";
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

export interface LifecycleOptions {
  readonly signal?: AbortSignal;
}

export interface RequestOptions extends LifecycleOptions {
  /** Use the original identifier and result-column names for this operation. */
  readonly withoutTransforms?: boolean;
}

export interface StatementOptions extends LifecycleOptions {
  readonly submission?: SnowflakeSubmission;
  /** Override the query tag on this statement submission. */
  readonly queryTag?: string;
}

export interface QueryOptions extends RequestOptions, StatementOptions {}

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

      if (cause.partitionIndex !== undefined) {
        this.partitionIndex = cause.partitionIndex;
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

const invalidOptions = (message: string) =>
  new SnowflakeError(classifySqlError(configurationError(message)));

const clientOptions = (options: ClientOptions) => {
  const { fetch, ...settings } = readOptions(options, invalidOptions);

  // The Effect layer is lazy. Snapshot nested parameters before returning the client.
  if (settings.parameters !== undefined) {
    try {
      settings.parameters = snapshotParameters(settings.parameters);
    } catch {
      throw invalidOptions("Invalid Snowflake session parameters");
    }
  }

  if ("token" in settings) {
    return {
      config: {
        ...settings,
        token: credential(settings.token, () =>
          configurationError("Snowflake token provider failed")
        ),
      } satisfies SnowflakeConfig,
      fetch,
    };
  }

  if (!Predicate.isString(settings.username)) {
    throw invalidOptions("Snowflake requires a username with a private key");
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
    request?: StatementOptions
  ) =>
    run(
      (client) => client.queryValues(sql, binds, request?.submission),
      request
    );

  const transactionBatch = (
    statements: readonly string[],
    request?: StatementOptions
  ) =>
    run(
      (client) => client.transactionBatch(statements, request?.submission),
      request
    );

  const fromQuery =
    <Call extends StatementOptions>() =>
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
    (sql: string, binds?: readonly SnowflakeBinding[], request?: Call) =>
      asAsyncIterable(
        (client) => select(client)(sql, binds, request?.submission),
        iterate,
        request
      );

  const fromHandle =
    <Call extends LifecycleOptions>() =>
    <Batch, A>(
      select: (
        client: SnowflakeService
      ) => (handle: string) => Stream.Stream<Batch, SqlError>,
      iterate: (batch: Batch) => Iterator<A>
    ) =>
    (handle: string, request?: Call) =>
      asAsyncIterable((client) => select(client)(handle), iterate, request);

  const named = fromQuery<QueryOptions>();
  const positional = fromQuery<StatementOptions>();
  const namedResult = fromHandle<RequestOptions>();
  const positionalResult = fromHandle<LifecycleOptions>();

  return {
    [Symbol.asyncDispose]: close,
    cancelStatement: (handle: string, request?: LifecycleOptions) =>
      run((client) => client.cancelStatement(handle), request),
    close,
    getResult: (handle: string, request?: RequestOptions) =>
      run((client) => client.getResult(handle), request),
    getResultValues: (handle: string, request?: LifecycleOptions) =>
      run((client) => client.getResultValues(handle), request),
    insertRows: (input: SnowflakeInsert, request?: QueryOptions) =>
      run((client) => client.insertRows(input, request?.submission), request),
    query,
    queryValues,
    stream: named((client) => client.streamBatches, rowsInBatch),
    streamBatches: named((client) => client.streamBatches, singleBatch),
    streamRawBatches: positional(
      (client) => client.streamRawBatches,
      singleBatch
    ),
    streamRawResultBatches: positionalResult(
      (client) => client.streamRawResultBatches,
      singleBatch
    ),
    streamResult: namedResult(
      (client) => client.streamResultBatches,
      rowsInBatch
    ),
    streamResultBatches: namedResult(
      (client) => client.streamResultBatches,
      singleBatch
    ),
    streamResultValueBatches: positionalResult(
      (client) => client.streamResultValueBatches,
      singleBatch
    ),
    streamResultValues: positionalResult(
      (client) => client.streamResultValueBatches,
      rowsInBatch
    ),
    streamValueBatches: positional(
      (client) => client.streamValueBatches,
      singleBatch
    ),
    streamValues: positional(
      (client) => client.streamValueBatches,
      rowsInBatch
    ),
    submitStatement: (
      sql: string,
      binds?: readonly SnowflakeBinding[],
      request?: StatementOptions
    ) =>
      run(
        (client) => client.submitStatement(sql, binds, request?.submission),
        request
      ),
    transactionBatch,
  };
};
