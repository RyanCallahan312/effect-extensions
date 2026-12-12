import {
  Array as Arr,
  Config,
  Context,
  Effect,
  Layer,
  Predicate,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";
import type { HttpClient } from "effect/http/HttpClient";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import { SqlError, UnknownError } from "effect/sql/SqlError";

import { isAccountIdentifier, snowflakeOrigin } from "./account.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- This creates the configured SQL compiler.
import { makeCompiler } from "./compiler.ts";
import { sqlViews, useConfiguredNames } from "./dialect.ts";
import type { SnowflakeConstructorOverrides } from "./dialect.ts";
import { prepareInsert } from "./insert.ts";
import type { SnowflakeInsert } from "./insert.ts";
import { classifySqlError } from "./internal/sql-error.ts";
import { snapshotParameters } from "./internal/sql-parameters.ts";
import { traceResultStage } from "./internal/tracing.ts";
import { locateSqlApiDecodeError } from "./internal/values.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- Client construction owns its signing key.
import { makeKeyPairToken } from "./key-pair.ts";
import type { KeyPairError, KeyPairOptions } from "./key-pair.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- This is the driver composition root.
import { makeTransport, SnowflakeTransportError } from "./transport.ts";
import type {
  SnowflakeRawBatch,
  SnowflakePartition,
  SnowflakeResultSet,
  SnowflakeSubmission,
  SnowflakeTransportOptions,
} from "./transport.ts";
import {
  prepareSnowflakeRowDecoder,
  encodeSnowflakeBindings,
} from "./values.ts";
import type {
  SnowflakeColumn,
  SnowflakeResultCodecs,
  SnowflakeRow,
  SnowflakeRowDecoder,
  SnowflakeValueRow,
  SnowflakeValueError,
} from "./values.ts";

export { CurrentQueryTag } from "./query-tag.ts";

export interface SnowflakeSettings {
  /** Organization-account identifier or account locator, without the Snowflake DNS suffix. */
  readonly account: string;
  /** Override the HTTPS destination with a trusted hostname and optional port. This does not change the account used for JWTs. */
  readonly host?: string;
  readonly warehouse?: string;
  readonly database?: string;
  readonly schema?: string;
  readonly role?: string;
  readonly parameters?: Readonly<Record<string, string>>;
  /** Server-side statement timeout, in seconds. */
  readonly timeout?: number;
  /** Local deadline for the SQL API operation, including polling and all requested partitions. Numbers are milliseconds. */
  readonly queryTimeout?: SnowflakeTransportOptions["queryTimeout"];
  /** Request an early statement handle. By default, Snowflake may return completed results inline. */
  readonly asyncExecution?: boolean;
  /** Override adaptive pending-status polling with a fixed interval. Numbers are milliseconds. */
  readonly pollInterval?: SnowflakeTransportOptions["pollInterval"];
  /** Concurrent partition downloads when collecting all rows (default 4). */
  readonly partitionConcurrency?: number;
  /** Concurrent partitions per stream, in result order. The default of 1 pulls on demand. */
  readonly streamPartitionConcurrency?: number;
  /** Map identifiers supplied to Effect SQL helpers and insertRows before quoting them. */
  readonly transformQueryNames?: (name: string) => string;
  /** Map server column labels to named row keys once per column per execution. */
  readonly transformResultNames?: (name: string) => string;
  /** Convert selected columns in decoded named and positional rows. */
  readonly resultCodecs?: SnowflakeResultCodecs;
}

export type SnowflakeConfig = SnowflakeSettings &
  (
    | KeyPairOptions
    | {
        readonly token: SnowflakeTransportOptions["token"];
        readonly tokenType?: SnowflakeTransportOptions["tokenType"];
      }
  );

const sqlError = (error: SnowflakeTransportError | SnowflakeValueError) =>
  classifySqlError(
    error,
    error instanceof SnowflakeTransportError && error.kind === "transport"
  );

const keyPairError = (error: KeyPairError) =>
  new SnowflakeTransportError({
    kind: "configuration",
    message: error.message,
    operation: "configure",
  });

const unsupported = (operation: string, message: string) =>
  new SqlError({
    reason: new UnknownError({ cause: message, message, operation }),
  });

const invalidConfig = (message: string) =>
  sqlError(
    new SnowflakeTransportError({
      kind: "configuration",
      message,
      operation: "configure",
    })
  );

export interface SnowflakeService extends SqlClient.Base {
  readonly insert: SnowflakeConstructorOverrides["insert"];
  readonly update: SnowflakeConstructorOverrides["update"];
  readonly updateValues: SnowflakeConstructorOverrides["updateValues"];
  readonly onDialect: SnowflakeConstructorOverrides["onDialect"];
  readonly onDialectOrElse: SnowflakeConstructorOverrides["onDialectOrElse"];
  /** Submit a single statement and return its handle once Snowflake acknowledges it. */
  readonly submitStatement: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Effect.Effect<string, SqlError>;
  /** Collect the named rows of a previously submitted statement. */
  readonly getResult: (
    handle: string
  ) => Effect.Effect<readonly SnowflakeRow[], SqlError>;
  /** Collect positional rows, including duplicate column names. */
  readonly getResultValues: (
    handle: string
  ) => Effect.Effect<readonly SnowflakeValueRow[], SqlError>;
  readonly streamResult: (
    handle: string
  ) => Stream.Stream<SnowflakeRow, SqlError>;
  readonly streamResultBatches: (
    handle: string
  ) => Stream.Stream<readonly SnowflakeRow[], SqlError>;
  /** Stream positional rows from an existing statement handle, retaining duplicate labels. */
  readonly streamResultValues: (
    handle: string
  ) => Stream.Stream<SnowflakeValueRow, SqlError>;
  readonly streamResultValueBatches: (
    handle: string
  ) => Stream.Stream<readonly SnowflakeValueRow[], SqlError>;
  readonly streamRawResultBatches: (
    handle: string
  ) => Stream.Stream<SnowflakeRawBatch, SqlError>;
  /** Ask Snowflake to cancel the statement and await the server's acknowledgement. */
  readonly cancelStatement: (handle: string) => Effect.Effect<void, SqlError>;
  /** Insert all supplied rows in a single statement and return Snowflake's DML result. */
  readonly insertRows: (
    input: SnowflakeInsert,
    submission?: SnowflakeSubmission
  ) => Effect.Effect<readonly SnowflakeRow[], SqlError>;
  readonly query: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Effect.Effect<readonly SnowflakeRow[], SqlError>;
  readonly stream: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Stream.Stream<SnowflakeRow, SqlError>;
  /** Emit one batch per nonempty result partition, in server order. */
  readonly streamBatches: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Stream.Stream<readonly SnowflakeRow[], SqlError>;
  /** Stream decoded positional rows in column order, retaining duplicate labels. */
  readonly streamValues: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Stream.Stream<SnowflakeValueRow, SqlError>;
  /** Emit one positional-row batch per nonempty result partition, in server order. */
  readonly streamValueBatches: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Stream.Stream<readonly SnowflakeValueRow[], SqlError>;
  /** Return validated positional SQL API cells and column metadata for every partition. */
  readonly streamRawBatches: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Stream.Stream<SnowflakeRawBatch, SqlError>;
  readonly queryValues: (
    sql: string,
    binds?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => Effect.Effect<readonly SnowflakeValueRow[], SqlError>;
  /** Run trusted, standalone DML statements in a single transaction request. */
  readonly transactionBatch: (
    statements: readonly string[],
    submission?: SnowflakeSubmission
  ) => Effect.Effect<readonly string[], SqlError>;
}

export type { SnowflakeInsert } from "./insert.ts";

export { DialectNotSupportedError } from "./dialect.ts";

export type { SnowflakeRawBatch } from "./transport.ts";

export const SnowflakeClient = Context.Service<SnowflakeService>(
  "@rc312/snowflake/SnowflakeClient"
);

type PrepareRows<A extends SnowflakeRow | SnowflakeValueRow> = (
  columns: readonly SnowflakeColumn[]
) => Effect.Effect<SnowflakeRowDecoder<A>, SnowflakeValueError>;

type ResultSource = Effect.Effect<
  SnowflakeResultSet,
  SnowflakeTransportError | SnowflakeValueError
>;

const rawRows = () =>
  Effect.succeed((rows: SnowflakePartition) => Effect.succeed(rows));

const connectionSettings = Effect.fnUntraced(function* connectionSettings(
  config: SnowflakeSettings
) {
  const concurrency = config.partitionConcurrency ?? 4;
  const streamConcurrency = config.streamPartitionConcurrency ?? 1;

  if (
    [
      config.transformQueryNames,
      config.transformResultNames,
      config.resultCodecs,
    ].some(
      (transform) => transform !== undefined && !Predicate.isFunction(transform)
    )
  ) {
    return yield* invalidConfig(
      "Snowflake name transforms and result codecs must be functions"
    );
  }

  if (
    !isAccountIdentifier(config.account) ||
    (config.timeout !== undefined &&
      (!Number.isSafeInteger(config.timeout) ||
        config.timeout < 0 ||
        config.timeout > 604_800)) ||
    [concurrency, streamConcurrency].some(
      (value) => !Number.isSafeInteger(value) || value < 1 || value > 64
    )
  ) {
    return yield* invalidConfig(
      "Invalid Snowflake account identifier, partition concurrency or statement timeout"
    );
  }

  const { account, database, schema, role, warehouse, timeout, parameters } =
    config;

  const url = snowflakeOrigin(account, config.host);

  if (url === undefined) {
    return yield* invalidConfig(
      "Invalid Snowflake host. Expected a hostname with an optional HTTPS port"
    );
  }

  const settings = { database, parameters, role, schema, timeout, warehouse };

  for (const [key, value] of Object.entries(parameters ?? {})) {
    if (
      !Predicate.isString(value) ||
      key.toLowerCase() === "multi_statement_count" ||
      (key.toLowerCase() === "binary_output_format" &&
        value.toUpperCase() !== "HEX")
    ) {
      return yield* invalidConfig(
        "Session parameters require string values. The client controls statement counts and requires HEX binary output"
      );
    }
  }

  return { concurrency, settings, streamConcurrency, url };
});

export const make = Effect.fnUntraced(function* make(
  options: SnowflakeConfig
): Effect.fn.Return<
  SnowflakeService & SqlClient.SqlClient,
  SqlError,
  HttpClient | Reactivity.Reactivity
> {
  const config = yield* Effect.try({
    catch: () => invalidConfig("Invalid Snowflake configuration"),
    try: () => {
      const copy = { ...options };

      if (copy.parameters !== undefined) {
        copy.parameters = snapshotParameters(copy.parameters);
      }

      return copy;
    },
  });

  const { concurrency, settings, streamConcurrency, url } =
    yield* connectionSettings(config);

  const { resultCodecs } = config;

  const namedRows: PrepareRows<SnowflakeRow> = (columns) =>
    prepareSnowflakeRowDecoder(columns, "object", undefined, resultCodecs);

  const positionalRows: PrepareRows<SnowflakeValueRow> = (columns) =>
    // The transport already validates the shape and cells of raw partitions.
    resultCodecs === undefined &&
    columns.every((column) => column.type === "text" || column.type === "TEXT")
      ? rawRows()
      : prepareSnowflakeRowDecoder(columns, "array", undefined, resultCodecs);

  const token =
    "token" in config
      ? config.token
      : (yield* makeKeyPairToken(config).pipe(
          Effect.mapError((error) => sqlError(keyPairError(error)))
        )).pipe(Effect.mapError(keyPairError));

  const tokenType = "token" in config ? config.tokenType : "KEYPAIR_JWT";

  const transport = yield* makeTransport({
    async: config.asyncExecution,
    pollInterval: config.pollInterval,
    queryTimeout: config.queryTimeout,
    token,
    tokenType,
    url,
  }).pipe(Effect.mapError(sqlError));

  const prepareStatement = Effect.fnUntraced(function* prepareStatement(
    sql: string,
    params?: readonly unknown[]
  ) {
    const bindings =
      params === undefined || (Array.isArray(params) && params.length === 0)
        ? undefined
        : yield* encodeSnowflakeBindings(params);

    return { ...settings, bindings, statement: sql };
  });

  const executeStatement = (
    sql: string,
    params?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) =>
    Effect.flatMap(prepareStatement(sql, params), (statement) =>
      transport.execute(statement, submission)
    );

  const submitStatement: SnowflakeService["submitStatement"] = (
    sql,
    params,
    submission
  ) =>
    prepareStatement(sql, params).pipe(
      Effect.flatMap((statement) =>
        transport.submitStatement(statement, submission)
      ),
      Effect.mapError(sqlError)
    );

  const streamRawBatches: SnowflakeService["streamRawBatches"] = (
    sql,
    params,
    submission
  ) =>
    prepareStatement(sql, params).pipe(
      Effect.map((statement) =>
        transport.streamStatement(statement, submission, streamConcurrency)
      ),
      Stream.unwrap,
      Stream.mapError(sqlError)
    );

  const streamRawResultBatches: SnowflakeService["streamRawResultBatches"] = (
    handle
  ) =>
    transport
      .streamResult(handle, streamConcurrency)
      .pipe(Stream.mapError(sqlError));

  const partitions = <A extends SnowflakeRow | SnowflakeValueRow>(
    source: Stream.Stream<SnowflakeRawBatch, SqlError>,
    prepare: PrepareRows<A>
  ) =>
    Stream.suspend(() => {
      let decode: SnowflakeRowDecoder<A> | undefined;

      return source.pipe(
        Stream.mapEffect(
          Effect.fnUntraced(
            function* decodePartition({
              columns,
              rows,
              statementHandle,
            }: SnowflakeRawBatch) {
              decode ??= yield* prepare(columns);

              return yield* decode(rows).pipe(
                traceResultStage("decode.json", statementHandle)
              );
            },
            (effect, { partitionIndex, statementHandle }) =>
              effect.pipe(
                // oxlint-disable-next-line promise/prefer-await-to-callbacks -- Remap typed Effect decode failures.
                Effect.mapError((error) =>
                  sqlError(
                    locateSqlApiDecodeError(
                      error,
                      statementHandle,
                      partitionIndex
                    )
                  )
                )
              )
          )
        ),
        Stream.filter(Arr.isReadonlyArrayNonEmpty)
      );
    });

  const collect = <A extends SnowflakeRow | SnowflakeValueRow>(
    source: ResultSource,
    prepare: PrepareRows<A>
  ) =>
    Effect.gen(function* collectRows() {
      const result = yield* source;

      const locate = (index: number) => (error: SnowflakeValueError) =>
        locateSqlApiDecodeError(error, result.queryId, index);

      const decode = yield* prepare(result.rowType).pipe(
        Effect.mapError(locate(0))
      );

      const decodeRows = (rows: SnowflakePartition, index: number) =>
        decode(rows).pipe(
          Effect.mapError(locate(index)),
          traceResultStage("decode.json", result.queryId)
        );

      const first = yield* decodeRows(result.rows, 0);

      if (result.partitionCount === 1) {
        return first;
      }

      // Ordered finite concurrency releases each partition as it is appended.
      return yield* Stream.range(1, result.partitionCount - 1).pipe(
        Stream.mapEffect(
          (index) =>
            Effect.flatMap(result.fetchPartition(index), (rows) =>
              decodeRows(rows, index)
            ),
          { concurrency }
        ),
        Stream.runFold(
          () => [...first],
          (rows, partition) => {
            for (const row of partition) {
              rows.push(row);
            }

            return rows;
          }
        )
      );
    }).pipe(Effect.mapError(sqlError), Effect.scoped);

  const values: SnowflakeService["queryValues"] = (sql, params, submission) =>
    collect(executeStatement(sql, params, submission), positionalRows);

  const streamValueBatches = (
    sql: string,
    params?: readonly unknown[],
    submission?: SnowflakeSubmission
  ) => partitions(streamRawBatches(sql, params, submission), positionalRows);

  const streamResultValueBatches = (handle: string) =>
    partitions(streamRawResultBatches(handle), positionalRows);

  const namedMethods = (
    prepare: PrepareRows<SnowflakeRow>,
    queryNames?: SnowflakeSettings["transformQueryNames"]
  ) => {
    const streamBatches = (
      sql: string,
      params?: readonly unknown[],
      submission?: SnowflakeSubmission
    ) => partitions(streamRawBatches(sql, params, submission), prepare);

    const streamResultBatches = (handle: string) =>
      partitions(streamRawResultBatches(handle), prepare);

    return {
      getResult: (handle: string) =>
        collect(transport.getResult(handle), prepare),
      insertRows: (input: SnowflakeInsert, submission?: SnowflakeSubmission) =>
        collect(
          Effect.flatMap(prepareInsert(input, queryNames), (statement) =>
            transport.execute({ ...settings, ...statement }, submission)
          ),
          prepare
        ),
      query: (
        sql: string,
        params?: readonly unknown[],
        submission?: SnowflakeSubmission
      ) => collect(executeStatement(sql, params, submission), prepare),
      stream: (
        sql: string,
        params?: readonly unknown[],
        submission?: SnowflakeSubmission
      ) => Stream.flattenArray(streamBatches(sql, params, submission)),
      streamBatches,
      streamResult: (handle: string) =>
        Stream.flattenArray(streamResultBatches(handle)),
      streamResultBatches,
    };
  };

  const transactionBatch: SnowflakeService["transactionBatch"] =
    Effect.fnUntraced(function* transactionBatch(
      statements: readonly string[],
      submission?: SnowflakeSubmission
    ) {
      const batch = yield* Effect.try({
        catch: () =>
          sqlError(
            new SnowflakeTransportError({
              kind: "configuration",
              message:
                "Provide an array of one or more nonempty SQL statements",
              operation: "submit",
            })
          ),
        try: () => {
          if (!Array.isArray(statements) || statements.length === 0) {
            throw new TypeError("Expected a nonempty array of statements");
          }

          const sql = ["BEGIN TRANSACTION"];

          for (let i = 0; i < statements.length; i += 1) {
            const text: unknown = statements[i];

            if (
              !Object.hasOwn(statements, i) ||
              !Predicate.isString(text) ||
              text.trim().length === 0
            ) {
              throw new TypeError("Expected a nonempty SQL statement");
            }

            sql.push(text);
          }

          sql.push("COMMIT");

          return sql;
        },
      });

      return yield* transport
        .executeBatchHandles(
          {
            ...settings,
            statement: batch.join("\n;\n"),
          },
          batch.length,
          submission
        )
        .pipe(
          Effect.map((handles) => handles.slice(1, -1)),
          Effect.mapError(sqlError),
          Effect.scoped
        );
    });

  const { transformQueryNames, transformResultNames } = config;

  const mappedRows: PrepareRows<SnowflakeRow> =
    transformResultNames === undefined
      ? namedRows
      : (columns) =>
          prepareSnowflakeRowDecoder(
            columns,
            "object",
            transformResultNames,
            resultCodecs
          );

  const transformRows =
    transformResultNames === undefined ? undefined : useConfiguredNames;

  // Statement.withoutTransform passes undefined. For the configured callback, map
  // schema labels during decoding so each named row is allocated only once.
  const prepareConnectionRows = (
    transform: Parameters<Connection["execute"]>[2]
  ): PrepareRows<SnowflakeRow> => {
    if (transform === undefined) {
      return namedRows;
    }

    if (transform === transformRows) {
      return mappedRows;
    }

    return (columns) =>
      namedRows(columns).pipe(
        Effect.map((decode) => (rows) => Effect.map(decode(rows), transform))
      );
  };

  const execute: Connection["execute"] = (sql, params, transform) => {
    if (transform !== undefined && transform !== transformRows) {
      return Effect.map(
        collect(executeStatement(sql, params), namedRows),
        transform
      );
    }

    return collect(
      executeStatement(sql, params),
      prepareConnectionRows(transform)
    );
  };

  const connection: Connection = {
    execute,
    executeRaw: (sql, params) =>
      collect(executeStatement(sql, params), rawRows),
    executeStream(sql, params, transform) {
      return Stream.flattenArray(
        partitions(
          streamRawBatches(sql, params),
          prepareConnectionRows(transform)
        )
      );
    },
    executeUnprepared: execute,
    executeValues: values,
    executeValuesUnprepared: values,
  };

  const client = yield* SqlClient.make({
    acquirer: Effect.succeed(connection),
    compiler: makeCompiler(transformQueryNames),
    driver: "snowflake",
    spanAttributes: [["db.system.name", "snowflake"]],
    transactionAcquirer: Effect.fail(
      unsupported(
        "session.reserve",
        "Snowflake SQL API requires explicit transactions in one request"
      )
    ),
    transformRows,
  });

  const shared = {
    cancelStatement: (handle: string) =>
      transport.cancelStatement(handle).pipe(Effect.mapError(sqlError)),
    getResultValues: (handle: string) =>
      collect(transport.getResult(handle), positionalRows),
    queryValues: values,
    streamRawBatches,
    streamRawResultBatches,
    streamResultValueBatches,
    streamResultValues: (handle: string) =>
      Stream.flattenArray(streamResultValueBatches(handle)),
    streamValueBatches,
    streamValues: (
      sql: string,
      params?: readonly unknown[],
      submission?: SnowflakeSubmission
    ) => Stream.flattenArray(streamValueBatches(sql, params, submission)),
    submitStatement,
    transactionBatch,
  };

  return sqlViews(
    Object.assign(
      client,
      shared,
      namedMethods(mappedRows, transformQueryNames)
    ),
    { transformQueryNames, transformResultNames },
    () => namedMethods(namedRows)
  );
});

/** Use this layer to supply your own Effect HttpClient. */
export const layerWithHttpClient = (config: SnowflakeConfig) =>
  Layer.effectContext(
    Effect.map(make(config), (client) =>
      Context.make(SnowflakeClient, client).pipe(
        Context.add(SqlClient.SqlClient, client)
      )
    )
  ).pipe(Layer.provide(Reactivity.layer));

export const layer = (config: SnowflakeConfig) =>
  layerWithHttpClient(config).pipe(Layer.provide(FetchHttpClient.layer));

export const layerConfig = (config: Config.Wrap<SnowflakeConfig>) =>
  Layer.unwrap(Effect.map(Config.unwrap(config), layer));
