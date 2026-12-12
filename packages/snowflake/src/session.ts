import type { Scope } from "effect";
import {
  Cache,
  Config,
  Duration,
  Exit,
  Context,
  Effect,
  Layer,
  Option,
  Predicate,
  Redacted,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";

import { prepareArrayInsert, prepareInsert } from "./insert.ts";
import type { SnowflakeInsert } from "./insert.ts";
import {
  arrowColumnReaders,
  inspectSnowflakeArrowIpc,
  readSnowflakeArrow,
  validIndex,
} from "./internal/arrow.ts";
import type {
  ArrowBatch,
  ArrowBinaryMode,
  ArrowColumnReader,
} from "./internal/arrow.ts";
import { chunkTail } from "./internal/session-chunks.ts";
import {
  resultDecodeError,
  resultValueError,
} from "./internal/session-error.ts";
import { sessionArrowIpc } from "./internal/session-ipc.ts";
import { decodeJsonChunk } from "./internal/session-json.ts";
import {
  queryMethod,
  withCheckedId,
  validateQueryUuid,
} from "./internal/session-query-status.ts";
import type { SessionReservation } from "./internal/session-reservation.ts";
import {
  CloseSession,
  ReserveSession,
  SessionNaming,
  SessionReusable,
  SessionTransactionControl,
} from "./internal/session-reservation.ts";
import {
  withReservedSession,
  withSessionTransaction,
} from "./internal/session-transaction.ts";
import {
  // oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- The public layer owns this session.
  makeSessionTransport,
  SessionError,
  validateSessionSettings,
} from "./internal/session-transport.ts";
import type {
  ConnectorBindMap,
  SessionArrowResult,
  SessionJsonResult,
  SessionResult,
  SessionTransportOptions,
} from "./internal/session-transport.ts";
import { affectedRows, isDmlStatement } from "./internal/statement-result.ts";
import { traceQueryId, traceResultStage } from "./internal/tracing.ts";
import {
  applyColumnCodec,
  badCell,
  prepareProjection,
  resultCodecError,
} from "./internal/values.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- The session owns its signing key.
import { makeKeyPairToken } from "./key-pair.ts";
import type { SnowflakeTokenType } from "./transport.ts";
import {
  encodeSnowflakeBindings,
  prepareSnowflakeRowDecoder,
  SnowflakeValueError,
} from "./values.ts";
import type {
  SnowflakeBinding,
  SnowflakeColumn,
  SnowflakeColumnCodec,
  SnowflakeResultCodecs,
  SnowflakeRow,
  SnowflakeRowDecoder,
  SnowflakeValue,
  SnowflakeValueRow,
} from "./values.ts";

export { SessionError } from "./internal/session-transport.ts";

export { CurrentQueryTag } from "./query-tag.ts";

export type { ArrowBatch, ArrowBinaryMode } from "./internal/arrow.ts";

interface ConnectorNameTransforms {
  readonly transformQueryNames?: ((name: string) => string) | undefined;
  readonly transformResultNames?: ((name: string) => string) | undefined;
}

export interface ConnectorQueryOptions {
  readonly withoutTransforms?: boolean;
}

export interface ConnectorInsertOptions extends ConnectorQueryOptions {
  /** The scalar default expands VALUES tuples. Array binding sends one array per column. */
  readonly bindingMode?: "array" | "scalar";
}

export type ConnectorSessionConfig = Omit<SessionTransportOptions, "auth"> &
  ConnectorNameTransforms & {
    /** Arrow BINARY ownership. A view shares the result buffer. Default: copy. */
    readonly binaryMode?: ArrowBinaryMode;
    /** Convert selected columns in decoded named and positional rows. */
    readonly resultCodecs?: SnowflakeResultCodecs;
    /** Maximum parallel chunk reads for execute, query and queryValues. Default 4. */
    readonly chunkConcurrency?: number;
    /** Maximum parallel chunk reads for streams. Default 1, fetched on demand. */
    readonly streamChunkConcurrency?: number;
  } & (
    | {
        readonly token:
          | Redacted.Redacted<string>
          | Effect.Effect<Redacted.Redacted<string>, SessionError>;
        readonly tokenType?: SnowflakeTokenType;
      }
    | { readonly privateKey: Redacted.Redacted<string> }
  );

export interface ConnectorResult {
  readonly format: "arrow" | "json";
  readonly queryId: string;
  readonly names: readonly string[];
  /** Built-in sessions provide original column metadata in ordinal order. */
  readonly columns?: readonly SnowflakeColumn[] | undefined;
  readonly numRows: number;
  readonly batches: readonly ArrowBatch[];
  readonly statementTypeId?: number | undefined;
  /** Exact affected count when the server reports recognized DML counters. */
  readonly rowsAffected?: bigint | undefined;
}

/** The original column metadata of a described connector statement. */
export interface ConnectorDescription {
  readonly queryId: string;
  readonly columns: readonly SnowflakeColumn[];
  readonly numberOfBinds?: number;
}

export interface ConnectorArrowBatch extends ArrowBatch {
  readonly names: readonly string[];
  readonly queryId: string;
  /** Built-in sessions provide original column metadata in ordinal order. */
  readonly columns?: readonly SnowflakeColumn[] | undefined;
}

/** Read one Arrow column by ordinal, including from custom providers with only indexed access. */
export const readArrowColumn = (
  batch: ConnectorArrowBatch,
  column: number
): readonly SnowflakeValue[] => {
  if (!Number.isInteger(column) || column < 0 || column >= batch.names.length) {
    throw new RangeError("Arrow column index out of range");
  }

  return (
    batch.getColumn?.(column) ??
    Array.from({ length: batch.numRows }, (_, row) => batch.get(row, column))
  );
};

export interface ConnectorArrowIpcChunk {
  readonly bytes: Uint8Array;
  readonly queryId: string;
  readonly columns: readonly SnowflakeColumn[];
  readonly rowCount: number;
}

export interface ConnectorSessionService {
  /** @internal */
  readonly [SessionNaming]?: ConnectorNameTransforms;
  /** @internal */
  readonly [CloseSession]?: Effect.Effect<void>;
  /** @internal */
  readonly [SessionReusable]?: Effect.Effect<boolean>;
  /** @internal */
  readonly [SessionTransactionControl]?: (
    sql: string
  ) => Effect.Effect<void, SessionError>;
  /** @internal */
  readonly [ReserveSession]?: Effect.Effect<
    SessionReservation,
    SessionError,
    Scope.Scope
  >;
  /** Describe the statement through Snowflake without executing it. */
  readonly describe?: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Effect.Effect<ConnectorDescription, SessionError>;
  /** Execute once. Batches support indexed access and can outlive the session. Built-in Arrow batches also support bulk column reads. */
  readonly execute: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Effect.Effect<ConnectorResult, SessionError>;
  /** Request cancellation by query ID. Read status to confirm the terminal outcome. */
  readonly cancelQuery?: (queryId: string) => Effect.Effect<void, SessionError>;
  /** Read one query status. Unreserved pooled calls use a session checkout. */
  readonly getQueryStatus?: (
    queryId: string
  ) => Effect.Effect<string, SessionError>;
  /** Retrieve an existing query result without submitting another statement. */
  readonly getResultsFromQueryId?: (
    queryId: string
  ) => Effect.Effect<ConnectorResult, SessionError>;
  /** Insert a single batch of bound values and return the named DML result rows. */
  readonly insertRows?: (
    input: SnowflakeInsert,
    options?: ConnectorInsertOptions
  ) => Effect.Effect<readonly SnowflakeRow[], SessionError>;
  readonly query: (
    sql: string,
    binds?: readonly SnowflakeBinding[],
    options?: ConnectorQueryOptions
  ) => Effect.Effect<readonly SnowflakeRow[], SessionError>;
  readonly queryValues: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Effect.Effect<readonly SnowflakeValueRow[], SessionError>;
  readonly stream: (
    sql: string,
    binds?: readonly SnowflakeBinding[],
    options?: ConnectorQueryOptions
  ) => Stream.Stream<SnowflakeRow, SessionError>;
  /** Stream physical batches in result order without materializing row objects. */
  readonly streamArrowBatches: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Stream.Stream<ConnectorArrowBatch, SessionError>;
  /** Stream original Arrow IPC chunks with framing and row counts validated. */
  readonly streamArrowIpc?: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Stream.Stream<ConnectorArrowIpcChunk, SessionError>;
  readonly streamValues: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Stream.Stream<SnowflakeValueRow, SessionError>;
  /** Submit asynchronously and return the acknowledged ID outside managed transactions. */
  readonly submitAsync?: (
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) => Effect.Effect<string, SessionError>;
}

export const ConnectorSession = Context.Service<ConnectorSessionService>(
  "@rc312/snowflake/ConnectorSession"
);

export type { SnowflakeInsert } from "./insert.ts";

const sessionBindError = (error: SnowflakeValueError) =>
  new SessionError({
    columnIndex: error.columnIndex,
    kind: "configuration",
    message: error.message,
    operation: "bind",
    parameterIndex: error.parameterIndex,
    rowIndex: error.rowIndex,
  });

const prepareSessionInsert = (
  input: SnowflakeInsert,
  transformQueryNames: ConnectorNameTransforms["transformQueryNames"],
  options?: ConnectorQueryOptions
) =>
  prepareInsert(
    input,
    options?.withoutTransforms ? undefined : transformQueryNames
  ).pipe(Effect.mapError(sessionBindError));

/** @internal */
export const connectorInsertMode = (options?: ConnectorInsertOptions) => {
  const mode = options?.bindingMode;

  if (mode === undefined || mode === "array" || mode === "scalar") {
    return Effect.succeed(mode ?? "scalar");
  }

  return Effect.fail(
    new SessionError({
      kind: "configuration",
      message: "Snowflake insert bindingMode must be array or scalar",
      operation: "bind",
    })
  );
};

const resultError = (
  queryId: string,
  chunkIndex?: number,
  batchIndex?: number
) =>
  resultDecodeError(
    queryId,
    "Malformed or unsupported Snowflake Arrow result",
    chunkIndex,
    batchIndex
  );

const jsonInsteadOfArrow = (message: string, queryId: string) =>
  new SessionError({
    kind: "unsupported",
    message,
    operation: "decode",
    queryId,
  });

// A transport can return a slice of a larger allocation. Expose only the
// backing bytes for this IPC object when the caller can access its buffer.
const ipcBuffer = (bytes: Uint8Array) =>
  bytes.byteLength === bytes.buffer.byteLength ? bytes : new Uint8Array(bytes);

const openArrowParts = (
  {
    bytes,
    columns,
    queryId,
    remoteRows = 0,
    total,
    statementTypeId,
    chunks = [],
  }: SessionArrowResult,
  binaryMode: ConnectorSessionConfig["binaryMode"]
) =>
  Effect.try({
    catch: () => resultError(queryId, 0),
    try: () => {
      const inlineRows = total === undefined ? undefined : total - remoteRows;

      const decode = (
        data: Uint8Array,
        expectedRows: number | undefined
      ): ConnectorResult => ({
        ...readSnowflakeArrow(
          binaryMode === "view" ? ipcBuffer(data) : data,
          columns,
          expectedRows,
          binaryMode
        ),
        columns,
        format: "arrow",
        queryId,
        statementTypeId,
      });

      const first: ConnectorResult =
        bytes.length > 0
          ? decode(bytes, inlineRows)
          : {
              batches: [],
              columns,
              format: "arrow",
              names: columns.map(({ name }) => name),
              numRows: 0,
              queryId,
              statementTypeId,
            };

      const numRows = first.numRows + remoteRows;

      if (!Number.isSafeInteger(numRows)) {
        throw resultError(queryId);
      }

      const tail = (concurrency: number) =>
        chunkTail(
          chunks,
          (data, rows, chunkIndex) =>
            Effect.try({
              catch: () => resultError(queryId, chunkIndex),
              try: () => decode(data, rows),
            }).pipe(traceResultStage("decode.arrow", queryId)),
          concurrency
        );

      return { first, hasChunks: chunks.length > 0, numRows, tail };
    },
  }).pipe(traceResultStage("decode.arrow", queryId));

const openJsonRows = Effect.fnUntraced(function* openJsonRows<
  Row extends SnowflakeRow | SnowflakeValueRow,
>(
  { chunks = [], queryId, rows, total }: SessionJsonResult,
  prepare: Effect.Effect<SnowflakeRowDecoder<Row>, SnowflakeValueError>
) {
  // The transport has already validated and normalized the manifest count.
  const numRows = total ?? rows.length;

  const decodeRows = yield* prepare.pipe(
    Effect.mapError((error) => resultValueError(queryId, error))
  );

  const inline = (start = 0, end = rows.length) =>
    decodeRows(
      start === 0 && end === rows.length ? rows : rows.slice(start, end)
    ).pipe(
      traceResultStage("decode.json", queryId),
      Effect.mapError((failure) =>
        resultValueError(queryId, failure, 0, undefined, start)
      )
    );

  const tail = (concurrency: number) =>
    chunkTail(
      chunks,
      (bytes, expectedRows, chunkIndex) =>
        decodeJsonChunk(
          bytes,
          queryId,
          expectedRows,
          decodeRows,
          chunkIndex
        ).pipe(traceResultStage("decode.json", queryId)),
      concurrency
    );

  return {
    hasChunks: chunks.length > 0,
    inline,
    inlineCount: rows.length,
    numRows,
    tail,
  };
});

const openJsonParts = Effect.fnUntraced(function* openJsonParts(
  result: SessionJsonResult
) {
  const { columns, queryId, statementTypeId } = result;

  const plan = yield* openJsonRows(
    result,
    prepareSnowflakeRowDecoder(columns, "array")
  );

  const names = columns.map(({ name }) => name);

  const jsonPart = (values: readonly SnowflakeValueRow[]): ConnectorResult => {
    const batch: ArrowBatch = {
      get: (row, column) => {
        const value =
          validIndex(row, values.length) && validIndex(column, columns.length)
            ? values[row]?.[column]
            : undefined;

        if (value === undefined) {
          throw new RangeError("Snowflake result index is out of bounds");
        }

        return value;
      },
      numRows: values.length,
    };

    return {
      batches: values.length === 0 ? [] : [batch],
      columns,
      format: "json",
      names,
      numRows: values.length,
      queryId,
      statementTypeId,
    };
  };

  return {
    first: jsonPart(yield* plan.inline()),
    hasChunks: plan.hasChunks,
    numRows: plan.numRows,
    tail: (concurrency: number) => Stream.map(plan.tail(concurrency), jsonPart),
  };
});

interface ResultParts<A> {
  readonly first: A;
  readonly hasChunks: boolean;
  readonly tail: (concurrency: number) => Stream.Stream<A, SessionError>;
}

const orderedParts = <A>(
  { first, hasChunks, tail }: ResultParts<A>,
  limit: number
) => {
  const inline = Stream.succeed(first);

  return hasChunks ? Stream.concat(inline, tail(limit)) : inline;
};

interface JsonPlan<A> extends Omit<ResultParts<readonly A[]>, "first"> {
  readonly inlineCount: number;
  readonly inline: (
    start?: number,
    end?: number
  ) => Effect.Effect<readonly A[], SessionError>;
}

// The wire envelope is already validated. Only convert the requested page,
// including user codecs, before yielding control to the consumer.
const streamJsonRows = <A>(
  { inline, inlineCount, hasChunks, tail }: JsonPlan<A>,
  limit: number
) => {
  const first =
    inlineCount <= 256
      ? Stream.fromArrayEffect(inline())
      : Stream.paginate(0, (start) => {
          const end = Math.min(start + 256, inlineCount);

          return inline(start, end).pipe(
            Effect.map(
              (page) =>
                [
                  page,
                  end < inlineCount ? Option.some(end) : Option.none<number>(),
                ] as const
            )
          );
        });

  return hasChunks
    ? Stream.concat(first, Stream.flatMap(tail(limit), Stream.fromArray))
    : first;
};

const collectJsonRows = Effect.fnUntraced(function* collectJsonRows<A>(
  { inline, hasChunks, tail }: JsonPlan<A>,
  limit: number
) {
  const first = yield* inline();

  if (!hasChunks) {
    return first;
  }

  const rows = [...first];

  yield* Stream.runForEach(tail(limit), (partition) =>
    Effect.sync(() => {
      for (const row of partition) {
        rows.push(row);
      }
    })
  );

  return rows;
});

const openArrowIpc = (result: SessionResult, concurrency: number) => {
  if (result.format === "json") {
    return Effect.fail(
      jsonInsteadOfArrow(
        "Snowflake returned JSON instead of Arrow IPC",
        result.queryId
      )
    );
  }

  const {
    bytes,
    chunks = [],
    columns,
    queryId,
    remoteRows = 0,
    total,
  } = result;

  const inspect = (
    data: Uint8Array,
    expectedRows: number | undefined
  ): ConnectorArrowIpcChunk => ({
    bytes: ipcBuffer(data),
    columns,
    queryId,
    rowCount: inspectSnowflakeArrowIpc(data, columns, expectedRows),
  });

  return Effect.try({
    catch: () => resultError(queryId, 0),
    try: () => {
      const inlineRows = total === undefined ? undefined : total - remoteRows;

      const tail = chunkTail(
        chunks,
        (data, rows, chunkIndex) =>
          Effect.try({
            catch: () => resultError(queryId, chunkIndex),
            try: () => inspect(data, rows),
          }),
        concurrency
      );

      if (bytes.length === 0) {
        return tail;
      }

      const first = inspect(bytes, inlineRows);

      if (!Number.isSafeInteger(first.rowCount + remoteRows)) {
        throw resultError(queryId);
      }

      return Stream.concat(Stream.succeed(first), tail);
    },
  });
};

const withAffectedRows = (result: ConnectorResult) =>
  Effect.try({
    catch: () => resultError(result.queryId),
    try: () => {
      if (!isDmlStatement(result.statementTypeId) || result.numRows !== 1) {
        return result;
      }

      const batch = result.batches.find(({ numRows }) => numRows > 0);

      if (batch === undefined) {
        return result;
      }

      const count = affectedRows(
        result.statementTypeId,
        result.names,
        result.numRows,
        (column) => batch.get(0, column)
      );

      return count === undefined ? result : { ...result, rowsAffected: count };
    },
  });

type Project<A> = (
  readers: readonly ArrowColumnReader[],
  start: number,
  end: number,
  names: readonly string[]
) => A[];

const positional: Project<SnowflakeValueRow> = (readers, start, end) => {
  const rows: SnowflakeValue[][] = [];

  for (let row = start; row < end; row += 1) {
    // oxlint-disable-next-line unicorn/no-new-array -- Reserve the known row width; the decoder fills every slot.
    rows.push(new Array<SnowflakeValue>(readers.length));
  }

  for (const [column, read] of readers.entries()) {
    let row = start;

    try {
      for (const values of rows) {
        values[column] = read(row);
        row += 1;
      }
    } catch (error) {
      throw error instanceof SnowflakeValueError ? error : badCell(row, column);
    }
  }

  return rows;
};

const named: Project<SnowflakeRow> = (readers, start, end, names) => {
  const rows: Record<string, SnowflakeValue>[] = [];

  for (let row = start; row < end; row += 1) {
    rows.push({});
  }

  for (const [column, read] of readers.entries()) {
    const name = names[column];

    if (name === undefined) {
      throw new RangeError("Arrow projected column does not have a name");
    }

    let row = start;

    try {
      if (name === "__proto__") {
        for (const values of rows) {
          Object.defineProperty(values, name, {
            configurable: true,
            enumerable: true,
            value: read(row),
            writable: true,
          });
          row += 1;
        }
      } else {
        for (const values of rows) {
          values[name] = read(row);
          row += 1;
        }
      }
    } catch (error) {
      throw error instanceof SnowflakeValueError ? error : badCell(row, column);
    }
  }

  return rows;
};

const withColumnCodecs = (
  readers: readonly ArrowColumnReader[],
  codecs: readonly (SnowflakeColumnCodec | undefined)[]
) =>
  readers.map((read, index): ArrowColumnReader => {
    const codec = codecs[index];

    if (codec === undefined) {
      return read;
    }

    return (row) => {
      const value = read(row);

      if (value === null) {
        return null;
      }

      try {
        return applyColumnCodec(codec, value);
      } catch {
        throw resultCodecError(index, row);
      }
    };
  });

const rowsOf = <A>(
  result: ConnectorResult,
  chunkIndex: number,
  project: Project<A>,
  names = result.names,
  codecs?: readonly (SnowflakeColumnCodec | undefined)[]
) =>
  Stream.fromArray(result.batches).pipe(
    Stream.zipWithIndex,
    Stream.flatMap(([batch, batchIndex]) => {
      const readers = arrowColumnReaders(batch);

      if (readers === undefined) {
        return Stream.fail(resultError(result.queryId, chunkIndex, batchIndex));
      }

      const prepared =
        codecs === undefined ? readers : withColumnCodecs(readers, codecs);

      return Stream.paginate(0, (start) =>
        Effect.try({
          catch: (error) =>
            error instanceof SnowflakeValueError
              ? resultValueError(result.queryId, error, chunkIndex, batchIndex)
              : resultError(result.queryId, chunkIndex, batchIndex),
          try: () => {
            const end = Math.min(start + 256, batch.numRows);

            // One page bounds work and storage demand. Read each source
            // column directly so its getter stays stable across the page.
            return [
              project(prepared, start, end, names),
              end < batch.numRows ? Option.some(end) : Option.none<number>(),
            ] as const;
          },
        })
      );
    })
  );

const sessionBindings = (binds?: readonly SnowflakeBinding[]) =>
  binds === undefined || (Array.isArray(binds) && binds.length === 0)
    ? Effect.undefined
    : encodeSnowflakeBindings(binds).pipe(Effect.mapError(sessionBindError));

const signingError = () =>
  new SessionError({
    kind: "configuration",
    message: "Could not create the Snowflake session credential",
    operation: "configure",
  });

const sessionAuth = Effect.fnUntraced(function* sessionAuth(
  config: ConnectorSessionConfig
): Effect.fn.Return<SessionTransportOptions["auth"], SessionError> {
  if ("privateKey" in config) {
    if (
      "token" in config ||
      "tokenType" in config ||
      !Predicate.isString(config.username) ||
      !Redacted.isRedacted(config.privateKey) ||
      !Predicate.isString(Redacted.value(config.privateKey))
    ) {
      return yield* signingError();
    }

    // Import once on first login. A failed import can be retried, and
    // the signer retains responsibility for JWT refresh and clock skew.
    const signer = yield* Cache.makeWith(
      (_key: "signer") => makeKeyPairToken(config),
      {
        capacity: 1,
        timeToLive: (exit) =>
          Exit.isSuccess(exit) ? Duration.infinity : Duration.zero,
      }
    );

    return {
      token: Cache.get(signer, "signer").pipe(
        Effect.flatten,
        Effect.mapError(signingError)
      ),
      type: "SNOWFLAKE_JWT",
    };
  }

  if (
    ![undefined, "KEYPAIR_JWT", "PROGRAMMATIC_ACCESS_TOKEN", "OAUTH"].includes(
      config.tokenType
    )
  ) {
    return yield* new SessionError({
      kind: "configuration",
      message: "Unsupported Snowflake connector credential type",
      operation: "configure",
    });
  } else if (
    !Effect.isEffect(config.token) &&
    (!Redacted.isRedacted(config.token) ||
      !Predicate.isString(Redacted.value(config.token)) ||
      Redacted.value(config.token).length === 0)
  ) {
    return yield* new SessionError({
      kind: "configuration",
      message: "Missing Snowflake connector credential",
      operation: "configure",
    });
  }

  return {
    token: config.token,
    type:
      config.tokenType === "KEYPAIR_JWT"
        ? "SNOWFLAKE_JWT"
        : (config.tokenType ?? "OAUTH"),
  };
});

const freezeColumns = (result: SessionResult) => {
  // All partitions are validated against the same manifest exposed to callers.
  for (const column of result.columns) {
    Object.freeze(column);
  }

  Object.freeze(result.columns);

  return result;
};

const openPhysicalSession = Effect.fnUntraced(function* openPhysicalSession(
  config: ConnectorSessionConfig,
  concurrency: number,
  streamConcurrency: number,
  login: ReturnType<typeof makeSessionTransport>
) {
  const transport = yield* login;
  const { transformQueryNames, transformResultNames } = config;
  const { binaryMode, resultCodecs } = config;

  const arrowParts = (result: SessionArrowResult) =>
    openArrowParts(result, binaryMode);

  const arrowRows = <A>(
    result: SessionArrowResult,
    limit: number,
    project: Project<A>,
    options?: ConnectorQueryOptions
  ) =>
    Effect.gen(function* openArrowRows() {
      const plan = yield* arrowParts(result);

      const { names, codecs } = yield* prepareProjection(
        result.columns,
        project === named ? plan.first.names : undefined,
        options?.withoutTransforms ? undefined : transformResultNames,
        resultCodecs
      ).pipe(
        Effect.mapError((error) => resultValueError(result.queryId, error))
      );

      return orderedParts(plan, limit).pipe(
        Stream.zipWithIndex,
        Stream.flatMap(([part, chunkIndex]) =>
          rowsOf(part, chunkIndex, project, names, codecs)
        )
      );
    });

  const positionalArrowRows = (result: SessionArrowResult, limit: number) =>
    arrowRows(result, limit, positional);

  const positionalJsonRows = (result: SessionJsonResult) =>
    openJsonRows(
      result,
      prepareSnowflakeRowDecoder(
        result.columns,
        "array",
        undefined,
        resultCodecs
      )
    );

  const submitEncoded = (sql: string, bindings?: ConnectorBindMap) =>
    transport.query(sql, bindings).pipe(Effect.map(freezeColumns));

  const submit = Effect.fn("Snowflake.Connector.query")(function* submit(
    sql: string,
    binds?: readonly SnowflakeBinding[]
  ) {
    const bindings = yield* sessionBindings(binds);

    return yield* submitEncoded(sql, bindings);
  });

  const submitDetached = Effect.fn("Snowflake.Connector.submitAsync")(
    function* submitDetached(sql: string, binds?: readonly SnowflakeBinding[]) {
      const bindings = yield* sessionBindings(binds);

      return yield* transport.submitAsync(sql, bindings);
    }
  );

  const describeStatement = Effect.fn("Snowflake.Connector.describe")(
    function* describeStatement(
      sql: string,
      binds?: readonly SnowflakeBinding[]
    ) {
      const bindings = yield* sessionBindings(binds);

      return yield* transport.describe(sql, bindings);
    }
  );

  const resultParts = (result: SessionResult) =>
    result.format === "arrow" ? arrowParts(result) : openJsonParts(result);

  const collectResult = Effect.fnUntraced(function* collectResult(
    result: SessionResult
  ) {
    const { first, hasChunks, numRows, tail } = yield* resultParts(result);

    if (!hasChunks) {
      return yield* withAffectedRows(first);
    }

    const batches = [...first.batches];
    yield* Stream.runForEach(tail(concurrency), (part) =>
      Effect.sync(() => {
        for (const batch of part.batches) {
          batches.push(batch);
        }
      })
    );

    return yield* withAffectedRows({ ...first, batches, numRows });
  });

  const execute: ConnectorSessionService["execute"] = Effect.fn(
    "Snowflake.Connector.execute"
  )(function* execute(sql, binds) {
    return yield* submit(sql, binds).pipe(Effect.flatMap(collectResult));
  });

  const namedJsonRows = (
    result: SessionJsonResult,
    options: ConnectorQueryOptions | undefined
  ) =>
    openJsonRows(
      result,
      prepareSnowflakeRowDecoder(
        result.columns,
        "object",
        options?.withoutTransforms ? undefined : transformResultNames,
        resultCodecs
      )
    );

  const namedArrowRows = (
    result: SessionArrowResult,
    limit: number,
    options: ConnectorQueryOptions | undefined
  ) => arrowRows(result, limit, named, options);

  const collectNamed = (
    result: SessionResult,
    options: ConnectorQueryOptions | undefined
  ) =>
    result.format === "json"
      ? namedJsonRows(result, options).pipe(
          Effect.flatMap((plan) => collectJsonRows(plan, concurrency))
        )
      : namedArrowRows(result, concurrency, options).pipe(
          Effect.flatMap(Stream.runCollect)
        );

  const insert = Effect.fn("Snowflake.Connector.insertRows")(function* insert(
    input: SnowflakeInsert,
    options?: ConnectorInsertOptions
  ) {
    const mode = yield* connectorInsertMode(options);

    const prepared =
      mode === "array"
        ? yield* prepareArrayInsert(
            input,
            options?.withoutTransforms ? undefined : transformQueryNames
          ).pipe(Effect.mapError(sessionBindError))
        : yield* prepareSessionInsert(input, transformQueryNames, options);

    const result = yield* submitEncoded(prepared.statement, prepared.bindings);

    return yield* collectNamed(result, options);
  });

  const submitStream = (sql: string, binds?: readonly SnowflakeBinding[]) =>
    submit(sql, binds).pipe(Effect.tap(({ queryId }) => traceQueryId(queryId)));

  const session: Required<ConnectorSessionService> = {
    cancelQuery: transport.cancelQuery,
    [CloseSession]: transport.close,
    describe: describeStatement,
    execute,
    getQueryStatus: transport.getQueryStatus,
    getResultsFromQueryId: queryMethod("result", (queryId) =>
      withCheckedId(transport.getResult, queryId).pipe(
        Effect.map(freezeColumns),
        Effect.flatMap(collectResult)
      )
    ),
    insertRows: insert,
    query: (sql, binds, options) =>
      submit(sql, binds).pipe(
        Effect.flatMap((result) => collectNamed(result, options))
      ),
    queryValues: (sql, binds) =>
      submit(sql, binds).pipe(
        Effect.flatMap((result) =>
          result.format === "json"
            ? positionalJsonRows(result).pipe(
                Effect.flatMap((plan) => collectJsonRows(plan, concurrency))
              )
            : positionalArrowRows(result, concurrency).pipe(
                Effect.flatMap(Stream.runCollect)
              )
        )
      ),
    [ReserveSession]: transport.reservation,
    [SessionReusable]: transport.reusable,
    [SessionTransactionControl]: transport.control,
    [SessionNaming]: { transformQueryNames, transformResultNames },
    stream: (sql, binds, options) =>
      Stream.unwrap(
        submitStream(sql, binds).pipe(
          Effect.flatMap((result) =>
            result.format === "json"
              ? namedJsonRows(result, options).pipe(
                  Effect.map((plan) => streamJsonRows(plan, streamConcurrency))
                )
              : namedArrowRows(result, streamConcurrency, options)
          )
        )
      ).pipe(Stream.withSpan("Snowflake.Connector.stream")),
    streamArrowBatches: (sql, binds) =>
      Stream.unwrap(
        Effect.gen(function* openArrowBatches() {
          const result = yield* submitStream(sql, binds);

          if (result.format === "json") {
            return yield* jsonInsteadOfArrow(
              "Snowflake returned JSON instead of physical Arrow batches",
              result.queryId
            );
          }

          const plan = yield* arrowParts(result);

          return Stream.flatMap(
            orderedParts(plan, streamConcurrency),
            ({ batches, columns, names, queryId }) =>
              Stream.fromArray(batches).pipe(
                Stream.map((batch) => ({ ...batch, columns, names, queryId }))
              )
          );
        })
      ).pipe(Stream.withSpan("Snowflake.Connector.streamArrowBatches")),
    streamArrowIpc: (sql, binds) =>
      Stream.unwrap(
        submitStream(sql, binds).pipe(
          Effect.flatMap((result) => openArrowIpc(result, streamConcurrency))
        )
      ).pipe(Stream.withSpan("Snowflake.Connector.streamArrowIpc")),
    streamValues: (sql, binds) =>
      Stream.unwrap(
        submitStream(sql, binds).pipe(
          Effect.flatMap((result) =>
            result.format === "json"
              ? positionalJsonRows(result).pipe(
                  Effect.map((plan) => streamJsonRows(plan, streamConcurrency))
                )
              : positionalArrowRows(result, streamConcurrency)
          )
        )
      ).pipe(Stream.withSpan("Snowflake.Connector.streamValues")),
    submitAsync: submitDetached,
  };

  return session;
});

/** @internal */
export const validateConnectorSessionConfig = Effect.fnUntraced(
  function* validateConnectorSessionConfig(input: ConnectorSessionConfig) {
    if (!Predicate.isObject(input)) {
      return yield* new SessionError({
        kind: "configuration",
        message: "Invalid Snowflake connector configuration",
        operation: "configure",
      });
    }

    const config = yield* Effect.try({
      catch: () =>
        new SessionError({
          kind: "configuration",
          message: "Could not read Snowflake connector options",
          operation: "configure",
        }),
      try: (): ConnectorSessionConfig => ({ ...input }),
    });

    const settings = yield* validateSessionSettings(config);

    if (![undefined, "copy", "view"].includes(config.binaryMode)) {
      return yield* new SessionError({
        kind: "configuration",
        message: "Snowflake binaryMode must be copy or view",
        operation: "configure",
      });
    }

    if (
      [
        config.transformQueryNames,
        config.transformResultNames,
        config.resultCodecs,
      ].some((mapper) => mapper !== undefined && !Predicate.isFunction(mapper))
    ) {
      return yield* new SessionError({
        kind: "configuration",
        message:
          "Snowflake name transformations and result codecs must be functions",
        operation: "configure",
      });
    }

    const concurrency = config.chunkConcurrency ?? 4;
    const streamConcurrency = config.streamChunkConcurrency ?? 1;

    if (
      [concurrency, streamConcurrency].some(
        (n) => !Number.isSafeInteger(n) || n < 1 || n > 64
      )
    ) {
      return yield* new SessionError({
        kind: "configuration",
        message:
          "Snowflake chunk concurrency must be an integer between 1 and 64",
        operation: "configure",
      });
    }

    const auth = yield* sessionAuth(config);

    const acquire = openPhysicalSession(
      config,
      concurrency,
      streamConcurrency,
      makeSessionTransport({ ...config, auth }, settings)
    );

    const { transformQueryNames, transformResultNames } = config;

    return {
      acquire,
      concurrency,
      naming: { transformQueryNames, transformResultNames },
      streamConcurrency,
    };
  }
);

/** Open a single scoped connector session using the supplied Effect HttpClient. */
export const make = Effect.fnUntraced(function* make(
  config: ConnectorSessionConfig
) {
  const { acquire } = yield* validateConnectorSessionConfig(config);
  const session: ConnectorSessionService = yield* acquire;

  return session;
});

export const layerWithHttpClient = (config: ConnectorSessionConfig) =>
  Layer.effect(ConnectorSession, make(config));

/** Request cancellation of a connector query. This resolves on acknowledgement. */
export const cancelQuery = (queryId: string) =>
  validateQueryUuid(queryId, "cancel").pipe(
    Effect.flatMap((id) =>
      ConnectorSession.use((session) =>
        session.cancelQuery
          ? withCheckedId(session.cancelQuery, id, session)
          : Effect.fail(
              new SessionError({
                kind: "unsupported",
                message:
                  "The supplied Snowflake session does not support cancellation by query ID",
                operation: "cancel",
                queryId: id,
              })
            )
      )
    )
  );

/** Describe SQL on the contextual connector without executing it. */
export const describe = (sql: string, binds?: readonly SnowflakeBinding[]) =>
  ConnectorSession.use(
    (session) =>
      session.describe?.(sql, binds) ??
      Effect.fail(
        new SessionError({
          kind: "unsupported",
          message: "The supplied Snowflake session does not support describe",
          operation: "describe",
        })
      )
  );

/** Read one status snapshot. An unreserved pooled call checks out a session. */
export const getQueryStatus = (queryId: string) =>
  validateQueryUuid(queryId).pipe(
    Effect.flatMap((id) =>
      ConnectorSession.use((session) =>
        session.getQueryStatus
          ? withCheckedId(session.getQueryStatus, id, session)
          : Effect.fail(
              new SessionError({
                kind: "unsupported",
                message:
                  "The supplied Snowflake session does not support query status",
                operation: "status",
              })
            )
      )
    )
  );

/** Retrieve existing result batches. An unreserved pooled call checks out a session. */
export const getResultsFromQueryId = (queryId: string) =>
  validateQueryUuid(queryId, "result").pipe(
    Effect.flatMap((id) =>
      ConnectorSession.use((session) =>
        session.getResultsFromQueryId
          ? withCheckedId(session.getResultsFromQueryId, id, session)
          : Effect.fail(
              new SessionError({
                kind: "unsupported",
                message:
                  "The supplied Snowflake session does not support result retrieval by query ID",
                operation: "result",
              })
            )
      )
    )
  );

/** Submit asynchronously and return its acknowledged query ID outside managed transactions. */
export const submitAsync = (sql: string, binds?: readonly SnowflakeBinding[]) =>
  ConnectorSession.use(
    (session) =>
      session.submitAsync?.(sql, binds) ??
      Effect.fail(
        new SessionError({
          kind: "unsupported",
          message:
            "The supplied Snowflake session does not support asynchronous submission",
          operation: "submit",
        })
      )
  );

/** Insert one batch using the contextual connector and return its named DML rows. */
export const insertRows = (
  input: SnowflakeInsert,
  options?: ConnectorInsertOptions
) =>
  Effect.gen(function* contextualInsertRows() {
    const mode = yield* connectorInsertMode(options);
    const session = yield* ConnectorSession;

    if (session.insertRows !== undefined) {
      return yield* session.insertRows(input, options);
    }

    if (mode === "array") {
      return yield* new SessionError({
        kind: "unsupported",
        message: "This Snowflake session does not support array-bound inserts",
        operation: "bind",
      });
    }

    const { statement, bindings } = yield* prepareSessionInsert(
      input,
      session[SessionNaming]?.transformQueryNames,
      options
    );

    return yield* session.query(statement, Object.values(bindings), options);
  });

/** Stream exact Arrow IPC from the contextual connector. Each chunk remains owned by its consumer. */
export const streamArrowIpc = (
  sql: string,
  binds?: readonly SnowflakeBinding[]
): Stream.Stream<
  ConnectorArrowIpcChunk,
  SessionError,
  ConnectorSessionService
> =>
  Stream.unwrap(
    ConnectorSession.use((session) =>
      Effect.succeed(sessionArrowIpc(session, sql, binds))
    )
  );

/** Run connector operations on one session, committing on success and rolling back on failure. */
export const withTransaction = <A, E, R>(program: Effect.Effect<A, E, R>) =>
  ConnectorSession.use((session) =>
    withSessionTransaction(session, (lease) => lease.provide(program))
  );

/** Reserve one physical session for the program, including its connector streams and queries. */
export const withSession = <A, E, R>(program: Effect.Effect<A, E, R>) =>
  ConnectorSession.use((session) =>
    withReservedSession(session, (lease) => lease.provide(program))
  );

export const layer = (config: ConnectorSessionConfig) =>
  layerWithHttpClient(config).pipe(Layer.provide(FetchHttpClient.layer));

/** Create a connector session from Effect configuration. */
export const layerConfig = (config: Config.Wrap<ConnectorSessionConfig>) =>
  Layer.unwrap(Effect.map(Config.unwrap(config), layer));
