import { CurrentQueryTag, SnowflakeClient } from "@rc312/snowflake";
import type {
  SnowflakeRawBatch,
  SnowflakeService,
  SnowflakeInsert,
} from "@rc312/snowflake";
import { createClient } from "@rc312/snowflake/js";
import type { SnowflakeRawBatch as JavaScriptRawBatch } from "@rc312/snowflake/js";
import {
  ConnectorSession,
  describe,
  getQueryStatus,
  getResultsFromQueryId,
  insertRows,
  layer,
  streamArrowIpc,
  submitAsync,
} from "@rc312/snowflake/session";
import type {
  ConnectorArrowBatch,
  ConnectorArrowIpcChunk,
  ConnectorDescription,
  ConnectorInsertOptions,
  ConnectorResult,
  ConnectorSessionConfig,
  ConnectorSessionService,
  SessionError,
} from "@rc312/snowflake/session";
import { openPool, openSession } from "@rc312/snowflake/session-js";
import type {
  ConnectorArrowIpcChunk as JsArrowIpcChunk,
  ConnectorDescription as JsConnectorDescription,
  SessionAdapterConnection,
  SessionAdapterPool,
  SessionConnection,
  SessionInsertOptions,
  SessionLifecycleOptions,
  SessionNamedQueryOptions,
  SessionOptions,
  SessionPoolOptions,
  SessionRequestOptions,
  SessionStatementOptions,
  SnowflakeTokenProvider,
} from "@rc312/snowflake/session-js";
import { ready } from "@rc312/snowflake/session-pool";
import { poolLayerConfig } from "@rc312/snowflake/session-sql";
import type {
  SnowflakeBinding,
  SnowflakeCell,
  SnowflakeColumn,
  SnowflakeField,
  SnowflakeMap,
  SnowflakeObject,
  SnowflakeRow,
  SnowflakeValue,
  SnowflakeValueRow,
} from "@rc312/snowflake/values";
import { Config, Effect, Redacted, Stream } from "effect";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

export const effectRaw = SnowflakeClient.pipe(
  Effect.map(
    (client: SnowflakeService) =>
      client.streamRawBatches("SELECT VALUE") satisfies Stream.Stream<
        SnowflakeRawBatch,
        SqlError
      >
  )
);

export const taggedRows = SqlClient.SqlClient.use(
  (sql) =>
    sql<{
      readonly ID: bigint;
    }>`SELECT ${9_007_199_254_740_993n} AS ID` satisfies Effect.Effect<
      readonly { readonly ID: bigint }[],
      SqlError
    >
).pipe(Effect.provideService(CurrentQueryTag, "packed-typecheck"));

export const js = createClient({
  account: "packed-test",
  token: "fixture-token",
  transformResultNames: (name) => name.toLowerCase(),
});

// @ts-expect-error Positional output has no name transformation.
js.queryValues("SELECT 1", [], { withoutTransforms: true });

// @ts-expect-error Cancellation has no name transformation.
js.cancelStatement("q", { withoutTransforms: true });

export const raw: AsyncIterable<JavaScriptRawBatch> = js.streamRawBatches(
  "SELECT VALUE",
  [],
  { queryTag: "export" }
);

export const typed: AsyncIterable<readonly SnowflakeRow[]> =
  js.streamBatches("SELECT VALUE");

export const positional: AsyncIterable<SnowflakeValueRow> =
  js.streamValues("SELECT ID, ID");

export const promiseRows: Promise<readonly SnowflakeRow[]> = js.query(
  "SELECT ? AS ID",
  [9_007_199_254_740_993n]
);

// @ts-expect-error The Promise API rejects arbitrary objects as scalar binds.
js.query("SELECT ?", [{ id: 1n }]);

export const positionalBatches: AsyncIterable<readonly SnowflakeValueRow[]> =
  js.streamResultValueBatches("handle");

export const vectorColumn = {
  name: "V",
  type: "vector",
  vectorDimension: 2,
  vectorElementType: "INT",
} satisfies SnowflakeColumn;

export const vectorValue: SnowflakeValue = [42, -1] as const;

export const structuredMap: SnowflakeMap = new Map([
  [9_007_199_254_740_993n, { amounts: ["1.2500", null] }],
]);

export const structuredObject: SnowflakeObject = { map: structuredMap };
export const structuredArray: SnowflakeValue = [structuredObject, null];

// @ts-expect-error Bind structured input as JSON text with an explicit SQL cast.
export const unsupportedObjectBinding: SnowflakeBinding = structuredObject;

// @ts-expect-error A decoded MAP cannot be used as a scalar bind.
export const unsupportedMapBinding: SnowflakeBinding = structuredMap;

export const nestedResultFields = (
  column: SnowflakeColumn
): readonly SnowflakeField[] => column.fields ?? [];

export const elementDescription = {
  fields: [
    { nullable: false, type: "text" },
    { fields: [{ precision: 20, scale: 4, type: "fixed" }], type: "array" },
  ],
  name: "M",
  type: "map",
} satisfies SnowflakeColumn;

// @ts-expect-error Ordinary vectors are result values, not positional bindings.
export const unsupportedVectorBinding: SnowflakeBinding = vectorValue;

// @ts-expect-error Raw SQL API batches expose VECTOR as wire text or NULL.
export const unsupportedRawVector: SnowflakeCell = vectorValue;

export const selectFirstCell = ConnectorSession.use((client) =>
  Effect.map(client.execute("SELECT 1"), (result) =>
    result.batches[0]?.get(0, 0)
  )
);

export const resultSchema = async (
  session: SessionConnection
): Promise<readonly SnowflakeColumn[] | undefined> => {
  const result = await session.execute("SELECT 1");

  return result.columns;
};

export const effectDescribe: Effect.Effect<
  ConnectorDescription,
  SessionError,
  ConnectorSessionService
> = describe("SELECT ? AS ID", [1n]).pipe(
  Effect.provideService(CurrentQueryTag, "describe")
);

export const describeOnPool = (
  pool: Awaited<ReturnType<typeof openPool>>,
  signal: AbortSignal
): Promise<JsConnectorDescription> =>
  pool.withSession(
    (session, scopedSignal) =>
      session.describe("SELECT ? AS ID", [1n], { signal: scopedSignal }),
    { queryTag: "describe", signal }
  );

export const effectStatus: Effect.Effect<
  string,
  SessionError,
  ConnectorSessionService
> = getQueryStatus("00000000-0000-4000-8000-000000000001");

export const effectSubmit: Effect.Effect<
  string,
  SessionError,
  ConnectorSessionService
> = submitAsync("SELECT ? AS ID", [42n]);

export const submitOnSession = (
  session: Awaited<ReturnType<typeof openSession>>,
  signal: AbortSignal
): Promise<string> =>
  session.submitAsync("SELECT ? AS ID", [42n], { queryTag: "submit", signal });

export const effectResult: Effect.Effect<
  ConnectorResult,
  SessionError,
  ConnectorSessionService
> = getResultsFromQueryId("00000000-0000-4000-8000-000000000001");

export const resultOnConnection = (
  connection: SessionConnection,
  signal: AbortSignal
): Promise<ConnectorResult> =>
  connection.getResultsFromQueryId("00000000-0000-4000-8000-000000000001", {
    signal,
  });

export const statusOnPool = (
  pool: Awaited<ReturnType<typeof openPool>>,
  signal: AbortSignal
): Promise<string> =>
  pool.withSession(
    (session, scopedSignal) =>
      session.getQueryStatus("00000000-0000-4000-8000-000000000001", {
        signal: scopedSignal,
      }),
    { signal }
  );

export const arrowBatches = ConnectorSession.pipe(
  Effect.map(
    (client) =>
      client.streamArrowBatches("SELECT 1") satisfies Stream.Stream<
        ConnectorArrowBatch,
        SessionError
      >
  )
);

export const jsArrowBatches = (
  client: Awaited<ReturnType<typeof openSession>>
): AsyncIterable<ConnectorArrowBatch> =>
  client.streamArrowBatches("SELECT 1", [], { queryTag: "column scan" });

export const batchColumn = (
  batch: ConnectorArrowBatch,
  index: number
): readonly SnowflakeValue[] | undefined => batch.getColumn?.(index);

export const effectArrowColumns = ConnectorSession.pipe(
  Effect.map(
    (client) =>
      client
        .streamArrowBatches("SELECT 1")
        .pipe(
          Stream.map((batch) => batchColumn(batch, 0))
        ) satisfies Stream.Stream<
        readonly SnowflakeValue[] | undefined,
        SessionError
      >
  )
);

export const arrowIpc: Stream.Stream<
  ConnectorArrowIpcChunk,
  SessionError,
  ConnectorSessionService
> = streamArrowIpc("SELECT ? AS ID", [1n]);

export const jsArrowIpc = (
  connection: SessionConnection,
  signal: AbortSignal
): AsyncIterable<JsArrowIpcChunk> =>
  connection.streamArrowIpc("SELECT ? AS ID", [1n], { signal });

export const committedWrites = (
  client: Awaited<ReturnType<typeof openSession>>
): Promise<bigint | undefined> =>
  client.transaction(async (tx, signal) => {
    // @ts-expect-error A managed transaction cannot detach work.
    tx.submitAsync("SELECT 1");

    const result = await tx.execute(
      "INSERT INTO ORDERS (ID) VALUES (?)",
      [1n],
      { signal }
    );

    return result.rowsAffected;
  });

export { layer as connectorSql } from "@rc312/snowflake/session-sql";

export { layer as connectorPool } from "@rc312/snowflake/session-pool";

export { poolLayer as connectorSqlPool } from "@rc312/snowflake/session-sql";

export const openReadSession = () =>
  openSession({
    account: "fixture",
    resultFormat: "json",
    token: "fixture",
    transformResultNames: (name) => name.toLowerCase(),
    username: "fixture",
  });

export const connectorNamedBatches = (
  session: SessionConnection,
  signal: AbortSignal
): AsyncIterable<readonly SnowflakeRow[]> =>
  session.streamBatches("SELECT ?", [1n], { queryTag: "export", signal });

export const connectorValueBatches = (
  session: SessionConnection
): AsyncIterable<readonly SnowflakeValueRow[]> =>
  session.streamValueBatches("SELECT 1 AS ID, 2 AS ID");

const patSession = {
  account: "fixture",
  binaryMode: "view",
  token: "fixture-pat",
  tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
  username: "fixture",
} satisfies SessionOptions;

const patEffectConfig = {
  ...patSession,
  token: Effect.succeed(Redacted.make("fixture-pat")),
} satisfies ConnectorSessionConfig;

export const patEffectLayer = layer(patEffectConfig);
export const openPatSession = () => openSession(patSession);

export const configuredSqlPool = poolLayerConfig(
  {
    account: Config.String("SNOWFLAKE_ACCOUNT"),
    connectTimeout: Config.Duration("CONNECT_TIMEOUT"),
    token: Config.Redacted("SNOWFLAKE_TOKEN"),
    username: Config.String("SNOWFLAKE_USERNAME"),
  },
  { maxConnections: Config.Int("POOL_SIZE") }
);

export const connectWithProvider = (token: SnowflakeTokenProvider) =>
  openSession({ ...patSession, connectTimeout: "5 seconds", token });

export const connectorOriginalNames = ConnectorSession.use(
  (client) =>
    client.query("SELECT ID", undefined, {
      withoutTransforms: true,
    }) satisfies Effect.Effect<readonly SnowflakeRow[], SessionError>
);

const poolOptions = {
  idleTimeToLive: "1 minute",
  maxConnections: 2,
} satisfies SessionPoolOptions;

export const readFromPool = async (
  signal: AbortSignal
): Promise<readonly SnowflakeValueRow[]> => {
  const pool = await openPool(
    { ...patSession, token: () => Promise.resolve("fixture-pat") },
    poolOptions,
    { signal }
  );

  try {
    return await pool.withSession(
      (connection: SessionConnection, scopedSignal: AbortSignal) =>
        connection.queryValues("SELECT CURRENT_SESSION()::VARCHAR", undefined, {
          signal: scopedSignal,
        }),
      { signal }
    );
  } finally {
    await pool.close();
  }
};

export const effectPoolReadiness = ConnectorSession.use(
  (pool) =>
    ready(pool, { timeout: "250 millis" }) satisfies Effect.Effect<
      void,
      SessionError
    >
);

export const promiseAdapter = async (
  pool: Awaited<ReturnType<typeof openPool>>,
  signal: AbortSignal
): Promise<ConnectorResult> => {
  const adapter: SessionAdapterPool = pool;

  await pool.ready({ signal, timeout: 1000 });

  return await adapter.transaction(
    (connection: SessionAdapterConnection, scopedSignal) =>
      connection.execute(
        "SELECT ? AS SAME, 1 AS SAME",
        [9_007_199_254_740_993n],
        { signal: scopedSignal }
      ),
    { queryTag: "adapter", signal }
  );
};

export const connectorCallOptions = (
  pool: Awaited<ReturnType<typeof openPool>>,
  signal: AbortSignal,
  legacy: SessionRequestOptions
) => {
  const lifecycle: SessionLifecycleOptions = { signal };

  const statement: SessionStatementOptions = {
    ...lifecycle,
    queryTag: "adapter",
  };

  const named: SessionNamedQueryOptions = {
    ...statement,
    withoutTransforms: true,
  };

  // @ts-expect-error Positional rows do not project column names.
  pool.queryValues("SELECT ID", [], { withoutTransforms: true });
  // @ts-expect-error Opening a session has no naming transform.
  openSession(patSession, { withoutTransforms: true });
  // @ts-expect-error Readiness does not submit a tagged statement.
  pool.ready({ queryTag: "adapter" });

  return {
    named: pool.query("SELECT ID", [], named),
    positional: pool.queryValues("SELECT ID", [], legacy),
    raw: pool.execute("SELECT ID", [], statement),
    status: pool.getQueryStatus("query-id", lifecycle),
  };
};

const insert = {
  columns: ["ID"],
  rows: [[1n], [2n]],
  table: ["ORDERS"],
} as const satisfies SnowflakeInsert;

export const effectInsert = SnowflakeClient.pipe(
  Effect.flatMap((client) => client.insertRows(insert))
);

export const jsInsert = (): Promise<readonly SnowflakeRow[]> =>
  js.insertRows(insert, { withoutTransforms: true });

export const connectorInsert: Effect.Effect<
  readonly SnowflakeRow[],
  SessionError,
  ConnectorSessionService
> = insertRows(insert);

export const columnBinds = {
  bindingMode: "array",
} satisfies ConnectorInsertOptions;

export const arrayBoundInsert = insertRows(insert, columnBinds);

export const reservedInsert = (
  connection: SessionConnection,
  signal: AbortSignal
): Promise<readonly SnowflakeRow[]> =>
  connection.insertRows(insert, {
    ...columnBinds,
    queryTag: "monthly import",
    signal,
  } satisfies SessionInsertOptions);

export const sqlApiArrayInsert = () =>
  // @ts-expect-error The SQL API uses a scalar binding for every cell.
  js.insertRows(insert, { bindingMode: "array" });

export const dialectFragment = (client: SnowflakeService): string =>
  client
    .withoutTransforms()
    .onDialectOrElse({ orElse: () => 0, snowflake: () => "QUALIFY" });

export const unsupportedReturning = (client: SnowflakeService) =>
  // @ts-expect-error Snowflake insert helpers cannot request RETURNING.
  client.safe.insert({ id: 1 }).returning("*");

export const checkBatch = (batch: JavaScriptRawBatch) => {
  const cells: readonly (readonly SnowflakeCell[])[] = batch.rows;
  const columns: readonly SnowflakeColumn[] = batch.columns;
  const index: number = batch.partitionIndex;

  // @ts-expect-error Raw rows are readonly and cannot be replaced during consumption.
  batch.rows[0] = ["mutated"];

  return { cells, columns, index };
};
