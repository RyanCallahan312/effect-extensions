import { Config, Effect, Layer, Option, Stream } from "effect";
import { FetchHttpClient } from "effect/http";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";

// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- A statement compiler is a pure value, not an Effect service.
import { makeCompiler } from "./compiler.ts";
import { applySnowflakeDialect } from "./dialect.ts";
import { SessionNaming } from "./internal/session-reservation.ts";
import type { SessionReservation } from "./internal/session-reservation.ts";
import {
  reserveSession,
  transactionControls,
} from "./internal/session-transaction.ts";
import { classifySqlError } from "./internal/sql-error.ts";
import * as SessionPool from "./session-pool.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- This layer owns one shared session.
import {
  ConnectorSession,
  make as makeSession,
  SessionError,
} from "./session.ts";
import type {
  ConnectorSessionConfig,
  ConnectorSessionService,
} from "./session.ts";
import type { SnowflakeBinding } from "./values.ts";

const sqlError = (cause: SessionError) =>
  classifySqlError(cause, cause.kind === "transport");

// SAFETY: SqlClient accepts unknown parameters. The session validates every value
// through the shared Snowflake binding encoder before sending the request.
const binds = (values: readonly unknown[]) =>
  values as readonly SnowflakeBinding[];

type RowTransform = Parameters<Connection["execute"]>[2];

// A Statement forwards this marker to Connection, which selects the session's
// per-column decoder instead of applying a second transform to decoded rows.
const useConfiguredNames: NonNullable<RowTransform> = (rows) => rows;

const asConnection = (
  session: ConnectorSessionService,
  lease?: SessionReservation
): Connection => {
  const run = <A>(effect: Effect.Effect<A, SessionError>) =>
    (lease ? lease.provide(effect) : effect).pipe(Effect.mapError(sqlError));

  const execute: Connection["execute"] = (sql, params, transform) =>
    run(
      session.query(sql, binds(params), {
        withoutTransforms: transform !== useConfiguredNames,
      })
    ).pipe(
      Effect.map((rows) =>
        transform === undefined || transform === useConfiguredNames
          ? rows
          : transform(rows)
      )
    );

  const values: Connection["executeValues"] = (sql, params) =>
    run(session.queryValues(sql, binds(params)));

  return {
    execute,
    executeRaw: (sql, params) => run(session.execute(sql, binds(params))),
    executeStream(sql, params, transform) {
      const source = session.stream(sql, binds(params), {
        withoutTransforms: transform !== useConfiguredNames,
      });

      const rows = (lease ? lease.provideStream(source) : source).pipe(
        Stream.mapError(sqlError)
      );

      return transform === undefined || transform === useConfiguredNames
        ? rows
        : Stream.flatMap(Stream.chunks(rows), (chunk) =>
            Stream.fromArray(transform(chunk))
          );
    },
    executeUnprepared: execute,
    executeValues: values,
    executeValuesUnprepared: values,
  };
};

const make = Effect.gen(function* make() {
  const session = yield* ConnectorSession;

  const { transformQueryNames, transformResultNames } =
    session[SessionNaming] ?? {};

  const configuredTransform =
    transformResultNames === undefined ? undefined : useConfiguredNames;

  const connection = asConnection(session);
  const leases = new WeakMap<Connection, SessionReservation>();

  const acquire = reserveSession(session).pipe(
    Effect.mapError(sqlError),
    Effect.map((lease) => {
      const reserved = asConnection(session, lease);
      leases.set(reserved, lease);

      return reserved;
    })
  );

  const attributes = [["db.system.name", "snowflake"]] as const;

  const client = applySnowflakeDialect(
    yield* SqlClient.make({
      acquirer: Effect.succeed(connection),
      compiler: makeCompiler(transformQueryNames),
      driver: "snowflake",
      spanAttributes: attributes,
      transactionAcquirer: acquire,
      transformRows: configuredTransform,
    })
  );

  const leaseFor = (conn: Connection) =>
    Effect.fromNullishOr(leases.get(conn)).pipe(
      Effect.mapError(() =>
        sqlError(
          new SessionError({
            kind: "protocol",
            message: "Snowflake transaction has no active reservation",
            operation: "reserve",
          })
        )
      )
    );

  const control = (
    conn: Connection,
    operation: (
      tx: ReturnType<typeof transactionControls>
    ) => Effect.Effect<void, SessionError>
  ) =>
    leaseFor(conn).pipe(
      Effect.flatMap((lease) =>
        operation(transactionControls(session, lease)).pipe(
          Effect.mapError(sqlError)
        )
      )
    );

  const nested = Effect.fail(
    sqlError(
      new SessionError({
        kind: "unsupported",
        message: "Snowflake does not support transaction savepoints",
        operation: "transaction",
      })
    )
  );

  const { transactionService } = client;

  const transaction = SqlClient.makeWithTransaction({
    acquireConnection: (restore) => restore(acquire),
    begin: (conn, sql) => control(conn, (tx) => tx.begin(sql)),
    commit: (conn) => control(conn, (tx) => tx.commit),
    rollback: (conn) => control(conn, (tx) => tx.rollback),
    rollbackSavepoint: () => nested,
    savepoint: () => nested,
    spanAttributes: attributes,
    transactionService,
  });

  const withTransaction: SqlClient.SqlClient["withTransaction"] = (program) =>
    transaction(
      Effect.serviceOption(transactionService).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () =>
              Effect.die(
                new Error(
                  "Effect SQL did not install its transaction connection"
                )
              ),
            onSome: ([conn]) =>
              Effect.flatMap(leaseFor(conn), (lease) =>
                lease.provide(program, transactionService)
              ),
          })
        )
      )
    );

  const reserve = Effect.flatMap(
    Effect.serviceOption(transactionService),
    Option.match({
      onNone: () => acquire,
      onSome: SqlClient.activeTransactionConnection<Connection>,
    })
  );

  const configured = Object.assign(client, {
    reserve,
    withTransaction,
  });

  if (transformQueryNames === undefined && transformResultNames === undefined) {
    return Object.assign(configured, { withoutTransforms: () => configured });
  }

  const plain = applySnowflakeDialect(configured.withoutTransforms());

  return Object.assign(configured, { withoutTransforms: () => plain });
});

/** Adapt the provided connector session without sharing adapters across different providers. */
export const sqlLayer = Layer.fresh(
  Layer.effect(SqlClient.SqlClient, make).pipe(Layer.provide(Reactivity.layer))
);

/** Share one scoped session between SqlClient and the lower-level connector service. */
export const layerWithHttpClient = (config: ConnectorSessionConfig) =>
  sqlLayer.pipe(
    Layer.provideMerge(
      Layer.effect(
        ConnectorSession,
        makeSession(config).pipe(Effect.mapError(sqlError))
      )
    )
  );

export const layer = (config: ConnectorSessionConfig) =>
  layerWithHttpClient(config).pipe(Layer.provide(FetchHttpClient.layer));

/** Provide a connector-backed SqlClient from Effect configuration. */
export const layerConfig = (config: Config.Wrap<ConnectorSessionConfig>) =>
  Layer.unwrap(Effect.map(Config.unwrap(config), layer));

/** Provide a pooled SqlClient and ConnectorSession backed by the supplied HttpClient. */
export const poolLayerWithHttpClient = (
  config: ConnectorSessionConfig,
  options?: SessionPool.SessionPoolOptions
) =>
  sqlLayer.pipe(
    Layer.provideMerge(
      Layer.effect(
        ConnectorSession,
        SessionPool.make(config, options).pipe(Effect.mapError(sqlError))
      )
    )
  );

/** Provide pooled Snowflake sessions using Fetch for HTTP. */
export const poolLayer = (
  config: ConnectorSessionConfig,
  options?: SessionPool.SessionPoolOptions
) =>
  poolLayerWithHttpClient(config, options).pipe(
    Layer.provide(FetchHttpClient.layer)
  );

/** Provide a pooled connector-backed SqlClient from Effect configuration. */
export const poolLayerConfig = (
  config: Config.Wrap<ConnectorSessionConfig>,
  options: Config.Wrap<SessionPool.SessionPoolOptions> = {}
) =>
  Layer.unwrap(
    Effect.map(
      Config.all([Config.unwrap(config), Config.unwrap(options)]),
      ([session, pool]) => poolLayer(session, pool)
    )
  );
