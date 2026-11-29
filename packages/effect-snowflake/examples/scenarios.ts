import { SnowflakeArrow, SnowflakeMigrator } from "@rc312/effect-snowflake";
import { tableFromArrays } from "apache-arrow";
import { Array as Arr, Data, Effect, flow, pipe, Schema, Stream } from "effect";
import { SecureRandom } from "effect/crypto";
import * as SqlClient from "effect/sql/SqlClient";

const queryRow = Schema.Struct({
  enabled: Schema.Boolean,
  id: Schema.String,
  label: Schema.String,
  optional: Schema.Null,
});

/** Bind a boolean, an unsafe int64, text with SQL punctuation, and a null. */
export const queryExample = Effect.fn("Snowflake.Example.query")(
  function* query() {
    const sql = yield* SqlClient.SqlClient;

    // Interpolated values are bind parameters, never SQL text.
    const [row] =
      yield* sql`select ${true}::boolean as "enabled", ${9_007_199_254_740_993n}::number(38, 0)::varchar as "id", ${"hello ? -- Snowflake"}::varchar as "label", ${null}::varchar as "optional"`;

    return yield* Schema.decodeUnknownEffect(queryRow)(row);
  }
);

/** Count a full row stream, stop another early, then reuse the pool. */
export const streamExample = Effect.fn("Snowflake.Example.stream")(
  function* stream() {
    const sql = yield* SqlClient.SqlClient;

    const totalRows = yield* Stream.runCount(
      sql`select seq4() as "n" from table(generator(rowcount => 1000))`.stream
    );

    // Closing a stream early returns its connection, which is revalidated
    // before it is lent again.
    const firstRows =
      yield* sql`select seq4() as "n" from table(generator(rowcount => 100000))`.stream.pipe(
        Stream.take(10),
        Stream.runCount
      );

    const [next] = yield* sql`select 'ok' as "status"`;

    const { status } = yield* Schema.decodeUnknownEffect(
      Schema.Struct({ status: Schema.Literal("ok") })
    )(next);

    return { firstRows, status, totalRows };
  }
);

class RollbackExample extends Data.TaggedError("RollbackExample") {}

/**
 * A table name unique to one run, so concurrent or earlier runs never share,
 * replace or drop each other's table. Upper case, so the quoted name is the
 * same object as an unquoted one.
 */
export const exampleTableName = SecureRandom.SecureRandom.use((random) =>
  random.uuidV4()
).pipe(
  Effect.provide(SecureRandom.layerWebCrypto),
  Effect.map(
    (uuid) =>
      `EFFECT_SNOWFLAKE_EXAMPLE_${uuid.replaceAll("-", "").slice(0, 12).toUpperCase()}`
  )
);

/**
 * Commit a multi-row insert (with a nested transaction that fails and is
 * caught), roll another insert back, and drop the table. The table
 * is created before either transaction because Snowflake DDL commits
 * implicitly, and it is transient rather than temporary because temporary
 * tables belong to one session, while pooled statements can run on different
 * connections. Its name is new for each run, it is created without
 * `or replace` (an existing table fails the run instead), and only a table
 * this run created is dropped.
 */
export const transactionExample = Effect.fn("Snowflake.Example.transaction")(
  function* transactions() {
    const sql = yield* SqlClient.SqlClient;
    const table = sql(yield* exampleTableName);

    return yield* Effect.acquireUseRelease(
      sql`create transient table ${table} (ID number(38, 0))`,
      () =>
        Effect.gen(function* commitAndRollback() {
          // Snowflake has no savepoints: a nested transaction fails without
          // running, and catching that error keeps the outer one usable.
          const nested = yield* Effect.gen(function* outer() {
            yield* sql`insert into ${table} ${sql.insert([{ ID: 1 }, { ID: 2 }])}`;

            return yield* sql`insert into ${table} ${sql.insert({ ID: 4 })}`.pipe(
              sql.withTransaction,
              Effect.flip
            );
          }).pipe(sql.withTransaction);

          yield* sql`insert into ${table} ${sql.insert({ ID: 3 })}`.pipe(
            Effect.andThen(Effect.fail(new RollbackExample())),
            sql.withTransaction,
            Effect.catchTag("RollbackExample", () => Effect.void)
          );

          const rows =
            yield* sql`select ID::varchar as "id" from ${table} order by ID`;

          const ids = yield* Schema.decodeUnknownEffect(
            Schema.Array(Schema.Struct({ id: Schema.String }))
          )(rows);

          return { ids, nested: nested.reason.operation };
        }),
      // A failed drop must remain visible even when the transaction failed.
      () => sql`drop table ${table}`.pipe(Effect.orDie)
    );
  }
);

/** Read Arrow directly: an exact int64 bind and an empty result's schema. */
export const arrowExample = Effect.fn("Snowflake.Example.arrow")(
  function* arrow() {
    const exact = yield* SnowflakeArrow.query(
      'select ?::varchar as "id"',
      tableFromArrays({ id: new BigInt64Array([9_007_199_254_740_993n]) })
    );

    const empty = yield* SnowflakeArrow.query(
      'select 1::varchar as "id" where false'
    );

    return {
      emptyColumns: empty.schema.fields.map((field) => field.name),
      emptyRows: empty.numRows,
      id: String(exact.getChild("id")?.get(0)),
    };
  }
);

export const registerMigrationDrops = Effect.fnUntraced(
  function* registerMigrationDrops(table: string, extra: readonly string[]) {
    const sql = yield* SqlClient.SqlClient;

    // Scope closes in reverse order; each drop runs even if the previous one failed.
    for (const name of Arr.reverse([table, `${table}_LOCK`, ...extra])) {
      yield* Effect.addFinalizer(() =>
        sql`drop table if exists ${sql(name)}`.pipe(Effect.orDie)
      );
    }
  }
);

/**
 * Apply two migrations, run again (nothing is pending), then drop every table
 * this run created: the migrations table, its `_LOCK` table and the table the
 * first migration made. Both bookkeeping tables have names new to each run,
 * so the example never touches a real migrations table.
 */
export const migratorExample = Effect.fn("Snowflake.Example.migrator")(
  function* migrator() {
    const table = yield* exampleTableName;
    const created = yield* exampleTableName;
    yield* registerMigrationDrops(table, [created]);

    // In an application each migration is a module `<id>_<name>.ts` whose
    // default export is an Effect like these; `fromFileSystem` or `fromGlob`
    // loads them.
    const loader = SnowflakeMigrator.fromRecord({
      "1_create_table": Effect.gen(function* createTable() {
        const client = yield* SqlClient.SqlClient;

        yield* client`create transient table ${client(created)} (ID number(38, 0))`;
      }),
      "2_seed": Effect.gen(function* seed() {
        const client = yield* SqlClient.SqlClient;

        yield* client`insert into ${client(created)} ${client.insert({ ID: 1 })}`;
      }),
    });

    const applied = yield* SnowflakeMigrator.run({ loader, table });
    const again = yield* SnowflakeMigrator.run({ loader, table });

    return { again, applied };
  },
  Effect.scoped
);

const withTransaction = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  pipe(
    SqlClient.SqlClient,
    Effect.flatMap((sql) => sql.withTransaction(effect))
  );

/**
 * Build a reusable workflow with `flow`, add decoding, then wrap the whole
 * Effect in a transaction. Statements inside it find the transaction's
 * connection themselves; nothing is threaded through the steps.
 */
export const compositionExample = flow(
  (id: bigint) =>
    pipe(
      SqlClient.SqlClient,
      Effect.flatMap((sql) => sql`select ${id}::number(38, 0)::varchar as "id"`)
    ),
  Effect.flatMap(([row]) =>
    Schema.decodeUnknownEffect(Schema.Struct({ id: Schema.String }))(row)
  ),
  Effect.map((row) => row.id),
  withTransaction
);
