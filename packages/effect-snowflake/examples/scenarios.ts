import { randomUUID } from "node:crypto";

import { SnowflakeArrow } from "@rc312/effect-snowflake";
import { tableFromArrays } from "apache-arrow";
import { Data, Effect, flow, pipe, Schema, Stream } from "effect";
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
export const exampleTableName = () =>
  `EFFECT_SNOWFLAKE_EXAMPLE_${randomUUID().replaceAll("-", "").slice(0, 12).toUpperCase()}`;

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
    const table = sql(exampleTableName());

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
