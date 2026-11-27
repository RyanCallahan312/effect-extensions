import assert from "node:assert/strict";
import { after, describe } from "node:test";

import { Data, Effect, Ref } from "effect";
import type * as SqlClient from "effect/sql/SqlClient";
import { SqlSyntaxError, UnknownError } from "effect/sql/SqlError";

import {
  causeOf,
  currentSession,
  currentTransaction,
  idsOf,
  liveRuntime,
  liveTest,
  uniqueName,
  withTable,
  withSql,
} from "./live.ts";

// One connection, so reuse (or replacement) shows in CURRENT_SESSION().
const runtime = liveRuntime({ maxConnections: 1 });

after(() => runtime.dispose());

class Abort extends Data.TaggedError("Abort") {}

const insert = (table: string, id: number) =>
  withSql((sql) => sql`insert into ${sql(table)} ${sql.insert({ ID: id })}`);

const run = <A, E>(
  use: (
    table: string,
    sql: SqlClient.SqlClient
  ) => Effect.Effect<A, E, SqlClient.SqlClient>
) =>
  runtime.runPromise(
    withTable("ID number(38, 0)", (table) => withSql((sql) => use(table, sql)))
  );

describe("live: transactions", { concurrency: false }, () => {
  liveTest(
    "commits, restores autocommit and reuses the connection",
    async () => {
      const result = await run((table, sql) =>
        Effect.gen(function* commit() {
          const before = yield* currentSession;

          const inside = yield* Effect.all([
            insert(table, 1),
            insert(table, 2),
            currentTransaction,
          ]).pipe(sql.withTransaction);

          const reused = yield* currentSession;
          const ids = yield* idsOf(table);
          // NULL: autocommit is back on, no transaction left open.
          const idle = yield* currentTransaction;

          return { after: reused, before, idle, ids, inside: inside[2] };
        })
      );

      assert.deepEqual(result.ids, ["1", "2"]);
      assert.equal(result.after, result.before);
      assert.equal(result.idle, null);
      // CURRENT_TRANSACTION() inside a transaction: a decimal id as text.
      assert.match(String(result.inside), /^[0-9]+$/u);
    }
  );

  liveTest("rolls back a typed failure", async () => {
    const result = await run((table, sql) =>
      Effect.gen(function* rollback() {
        const error = yield* insert(table, 1).pipe(
          Effect.andThen(Effect.fail(new Abort())),
          sql.withTransaction,
          Effect.flip
        );

        return { error, ids: yield* idsOf(table) };
      })
    );

    assert.ok(result.error instanceof Abort);
    assert.deepEqual(result.ids, []);
  });

  liveTest(
    "rolls back after a failed statement and revalidates the same connection",
    async () => {
      const result = await run((table, sql) =>
        Effect.gen(function* failedStatement() {
          const before = yield* currentSession;

          const error = yield* insert(table, 1).pipe(
            Effect.andThen(sql.unsafe("selec 1")),
            sql.withTransaction,
            Effect.flip
          );

          return {
            after: yield* currentSession,
            before,
            error,
            idle: yield* currentTransaction,
            ids: yield* idsOf(table),
          };
        })
      );

      assert.ok(result.error.reason instanceof SqlSyntaxError);
      assert.deepEqual(result.ids, []);
      assert.equal(result.idle, null);
      // Quarantined, then revalidated with SELECT CURRENT_TRANSACTION(): not retired.
      assert.equal(result.after, result.before);
    }
  );

  liveTest(
    "fails a nested transaction without running it; the outer one still commits",
    async () => {
      const result = await run((table, sql) =>
        Effect.gen(function* nested() {
          const error = yield* Effect.gen(function* outer() {
            yield* insert(table, 1);

            return yield* insert(table, 2).pipe(
              sql.withTransaction,
              Effect.flip
            );
          }).pipe(sql.withTransaction);

          return { error, ids: yield* idsOf(table) };
        })
      );

      assert.ok(result.error.reason instanceof UnknownError);
      assert.equal(result.error.reason.operation, "transaction.nested");
      assert.equal(causeOf(result.error).operation, "transaction.nested");
      assert.deepEqual(result.ids, ["1"]);
    }
  );

  liveTest(
    "an uncaught nested failure rolls back the outer transaction",
    async () => {
      const result = await run((table, sql) =>
        Effect.gen(function* nestedUncaught() {
          const error = yield* insert(table, 1).pipe(
            Effect.andThen(insert(table, 2).pipe(sql.withTransaction)),
            sql.withTransaction,
            Effect.flip
          );

          return { error, ids: yield* idsOf(table) };
        })
      );

      assert.equal(result.error.reason.operation, "transaction.nested");
      assert.deepEqual(result.ids, []);
    }
  );

  liveTest(
    "documents Snowflake behaviour: DDL inside a transaction commits the work before it",
    async () => {
      const other = uniqueName("DDL");

      const result = await run((table, sql) =>
        Effect.gen(function* ddl() {
          const error = yield* insert(table, 1).pipe(
            Effect.andThen(
              sql.unsafe(`create transient table ${other} (ID number)`)
            ),
            Effect.andThen(insert(table, 2)),
            Effect.andThen(Effect.fail(new Abort())),
            sql.withTransaction,
            Effect.flip
          );

          return { error, ids: yield* idsOf(table) };
        }).pipe(
          Effect.ensuring(
            withSql((client) =>
              Effect.orDie(client.unsafe(`drop table if exists ${other}`))
            )
          )
        )
      );

      assert.ok(result.error instanceof Abort);
      // ID 1 was committed by the CREATE TABLE; ID 2 was rolled back.
      assert.deepEqual(result.ids, ["1"]);
    }
  );

  liveTest(
    "revalidation rolls back a transaction opened with SQL BEGIN before reuse",
    async () => {
      const result = await run((_table, sql) =>
        Effect.gen(function* revalidate() {
          const before = yield* currentSession;
          // Leaves a transaction open on the (only) connection…
          yield* sql`begin`;
          const open = yield* currentTransaction;
          // …then a failure quarantines the connection.
          yield* Effect.flip(sql.unsafe("selec 1"));

          return {
            after: yield* currentSession,
            before,
            idle: yield* currentTransaction,
            open,
          };
        })
      );

      assert.match(String(result.open), /^[0-9]+$/u);
      // The next lease saw the open transaction, sent ROLLBACK, and reused it.
      assert.equal(result.idle, null);
      assert.equal(result.after, result.before);
    }
  );

  liveTest("afterCommit runs only once the transaction committed", async () => {
    const result = await run((table, sql) =>
      Effect.gen(function* afterCommit() {
        const seen = yield* Ref.make<readonly string[]>([]);

        yield* insert(table, 1).pipe(
          Effect.andThen(
            sql.afterCommit(
              idsOf(table).pipe(
                Effect.orDie,
                Effect.flatMap((ids) => Ref.set(seen, ids))
              )
            )
          ),
          sql.withTransaction
        );

        yield* insert(table, 2).pipe(
          Effect.andThen(
            sql.afterCommit(Ref.set(seen, ["rolled back, must not run"]))
          ),
          Effect.andThen(Effect.fail(new Abort())),
          sql.withTransaction,
          Effect.ignore
        );

        return yield* Ref.get(seen);
      })
    );

    // The callback ran after COMMIT, on a connection that sees the row.
    assert.deepEqual(result, ["1"]);
  });
});
