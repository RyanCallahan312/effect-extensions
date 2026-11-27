import { it } from "@effect/vitest";
import { Data, Deferred, Effect, Fiber, Layer } from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import { UnknownError } from "effect/sql/SqlError";
import { describe, expect } from "vitest";

import { SnowflakeOperation } from "../src/operations.ts";
import * as SnowflakeClient from "../src/snowflake-client.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import { expectSanitized, fakeDriver, options } from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

const withClient = <A, E>(
  fake: Fake,
  use: (sql: SnowflakeClient.SnowflakeClient) => Effect.Effect<A, E>,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.scoped(
    SnowflakeClient.make({ ...options, ...config }).pipe(Effect.flatMap(use))
  ).pipe(Effect.provide(Layer.merge(fake.layer, Reactivity.layer)));

class BodyFailure extends Data.TaggedError("BodyFailure") {}

// The transaction-relevant native events of connection 1, in order.
const transactionEvents = (fake: Fake) =>
  fake.events.filter((event) =>
    /^1:(?:autocommit:|commit$|rollback$)/u.test(event)
  );

describe("SnowflakeClient.withTransaction", () => {
  it.effect("commits through ADBC and restores autocommit before reuse", () =>
    Effect.gen(function* commits() {
      const fake = fakeDriver();

      const result = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* commitThenReuse() {
            const rows = yield* sql.withTransaction(
              sql`INSERT INTO t VALUES (1)`
            );

            expect(fake.connections[0]?.autoCommit).toBe(true);
            yield* sql`SELECT 1`;

            return rows;
          }),
        { maxConnections: 1 }
      );

      expect(result).toEqual([{ n: 1 }]);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:commit",
        "1:autocommit:true",
      ]);
      expect(fake.connections[0]?.sql).not.toContain("BEGIN");
      expect(fake.connections[0]?.sql).not.toContain("COMMIT");
    })
  );

  it.effect("rolls back a failed body and keeps the connection", () =>
    Effect.gen(function* rollsBack() {
      const fake = fakeDriver();

      const error = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* failThenReuse() {
            const failure = yield* sql`INSERT INTO t VALUES (1)`.pipe(
              Effect.andThen(Effect.fail(new BodyFailure())),
              sql.withTransaction,
              Effect.flip
            );

            yield* sql`SELECT 1`;

            return failure;
          }),
        { maxConnections: 1 }
      );

      expect(error).toBeInstanceOf(BodyFailure);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:rollback",
        "1:autocommit:true",
      ]);
      expect(fake.connections).toHaveLength(1);
    })
  );

  it.effect("ignores a provided BeginTransaction statement", () =>
    Effect.gen(function* ignoresBegin() {
      const fake = fakeDriver();

      yield* withClient(fake, (sql) =>
        sql
          .withTransaction(sql`SELECT 1`)
          .pipe(
            Effect.provideService(SqlClient.BeginTransaction, "BEGIN ISOLATION")
          )
      );

      expect(fake.connections[0]?.sql).toEqual([
        "SELECT CURRENT_SESSION()",
        "SELECT 1",
      ]);
    })
  );

  it.effect("fails a nested transaction without running it", () =>
    Effect.gen(function* nested() {
      const fake = fakeDriver();
      let ran = false;

      const error = yield* withClient(fake, (sql) =>
        Effect.sync(() => {
          ran = true;
        }).pipe(sql.withTransaction, sql.withTransaction, Effect.flip)
      );

      expect(ran).toBe(false);
      expect(error.reason).toBeInstanceOf(UnknownError);
      expect(error.reason.operation).toBe(SnowflakeOperation.TransactionNested);
      expect(error.reason.isRetryable).toBe(false);
      expectSanitized(error);
      expect(transactionEvents(fake)).toEqual([
        "1:autocommit:false",
        "1:rollback",
        "1:autocommit:true",
      ]);
    })
  );

  it.effect(
    "lets the outer transaction commit when the nested error is caught",
    () =>
      Effect.gen(function* nestedCaught() {
        const fake = fakeDriver();

        yield* withClient(fake, (sql) =>
          Effect.gen(function* outer() {
            yield* sql`INSERT INTO t VALUES (1)`;
            yield* sql`INSERT INTO t VALUES (2)`.pipe(
              sql.withTransaction,
              Effect.catch(() => Effect.void)
            );
            yield* sql`INSERT INTO t VALUES (3)`;
          }).pipe(sql.withTransaction)
        );

        expect(transactionEvents(fake)).toEqual([
          "1:autocommit:false",
          "1:commit",
          "1:autocommit:true",
        ]);
        expect(fake.connections[0]?.sql).toEqual([
          "SELECT CURRENT_SESSION()",
          "INSERT INTO t VALUES (1)",
          "INSERT INTO t VALUES (3)",
        ]);
      })
  );

  it.effect("refuses work from a fiber that outlives its transaction", () =>
    Effect.gen(function* escaped() {
      const fake = fakeDriver();
      const go = yield* Deferred.make<boolean>();

      const error = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* escapeThenRun() {
            const fiber = yield* sql.withTransaction(
              Effect.forkDetach(
                Effect.andThen(Deferred.await(go), sql`SELECT escaped`)
              )
            );

            yield* Deferred.succeed(go, true);

            return yield* Effect.flip(Fiber.join(fiber));
          }),
        { maxConnections: 1 }
      );

      expect(error.reason.operation).toBe(SnowflakeOperation.Closed);
      expect(fake.connections[0]?.sql).not.toContain("SELECT escaped");
    })
  );
});
