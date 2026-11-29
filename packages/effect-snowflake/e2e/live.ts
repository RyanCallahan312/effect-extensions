import assert from "node:assert/strict";
import { after, it } from "node:test";
import type { TestContext } from "node:test";
import { inspect } from "node:util";

import { SnowflakeClient, SnowflakeError } from "@rc312/effect-snowflake";
import type { SnowflakeClientConfig } from "@rc312/effect-snowflake/SnowflakeClient";
import {
  Cause,
  Data,
  Effect,
  Exit,
  Fiber,
  Layer,
  ManagedRuntime,
  Schedule,
} from "effect";
import type { Scope } from "effect";
import { SecureRandom } from "effect/crypto";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import { optionsFromEnv } from "../examples/options.ts";
import { e2eMode, missingCredential, missingTarget } from "./environment.ts";
import { getWorkerShutdown } from "./worker.ts";

/**
 * Gate for the live suite. Read once per test file:
 *
 * - `SNOWFLAKE_E2E=0` skips every live test, even with credentials present.
 * - `SNOWFLAKE_E2E=1` runs it; missing settings then fail the tests instead
 *   of skipping them.
 * - Otherwise it runs only when the connection settings and any credential
 *   required by the authenticator are present.
 */
const gate = Effect.gen(function* gate() {
  const optIn = yield* e2eMode;

  if (optIn === "0") {
    return "SNOWFLAKE_E2E=0 disables the live Snowflake suite";
  }

  if (optIn === "1") {
    return;
  }

  const missing: string[] = yield* missingTarget;

  const credential = yield* missingCredential;

  if (credential !== null) {
    missing.push(credential);
  }

  return missing.length === 0
    ? undefined
    : `no live Snowflake credentials (missing ${missing.join(", ")})`;
});

/** Why live tests are skipped, or `undefined` when they run. */
const skipReason = Effect.runSync(gate);

/** A live test: skipped with {@link skipReason}, two-minute harness timeout. */
export const liveTest = <E>(
  name: string,
  run: (
    context: TestContext
  ) => Effect.Effect<void, E, Scope.Scope | SecureRandom.SecureRandom>
) =>
  it(name, { skip: skipReason ?? false }, (context) => {
    const shutdown = getWorkerShutdown();

    if (shutdown.isOpen()) {
      context.skip("live worker is shutting down");

      return;
    }

    const work = Effect.scoped(
      Effect.suspend(() =>
        shutdown.isOpen() || context.signal.aborted
          ? Effect.interrupt
          : run(context)
      )
    ).pipe(Effect.provide(SecureRandom.layerWebCrypto));

    const fiber = Effect.runFork(work, { signal: context.signal });
    const awaitWork = Fiber.await(fiber);

    // node:test may stop awaiting the body on timeout; still join its cleanup.
    context.after(() => Effect.runPromise(awaitWork));

    return Effect.runPromise(
      Effect.gen(function* superviseTest() {
        // Race the wait, not the work: interrupting a race loser drops its exit.
        const trigger = yield* Effect.raceFirst(
          awaitWork,
          Effect.as(shutdown.await, null)
        ).pipe(Effect.timeout("2 minutes"), Effect.exit);

        if (Exit.isSuccess(trigger) && trigger.value !== null) {
          return yield* trigger.value;
        }

        yield* Fiber.interrupt(fiber);
        const exit = yield* awaitWork;

        if (Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause)) {
          return yield* exit;
        }

        return yield* Exit.isFailure(trigger)
          ? Effect.failCause(trigger.cause)
          : Effect.interrupt;
      })
    );
  });

type Overrides = Partial<SnowflakeClientConfig>;

/** Run `use` with the provided `SqlClient`. */
export const withSql = <A, E, R>(
  use: (sql: SqlClient.SqlClient) => Effect.Effect<A, E, R>
) => SqlClient.SqlClient.pipe(Effect.flatMap(use));

/** Run `use` with the provided `SnowflakeClient` (for `param`). */
export const withSnowflake = <A, E, R>(
  use: (sql: SnowflakeClient.SnowflakeClient) => Effect.Effect<A, E, R>
) => SnowflakeClient.SnowflakeClient.pipe(Effect.flatMap(use));

/** The example configuration from the environment, with `overrides` applied. */
export const liveLayer = (overrides: Overrides = {}) =>
  Layer.unwrap(
    optionsFromEnv().pipe(
      Effect.map((options) =>
        SnowflakeClient.layer({ ...options, ...overrides })
      )
    )
  );

/**
 * Each call owns an independent file-scoped pool. Providing its context keeps
 * queries in the test fiber (including its interruption and finalizers).
 */
export const liveClient = (overrides: Overrides = {}) => {
  const runtime = ManagedRuntime.make(liveLayer(overrides));
  after(() => runtime.dispose());

  return <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    runtime.contextEffect.pipe(
      Effect.flatMap((services) => Effect.provide(effect, services))
    );
};

/** An upper-case object name unique to this run, safe unquoted or quoted. */
export const uniqueName = (label: string) =>
  SecureRandom.SecureRandom.use((random) => random.uuidV4()).pipe(
    Effect.map(
      (id) =>
        `EFFECT_SNOWFLAKE_E2E_${label}_${id.replaceAll("-", "").slice(0, 12).toUpperCase()}`
    )
  );

/** `CURRENT_SESSION()` of the connection the statement ran on. */
export const currentSession = Effect.gen(function* currentSession() {
  const sql = yield* SqlClient.SqlClient;

  const [row] = yield* sql<{
    readonly SESSION: string;
  }>`select current_session() as "SESSION"`;

  return row?.SESSION;
});

/** `CURRENT_TRANSACTION()`: `null` outside a transaction. */
export const currentTransaction = Effect.gen(function* currentTransaction() {
  const sql = yield* SqlClient.SqlClient;

  const [row] = yield* sql<{
    readonly TXN: string | null;
  }>`select current_transaction() as "TXN"`;

  return row?.TXN;
});

/**
 * Create a transient table (outside any transaction: DDL commits), run `use`,
 * and drop the table whatever happens.
 */
export const withTable = <A, E, R>(
  columns: string,
  use: (table: string) => Effect.Effect<A, E, R>
) =>
  Effect.gen(function* useTransientTable() {
    const sql = yield* SqlClient.SqlClient;
    const name = yield* uniqueName("T");

    return yield* Effect.acquireUseRelease(
      sql.unsafe(`create transient table ${name} (${columns})`),
      () => use(name),
      () => Effect.orDie(sql.unsafe(`drop table if exists ${name}`))
    );
  });

/** Sorted `ID`s of `table` as decimal strings. */
export const idsOf = (table: string) =>
  withSql((sql) =>
    sql<{ readonly ID: string }>`select ID from ${sql(table)} order by ID`.pipe(
      Effect.map((rows) => rows.map((row) => row.ID))
    )
  );

/**
 * Assert the error is sanitized: the reason's cause is a `SnowflakeError`, and
 * no rendering of the error contains any of `secrets` (native message
 * fragments, SQL text, bind values, object names).
 */
export const assertSanitized = (
  error: SqlError,
  secrets: readonly string[]
) => {
  assert.ok(
    error.reason.cause instanceof SnowflakeError,
    "reason.cause is a sanitized SnowflakeError"
  );

  const renderings = [
    JSON.stringify(error),
    String(error),
    String(error.reason),
    error.message,
    inspect(error, { depth: Number.POSITIVE_INFINITY, showHidden: true }),
  ].join("\n");

  for (const [index, secret] of secrets.entries()) {
    // The assertion message names the position, never the secret itself.
    assert.ok(
      !renderings.includes(secret),
      `error rendering contains sensitive text #${index}`
    );
  }
};

/** The sanitized cause of a `SqlError` reason. */
export const causeOf = (error: SqlError) => {
  const { cause } = error.reason;
  assert.ok(cause instanceof SnowflakeError);

  return cause;
};

class HistoryNotVisible extends Data.TaggedError("HistoryNotVisible")<{
  readonly message: string;
}> {}

const UnexpectedHistoryStatus = Data.TaggedError("UnexpectedHistoryStatus")<{
  readonly message: string;
}>;

/** Observe the marked statement from a client other than the one running it. */
export const queryHistory = (
  sessionId: string,
  marker: string,
  phase: "running" | "terminal"
) =>
  withSql((sql) => {
    // Table function arguments must be constants; the id is digits only.
    assert.match(sessionId, /^[0-9]+$/u);

    // Omitting END_TIME_RANGE_END includes queries that have not finished.
    return sql<{
      readonly ERROR_CODE: string | null;
      readonly EXECUTION_STATUS: string;
    }>`select error_code::varchar as "ERROR_CODE", execution_status as "EXECUTION_STATUS"
        from table(information_schema.query_history_by_session(session_id => ${sql.literal(sessionId)}, result_limit => 100))
        where contains(query_text, ${marker})
        order by start_time desc`.pipe(
      Effect.flatMap(
        Effect.fnUntraced(function* readHistory([row]) {
          const status = row?.EXECUTION_STATUS.toLowerCase() ?? "not visible";

          const terminal =
            status === "success" ||
            status === "failed_with_error" ||
            status === "failed_with_incident";

          if (
            row !== undefined &&
            (phase === "running" ? status === "running" : terminal)
          ) {
            return row;
          }

          if (
            row === undefined ||
            status === "queued" ||
            status === "resuming_warehouse" ||
            status === "blocked" ||
            status === "running"
          ) {
            return yield* new HistoryNotVisible({
              message: `Waiting for ${marker} to be ${phase}; last status: ${status}`,
            });
          }

          return yield* new UnexpectedHistoryStatus({
            message: `Expected ${marker} to be ${phase}, found ${status}`,
          });
        })
      ),
      Effect.retry({
        schedule: Schedule.spaced(
          phase === "running" ? "1 second" : "2 seconds"
        ),
        times: 30,
        while: (error) => error instanceof HistoryNotVisible,
      })
    );
  });
