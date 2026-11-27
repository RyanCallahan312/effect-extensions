import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "node:test";
import type { TestContext } from "node:test";
import { inspect } from "node:util";

import { SnowflakeClient, SnowflakeError } from "@rc312/effect-snowflake";
import type { SnowflakeClientConfig } from "@rc312/effect-snowflake/SnowflakeClient";
import { Effect, Layer, ManagedRuntime, Schedule } from "effect";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import { optionsFromEnv } from "../examples/options.ts";

/**
 * Gate for the live suite. Read once per test file:
 *
 * - `SNOWFLAKE_E2E=0` skips every live test, even with credentials present.
 * - `SNOWFLAKE_E2E=1` runs it; missing settings then fail the tests instead
 *   of skipping them.
 * - Otherwise it runs only when the connection settings and one credential
 *   are present, and skips with the names of the missing variables.
 */
const required = [
  "SNOWFLAKE_ACCOUNT",
  "SNOWFLAKE_USERNAME",
  "SNOWFLAKE_DATABASE",
  "SNOWFLAKE_SCHEMA",
  "SNOWFLAKE_WAREHOUSE",
];

const credentials = [
  "SNOWFLAKE_PASSWORD",
  "SNOWFLAKE_PRIVATE_KEY",
  "SNOWFLAKE_PRIVATE_KEY_PATH",
  "SNOWFLAKE_TOKEN",
];

const present = (name: string) => (process.env[name] ?? "") !== "";

const gate = () => {
  const optIn = process.env.SNOWFLAKE_E2E;

  if (optIn === "0") {
    return "SNOWFLAKE_E2E=0 disables the live Snowflake suite";
  }

  if (optIn === "1") {
    return;
  }

  const missing = required.filter((name) => !present(name));

  if (!credentials.some(present)) {
    missing.push(credentials.join(" | "));
  }

  return missing.length === 0
    ? undefined
    : `no live Snowflake credentials (missing ${missing.join(", ")})`;
};

/** Why live tests are skipped, or `undefined` when they run. */
export const skipReason = gate();

/** A live test: skipped with {@link skipReason}, two-minute harness timeout. */
export const liveTest = (
  name: string,
  run: (context: TestContext) => Promise<void>
) => it(name, { skip: skipReason ?? false, timeout: 120_000 }, run);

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
 * A client built on first use and kept for one test file; call `dispose` in
 * `after`. Building nothing when every test is skipped.
 */
export const liveRuntime = (overrides: Overrides = {}) =>
  ManagedRuntime.make(liveLayer(overrides));

/** An upper-case object name unique to this run, safe unquoted or quoted. */
export const uniqueName = (label: string) =>
  `EFFECT_SNOWFLAKE_E2E_${label}_${randomUUID().replaceAll("-", "").slice(0, 12).toUpperCase()}`;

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
  withSql((sql) => {
    const name = uniqueName("T");

    return Effect.acquireUseRelease(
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

/**
 * Snowflake's query history for one session, newest first, retried while the
 * marked query is not visible yet (history lags by a few seconds).
 */
export const queryHistory = (sessionId: string, marker: string) =>
  withSql((sql) => {
    // Table function arguments must be constants; the id is digits only.
    assert.match(sessionId, /^[0-9]+$/u);

    return sql<{
      readonly ERROR_CODE: string | null;
      readonly EXECUTION_STATUS: string;
    }>`select error_code::varchar as "ERROR_CODE", execution_status as "EXECUTION_STATUS"
       from table(information_schema.query_history_by_session(session_id => ${sql.literal(sessionId)}, result_limit => 100))
       where query_text like ${`%${marker}%`} and query_text not like '%query_history_by_session%'
       order by start_time desc`.pipe(
      Effect.flatMap((rows) =>
        rows.length > 0 && rows[0]?.EXECUTION_STATUS !== "RUNNING"
          ? Effect.succeed(rows[0])
          : Effect.fail("not visible yet")
      ),
      Effect.retry({ schedule: Schedule.spaced("2 seconds"), times: 30 })
    );
  });
