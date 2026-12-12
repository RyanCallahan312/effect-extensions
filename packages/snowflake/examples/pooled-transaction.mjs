import { openPool } from "@rc312/snowflake/session-js";
import { poolLayer } from "@rc312/snowflake/session-sql";
import { Effect, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

/** @param {import("@rc312/snowflake/session-js").SessionOptions & { token: string }} config Driver connection settings.
 * @param {bigint} value Exact integer to bind.
 */
export const pooledEffectTransaction = (config, value) =>
  Effect.gen(function* useSqlClient() {
    const sql = yield* SqlClient;

    return yield* sql.withTransaction(
      Effect.gen(function* selectAnswers() {
        const [first] =
          yield* sql`SELECT CAST(${value} AS NUMBER(38, 0)) AS ANSWER`;

        const [second] =
          yield* sql`SELECT CAST(${value + 1n} AS NUMBER(38, 0)) AS ANSWER`;

        return [first, second];
      })
    );
  }).pipe(
    Effect.provide(
      poolLayer(
        { ...config, token: Redacted.make(config.token) },
        { maxConnections: 2 }
      )
    ),
    (query) =>
      config.fetch === undefined
        ? query
        : Effect.provideService(query, FetchHttpClient.Fetch, config.fetch)
  );

/** @param {import("@rc312/snowflake/session-js").SessionOptions} config Driver connection settings.
 * @param {bigint} value Exact integer to bind.
 */
export const pooledJavaScriptTransaction = async (config, value) => {
  const pool = await openPool(config, { maxConnections: 2 });

  try {
    return await pool.transaction(async (connection, signal) => {
      const [first] = await connection.query(
        "SELECT CAST(? AS NUMBER(38, 0)) AS ANSWER",
        [value],
        { signal }
      );

      const [second] = await connection.query(
        "SELECT CAST(? AS NUMBER(38, 0)) AS ANSWER",
        [value + 1n],
        { signal }
      );

      return [first, second];
    });
  } finally {
    await pool.close();
  }
};
