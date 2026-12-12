import { layer } from "@rc312/snowflake";
import { createClient } from "@rc312/snowflake/js";
import { Effect, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

/** @param {import("@rc312/snowflake/js").ClientOptions & { token: string }} config Driver connection settings.
 * @param {bigint} value Exact integer to bind.
 */
export const firstEffectQuery = (config, value) =>
  Effect.gen(function* selectAnswer() {
    const sql = yield* SqlClient;

    return yield* sql`SELECT CAST(${value} AS NUMBER(38, 0)) AS ANSWER`;
  }).pipe(
    Effect.provide(layer({ ...config, token: Redacted.make(config.token) })),
    (query) =>
      config.fetch === undefined
        ? query
        : Effect.provideService(query, FetchHttpClient.Fetch, config.fetch)
  );

/** @param {import("@rc312/snowflake/js").ClientOptions} config Driver connection settings.
 * @param {bigint} value Exact integer to bind.
 */
export const firstJavaScriptQuery = async (config, value) => {
  const client = createClient(config);

  try {
    return await client.query("SELECT CAST(? AS NUMBER(38, 0)) AS ANSWER", [
      value,
    ]);
  } finally {
    await client.close();
  }
};
