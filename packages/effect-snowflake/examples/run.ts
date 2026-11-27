import type { SnowflakeClient } from "@rc312/effect-snowflake";
import { layer } from "@rc312/effect-snowflake/SnowflakeClient";
import { Effect, Layer } from "effect";
import type * as SqlClient from "effect/sql/SqlClient";

import { optionsFromEnv } from "./options.ts";

// The application reads configuration and builds the client Layer once. The
// Layer owns the connection pool until the whole program, including
// finalizers, finishes.
export const live = Layer.unwrap(Effect.map(optionsFromEnv(), layer));

/** Runtime boundary for the example programs. */
export const runProgram = async <A, E>(
  program: Effect.Effect<
    A,
    E,
    SqlClient.SqlClient | SnowflakeClient.SnowflakeClient
  >
) => {
  try {
    const result = await Effect.runPromise(program.pipe(Effect.provide(live)));
    console.dir(result, { depth: null });
  } catch (error) {
    console.error(error);
    process.exitCode = 1;
  }
};
