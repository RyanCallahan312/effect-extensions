import { Effect, flow, pipe, Schema } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

import { runProgram } from "./run.ts";

const withTransaction = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  pipe(
    SqlClient.SqlClient,
    Effect.flatMap((sql) => sql.withTransaction(effect))
  );

// Build a reusable workflow, add decoding, then wrap the whole Effect in a
// transaction. Statements inside it find the transaction's connection
// themselves; nothing is threaded through the steps.
const lookup = flow(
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

await runProgram(lookup(9_007_199_254_740_993n));
