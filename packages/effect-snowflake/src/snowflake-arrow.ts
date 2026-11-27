/**
 * The lower-level Arrow surface of a `SnowflakeClient`, for bulk reads and
 * writes that should skip row decoding: results stay Arrow `Table`s and
 * `RecordBatch`es, and parameters are Arrow tables (one column per `?`, in
 * placeholder order; one row binds once). Prefer the `SqlClient` statements
 * for everything else.
 *
 * Each call leases a pooled connection, or joins the connection of the active
 * `sql.withTransaction` of the same client. Failures are `SqlError`s with the
 * same classification and sanitization as statements. Each call is traced like
 * a statement, with its SQL text as `db.query.text`; parameter values are never
 * recorded.
 *
 * @since 0.4.0
 */
import type { RecordBatch, Table } from "apache-arrow";
import { Effect, pipe, Stream } from "effect";
import type { SqlError } from "effect/sql/SqlError";

import { SnowflakeClient } from "./snowflake-client.ts";

/**
 * Arrow-level operations. SQL text is trusted: values belong in `parameters`.
 * @since 0.4.0
 */
export interface ArrowClient {
  /** Collect the result into one `Table`; the schema is kept for empty results. */
  readonly query: (
    sql: string,
    parameters?: Table
  ) => Effect.Effect<Table, SqlError>;
  /** Run DML/DDL; the affected row count, or `-1` when the driver cannot report it. */
  readonly execute: (
    sql: string,
    parameters?: Table
  ) => Effect.Effect<number, SqlError>;
  /**
   * Record batches, one per pull. The ADBC Node driver downloads the whole
   * result before the first batch is available (memory proportional to the
   * result, no back-pressure on the download); only the batches' delivery is
   * incremental. The stream holds its connection until it ends
   * or is closed; abandoning it early costs a revalidation round trip before
   * the connection is lent again. Inside one transaction, other statements fail
   * with operation `connection.busy` while the stream is open.
   */
  readonly stream: (
    sql: string,
    parameters?: Table
  ) => Stream.Stream<RecordBatch, SqlError>;
}

/**
 * `ArrowClient.query` on the provided `SnowflakeClient`.
 * @since 0.4.0
 */
export const query = (sql: string, parameters?: Table) =>
  pipe(
    SnowflakeClient,
    Effect.flatMap((client) => client.arrow.query(sql, parameters))
  );

/**
 * `ArrowClient.execute` on the provided `SnowflakeClient`.
 * @since 0.4.0
 */
export const execute = (sql: string, parameters?: Table) =>
  pipe(
    SnowflakeClient,
    Effect.flatMap((client) => client.arrow.execute(sql, parameters))
  );

/**
 * `ArrowClient.stream` on the provided `SnowflakeClient`.
 * @since 0.4.0
 */
export const stream = (
  sql: string,
  parameters?: Table
): Stream.Stream<RecordBatch, SqlError, SnowflakeClient> =>
  Stream.unwrap(
    pipe(
      SnowflakeClient,
      Effect.map((client) => client.arrow.stream(sql, parameters))
    )
  );
