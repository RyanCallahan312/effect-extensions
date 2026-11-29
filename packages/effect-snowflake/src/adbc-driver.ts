import type {
  AdbcConnection,
  AdbcStatement,
  AdbcDatabase,
  ConnectOptions,
} from "@apache-arrow/adbc-driver-manager";
import { Context, Effect, Layer } from "effect";

import { SnowflakeOperation } from "./operations.ts";
import { fromNativeFailure } from "./snowflake-error.ts";
import type { SnowflakeError } from "./snowflake-error.ts";

/**
 * Minimal native database resource owned by a scoped client.
 * Implementations must await acquisition/cleanup rather than detach native work.
 * @since 0.1.0
 */
export interface Database {
  /** Open a connection; the adapter owns it after this Promise resolves. */
  readonly connect: () => Promise<Connection>;
  /** Release database resources after all owned connections have closed. */
  readonly close: AdbcDatabase["close"];
}

/**
 * Optional native cancellation for the {@link Statement} and
 * {@link Connection} seams. When present, an interrupted call is cancelled
 * through it instead of a server-side `SYSTEM$CANCEL_ALL_QUERIES` from the
 * client's control connection (statement first, then connection). It is
 * called while the call it cancels is still running, so it must not wait for
 * that call. Its promise must resolve only once the cancel can no longer
 * affect a later call: the connection runs nothing else until then (at most
 * `cancelTimeout`; a cancel still pending after that, or one that rejected,
 * retires the connection). It is not called once the interrupted call has
 * returned. The standard driver provides none: the ADBC Node binding has no
 * cancel.
 * @since 0.4.0
 */
export interface Cancellable {
  readonly cancel?: (() => Promise<void>) | undefined;
}

/**
 * Native statement operations used by the adapter. Each query receives a fresh
 * instance. A returned reader is released before `close` is invoked.
 * @since 0.1.0
 */
export type Statement = Pick<
  AdbcStatement,
  "setSqlQuery" | "bind" | "executeQuery" | "executeUpdate" | "close"
> &
  Cancellable;

/**
 * Native connection boundary. One native call at a time per connection;
 * `createStatement` must return a fresh statement for each call.
 * @since 0.1.0
 */
export type Connection = Pick<
  AdbcConnection,
  "setAutoCommit" | "commit" | "rollback" | "close"
> &
  Cancellable & { readonly createStatement: () => Promise<Statement> };

/**
 * Loader service required by `SnowflakeClient.make` and the `*WithDriver`
 * layers, for alternate native loading or controlled tests. `open` must fail
 * with a sanitized `SnowflakeError`: an `operation` label (`driver.load` or
 * `database.open`), a generic message, and at most a validated SQLSTATE,
 * vendor code and ADBC status, never the native message. The raw failure is
 * dropped here, so `exposeRawCause` does not apply to these two operations.
 * Use {@link layer} for the standard Apache Arrow implementation.
 * @since 0.1.0
 */
export class AdbcDriver extends Context.Service<
  AdbcDriver,
  {
    /** Construct the database; the client owns and closes a successful result. */
    readonly open: (
      options: ConnectOptions
    ) => Effect.Effect<Database, SnowflakeError>;
  }
>()("@rc312/effect-snowflake/AdbcDriver") {}

/**
 * Standard loader layer. Importing it does not load the native addon; `open` does.
 * Addon import failures use operation `driver.load`; database construction failures
 * use `database.open`. Only the SQLSTATE, vendor code, and ADBC status survive;
 * raw native messages and causes are excluded from both.
 * @since 0.1.0
 */
export const layer = Layer.succeed(
  AdbcDriver,
  AdbcDriver.of({
    open: Effect.fn("Snowflake.AdbcDriver.open")(
      function* openDatabase(options) {
        const { AdbcDatabase } = yield* Effect.tryPromise({
          catch: (cause) =>
            fromNativeFailure(cause, SnowflakeOperation.DriverLoad),
          try: () => import("@apache-arrow/adbc-driver-manager"),
        });

        return yield* Effect.try({
          catch: (cause) =>
            fromNativeFailure(cause, SnowflakeOperation.DatabaseOpen),
          try: () => new AdbcDatabase(options),
        });
      }
    ),
  })
);
