/**
 * The Snowflake dialect. effect/sql's `Statement.Dialect` is a closed union of
 * its own five dialects, so the compiler reports `snowflake` outside it and
 * the client replaces `sql.onDialect`/`sql.onDialectOrElse` with the versions
 * here.
 */

/**
 * The dialect a Snowflake compiler reports at runtime. Not a member of
 * `Statement.Dialect`, which effect/sql closes over its own five dialects.
 * @since 0.4.0
 */
// oxlint-disable-next-line no-redeclare -- The type below intentionally shares the constant's name.
export const SnowflakeDialect: SnowflakeDialect = "snowflake";

/**
 * @since 0.4.0
 */
export type SnowflakeDialect = "snowflake";

/** Thrown by `sql.onDialect` on Snowflake when no `snowflake` branch is given. */
export class DialectNotSupportedError extends Error {
  constructor() {
    super(
      "sql.onDialect has no branch for Snowflake, which is not one of effect/sql's dialects: use sql.onDialectOrElse({ snowflake, orElse }) or add a snowflake branch"
    );
    this.name = "DialectNotSupportedError";
  }
}

/**
 * `sql.onDialect` for Snowflake: runs the `snowflake` branch when one is
 * given, and otherwise throws `DialectNotSupportedError`. Throwing mirrors
 * upstream, whose `onDialect` returns a plain value and so cannot fail as an
 * Effect; inside an Effect the throw is a defect.
 */
export const onDialect = <A>(options: {
  readonly snowflake?: (() => A) | undefined;
}): A => {
  if (options.snowflake === undefined) {
    throw new DialectNotSupportedError();
  }

  return options.snowflake();
};

/**
 * `sql.onDialectOrElse` for Snowflake: the `snowflake` branch when given,
 * otherwise `orElse`, never another database's branch.
 */
export const onDialectOrElse = <A, G = never>(options: {
  readonly orElse: () => A;
  readonly snowflake?: (() => G) | undefined;
}): A | G =>
  options.snowflake === undefined ? options.orElse() : options.snowflake();
