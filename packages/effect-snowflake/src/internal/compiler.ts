/**
 * Statement compiler for Snowflake: `?` placeholders, `"`-quoted identifiers
 * (dotted paths split, `"` doubled), multi-row `VALUES` inserts, and
 * `FROM (VALUES …) AS alias(columns)` for `updateValues`.
 *
 * The compiler reports the `snowflake` dialect (see `./dialect.ts`).
 *
 * Snowflake has no `RETURNING`/`OUTPUT` clause. `SnowflakeClient` types
 * `.returning` away; through the generic `SqlClient` type it is still
 * callable, so `.returning(…)` on an insert or update helper throws while
 * compiling (a defect, since it is a programming error) instead of sending
 * SQL Snowflake rejects with a generic, sanitized syntax error.
 */
import type { DataType } from "apache-arrow";
import { Predicate } from "effect";
import * as Statement from "effect/sql/Statement";

import * as SnowflakeTypes from "../snowflake-types.ts";
import { SnowflakeDialect } from "./dialect.ts";
import { bindNumberAsText } from "./number-bind.ts";

/**
 * A typed bind value fragment, built by `SnowflakeClient.param`.
 * @since 0.4.0
 */
export type SnowflakeParam = Statement.Custom<
  "SnowflakeParam",
  SnowflakeTypes.TypedParameter
>;

const snowflakeParam = Statement.custom<SnowflakeParam>("SnowflakeParam");

/** Fragment binding `value` with the Arrow `type` (see `SnowflakeTypes.param`). */
export const param = <T extends DataType>(type: T, value: T["TValue"] | null) =>
  Statement.fragment([snowflakeParam(SnowflakeTypes.param(type, value))]);

/** Thrown while compiling a helper with `.returning(…)`. */
export class ReturningNotSupportedError extends Error {
  constructor(helper: string) {
    super(
      `Snowflake has no RETURNING clause: remove .returning() from sql.${helper}() and read the rows with a separate SELECT`
    );
    this.name = "ReturningNotSupportedError";
  }
}

const rejectReturning = (
  helper: string,
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Statement.CompilerOptions types compiled returning params as unknown.
  returning: readonly [string, readonly unknown[]] | undefined
) => {
  if (returning !== undefined) {
    throw new ReturningNotSupportedError(helper);
  }
};

const escape = Statement.defaultEscape('"');

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Effect compiles every kind of bind value here.
const bindPlaceholder = (value: unknown) =>
  Predicate.isNumber(value) && bindNumberAsText(value)
    ? "CAST(? AS DOUBLE)"
    : "?";

// SAFETY: `Statement.Dialect` is a closed union that cannot be extended, and
// Snowflake is none of its members. Core reads `compiler.dialect` in two
// places: `compile` special-cases `pg` (empty `IN`) and `mssql` (`OUTPUT` on
// a fallback path this compiler never takes, since it sets
// `onRecordUpdateSingle`), so any other value takes the shared SQL; and
// `Constructor.onDialect`/`onDialectOrElse`, which the client replaces with
// `./dialect.ts`.
const unlistedDialect = (name: string) => name as Statement.Dialect;

/**
 * Snowflake compiler. `transform` renames identifiers (not values), e.g.
 * `(name) => name.toUpperCase()` to address unquoted (upper-cased) objects.
 */
export const makeCompiler = (transform?: (name: string) => string) =>
  Statement.makeCompiler<SnowflakeParam>({
    dialect: unlistedDialect(SnowflakeDialect),
    onCustom: (type, placeholder) => [placeholder(type.paramA), [type.paramA]],
    onIdentifier: (value, withoutTransform) =>
      escape(
        transform === undefined || withoutTransform ? value : transform(value)
      ),
    onInsert: (columns, placeholders, values, returning) => {
      rejectReturning("insert", returning);

      return [`(${columns.join(",")}) VALUES ${placeholders}`, values.flat()];
    },
    onRecordUpdate: (placeholders, alias, columns, values, returning) => {
      rejectReturning("updateValues", returning);

      return [`(VALUES ${placeholders}) AS ${alias}${columns}`, values.flat()];
    },
    onRecordUpdateSingle: (columns, values, returning) => {
      rejectReturning("update", returning);

      return [
        columns
          .map(
            (column, index) => `${column} = ${bindPlaceholder(values[index])}`
          )
          .join(", "),
        values,
      ];
    },
    placeholder: (_index, value) => bindPlaceholder(value),
  });
