import { Predicate } from "effect";
import * as Statement from "effect/sql/Statement";

// Effect treats dots in a single identifier string as path separators.
const quoteQualifiedIdentifier = Statement.defaultEscape('"');

const rejectReturning = (
  returning: Parameters<NonNullable<Statement.CompilerOptions["onInsert"]>>[3]
) => {
  if (returning !== undefined) {
    throw new TypeError("Snowflake SQL does not support RETURNING");
  }
};

export const makeCompiler = (
  transform?: (name: string) => string
): Statement.Compiler =>
  Statement.makeCompiler({
    // SAFETY: Effect's built-in dialect union is closed. The compiler's runtime
    // dialect key also drives onDialectOrElse, including its fallback branch.
    dialect: "snowflake" as Statement.Dialect,
    onCustom() {
      throw new TypeError("Unsupported Snowflake statement fragment");
    },
    onIdentifier(identifier, withoutTransform) {
      if (transform === undefined || withoutTransform) {
        return quoteQualifiedIdentifier(identifier);
      }

      let name: string;

      try {
        name = transform(identifier);
      } catch {
        throw new TypeError("Snowflake query name transform failed");
      }

      if (!Predicate.isString(name)) {
        throw new TypeError(
          "Snowflake query name transform must return a string"
        );
      }

      return quoteQualifiedIdentifier(name);
    },
    onInsert(columns, placeholders, rows, returning) {
      rejectReturning(returning);

      return [`(${columns.join(",")}) VALUES ${placeholders}`, rows.flat()];
    },
    onRecordUpdate(placeholders, alias, columns, rows, returning) {
      rejectReturning(returning);

      return [`(VALUES ${placeholders}) AS ${alias}${columns}`, rows.flat()];
    },
    onRecordUpdateSingle(columns, values, returning) {
      rejectReturning(returning);

      return [columns.map((column) => `${column} = ?`).join(", "), values];
    },
    placeholder: () => "?",
  });

export const compiler = makeCompiler();
