import { Predicate } from "effect";
import * as Statement from "effect/sql/Statement";

import {
  isIdentifierPart,
  quoteIdentifierPart,
} from "./internal/identifier.ts";

type IdentifierParts = readonly [string, ...string[]];

/**
 * Quote a Snowflake identifier path for use in SQL text. A dot inside one part
 * stays inside that identifier. Pass each database, schema and table name
 * separately to make a qualified path.
 */
export const quoteIdentifierPath = (...parts: IdentifierParts): string => {
  if (parts.length === 0 || parts.some((part) => !isIdentifierPart(part))) {
    throw new TypeError(
      "Snowflake identifier parts must be nonempty strings without NUL characters"
    );
  }

  return parts.map(quoteIdentifierPart).join(".");
};

/** Construct a quoted identifier fragment, preserving case and dots in each part. */
export const identifierPath = (...parts: IdentifierParts): Statement.Fragment =>
  Statement.fragment([Statement.literal(quoteIdentifierPath(...parts))]);

/** Bind serialized JSON text and have Snowflake parse it as VARIANT. */
export const parseJson = (serialized: string): Statement.Fragment => {
  if (!Predicate.isString(serialized)) {
    throw new TypeError("Snowflake parseJson requires serialized JSON text");
  }

  return Statement.fragment([
    Statement.literal("PARSE_JSON("),
    Statement.parameter(serialized),
    Statement.literal(")"),
  ]);
};
