import { Predicate } from "effect";

export const isIdentifierPart = (part: string): boolean =>
  Predicate.isString(part) && part.length > 0 && !part.includes("\0");

/** Quote one exact part. A dot inside a part remains literal. */
export const quoteIdentifierPart = (part: string): string =>
  `"${part.replaceAll('"', '""')}"`;
