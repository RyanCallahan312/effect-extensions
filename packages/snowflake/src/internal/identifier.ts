import { Predicate } from "effect";

export const isIdentifierPart = (part: string): boolean =>
  Predicate.isString(part) && part.length > 0 && !part.includes("\0");

const maxIdentifierLength = 255;

export const validIdentifier = (name: string) =>
  isIdentifierPart(name) &&
  (name.length <= maxIdentifierLength ||
    (name.length <= maxIdentifierLength * 2 &&
      [...name].length <= maxIdentifierLength));

export const validObjectPath = (parts: readonly string[]) =>
  Array.isArray(parts) &&
  parts.length >= 1 &&
  parts.length <= 3 &&
  [...parts].every(validIdentifier);

/** Quote one exact part. A dot inside a part remains literal. */
export const quoteIdentifierPart = (part: string): string =>
  `"${part.replaceAll('"', '""')}"`;
