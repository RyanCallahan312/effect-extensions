import { Effect, Predicate } from "effect";

import { encodeBinding, unsupportedBinding } from "./bindings.ts";
import type {
  SnowflakeBindingType,
  SnowflakeEncodedBinding,
} from "./bindings.ts";
import {
  isIdentifierPart,
  quoteIdentifierPart,
} from "./internal/identifier.ts";
import { SnowflakeValueError } from "./values.ts";
import type { SnowflakeBinding } from "./values.ts";

export interface SnowflakeInsert {
  /** The table name, preceded by its schema or database and schema when needed. */
  readonly table: readonly string[];
  readonly columns: readonly string[];
  readonly rows: readonly (readonly SnowflakeBinding[])[];
}

export interface SnowflakeEncodedArrayBinding {
  readonly type: SnowflakeBindingType;
  readonly value: readonly (string | null)[];
}

interface PendingArrayBinding {
  type: SnowflakeBindingType | undefined;
  readonly value: (string | null)[];
}

const maxIdentifierLength = 255;
const maxValuesRows = 200_000;

const validIdentifier = (name: string) =>
  isIdentifierPart(name) &&
  (name.length <= maxIdentifierLength ||
    (name.length <= maxIdentifierLength * 2 &&
      [...name].length <= maxIdentifierLength));

const transformNames = Effect.fnUntraced(function* transformNames(
  table: readonly string[],
  columns: readonly string[],
  transform: (name: string) => string
) {
  const transformed = yield* Effect.try({
    catch: () =>
      new SnowflakeValueError({
        message: "Snowflake INSERT identifier transform failed",
        operation: "bind",
      }),
    try: () => ({
      columns: columns.map((name) => transform(name)),
      table: table.map((name) => transform(name)),
    }),
  });

  if (
    transformed.table.some((name) => !validIdentifier(name)) ||
    transformed.columns.some((name) => !validIdentifier(name))
  ) {
    return yield* new SnowflakeValueError({
      message: "Expected valid transformed Snowflake INSERT identifiers",
      operation: "bind",
    });
  }

  if (new Set(transformed.columns).size !== columns.length) {
    return yield* new SnowflakeValueError({
      message: "Transformed Snowflake INSERT column identifiers must be unique",
      operation: "bind",
    });
  }

  return transformed;
});

const prepareInsertHeader = Effect.fnUntraced(function* prepareInsertHeader(
  input: SnowflakeInsert,
  transformQueryNames?: (name: string) => string
) {
  if (
    !Predicate.isObject(input) ||
    !Array.isArray(input.table) ||
    !Array.isArray(input.columns) ||
    !Array.isArray(input.rows)
  ) {
    return yield* new SnowflakeValueError({
      message: "Expected a Snowflake INSERT with table, columns and rows",
      operation: "bind",
    });
  }

  const { table, columns, rows } = input;

  if (
    table.length < 1 ||
    table.length > 3 ||
    [...table].some((segment) => !validIdentifier(segment))
  ) {
    return yield* new SnowflakeValueError({
      message:
        "Expected one to three valid Snowflake INSERT table identifier segments",
      operation: "bind",
    });
  }

  const width = columns.length;

  if (width === 0 || [...columns].some((column) => !validIdentifier(column))) {
    return yield* new SnowflakeValueError({
      message: "Expected valid Snowflake INSERT column identifiers",
      operation: "bind",
    });
  }

  if (new Set(columns).size !== width) {
    return yield* new SnowflakeValueError({
      message: "Snowflake INSERT column identifiers must be unique",
      operation: "bind",
    });
  }

  if (rows.length === 0 || rows.length > maxValuesRows) {
    return yield* new SnowflakeValueError({
      message: "Snowflake INSERT requires between 1 and 200,000 rows",
      operation: "bind",
    });
  }

  const namesToQuote =
    transformQueryNames === undefined
      ? { columns, table }
      : yield* transformNames(table, columns, transformQueryNames);

  const target = namesToQuote.table.map(quoteIdentifierPart).join(".");
  const names = namesToQuote.columns.map(quoteIdentifierPart).join(", ");
  const tuple = `(?${", ?".repeat(width - 1)})`;

  return {
    prefix: `INSERT INTO ${target} (${names}) VALUES ${tuple}`,
    rows,
    tuple,
    width,
  };
});

const rowWidthError = (rowIndex: number) =>
  new SnowflakeValueError({
    message: "Snowflake INSERT row width must match the column count",
    operation: "bind",
    rowIndex,
  });

const insertBindingError = (
  message: string,
  rowIndex: number,
  columnIndex: number,
  parameterIndex: number
) =>
  new SnowflakeValueError({
    columnIndex,
    message,
    operation: "bind",
    parameterIndex,
    rowIndex,
  });

export const prepareInsert = Effect.fnUntraced(function* prepareInsert(
  input: SnowflakeInsert,
  transformQueryNames?: (name: string) => string
) {
  const { prefix, rows, tuple, width } = yield* prepareInsertHeader(
    input,
    transformQueryNames
  );

  const bindings: Record<string, SnowflakeEncodedBinding> = {};
  let parameterIndex = 0;

  for (const [rowIndex, row] of rows.entries()) {
    if (!Array.isArray(row) || row.length !== width) {
      return yield* rowWidthError(rowIndex);
    }

    for (let columnIndex = 0; columnIndex < width; columnIndex += 1) {
      const binding = encodeBinding(row[columnIndex]);

      if (binding === undefined) {
        return yield* insertBindingError(
          unsupportedBinding,
          rowIndex,
          columnIndex,
          parameterIndex
        );
      }

      parameterIndex += 1;
      bindings[parameterIndex] = binding;
    }
  }

  const statement = prefix + `, ${tuple}`.repeat(rows.length - 1);

  return { bindings, statement };
});

export const prepareArrayInsert = Effect.fnUntraced(
  function* prepareArrayInsert(
    input: SnowflakeInsert,
    transformQueryNames?: (name: string) => string
  ) {
    const { prefix, rows, width } = yield* prepareInsertHeader(
      input,
      transformQueryNames
    );

    const columns = Array.from({ length: width }, (): PendingArrayBinding => ({
      type: undefined,
      value: [],
    }));

    for (const [rowIndex, row] of rows.entries()) {
      if (!Array.isArray(row) || row.length !== width) {
        return yield* rowWidthError(rowIndex);
      }

      for (let columnIndex = 0; columnIndex < width; columnIndex += 1) {
        // SAFETY: columns was densely initialized with exactly width entries.
        const column = columns[columnIndex] as PendingArrayBinding;
        const value = row[columnIndex];

        if (value === null) {
          column.value.push(null);
          continue;
        }

        const binding = encodeBinding(value);

        if (binding === undefined) {
          return yield* insertBindingError(
            unsupportedBinding,
            rowIndex,
            columnIndex,
            columnIndex
          );
        }

        if (column.type !== undefined && binding.type !== column.type) {
          return yield* insertBindingError(
            "Snowflake INSERT array binding requires one type per column",
            rowIndex,
            columnIndex,
            columnIndex
          );
        }

        column.type = binding.type;
        column.value.push(binding.value);
      }
    }

    const bindings: Record<string, SnowflakeEncodedArrayBinding> = {};

    for (const [index, { type, value }] of columns.entries()) {
      bindings[index + 1] = { type: type ?? "TEXT", value };
    }

    return { bindings, statement: prefix };
  }
);
