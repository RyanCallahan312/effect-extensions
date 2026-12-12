import { Effect, Predicate } from "effect";

import { encodeBinding, unsupportedBinding } from "./bindings.ts";
import type {
  SnowflakeBindingType,
  SnowflakeEncodedBinding,
} from "./bindings.ts";
import {
  quoteIdentifierPart,
  validIdentifier,
  validObjectPath,
} from "./internal/identifier.ts";
import { synchronous } from "./internal/values.ts";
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

const maxValuesRows = 200_000;
const maxInsertCells = 1_000_000;
const maxEstimatedBytes = 128 * 1024 * 1024;

const insertTooLarge = () =>
  new SnowflakeValueError({
    message:
      "Snowflake INSERT exceeds 1,000,000 cells or the 128 MiB estimated request limit",
    operation: "bind",
  });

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
      columns: columns.map((name) => synchronous(transform(name))),
      table: table.map((name) => synchronous(transform(name))),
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

const rowWidthError = (rowIndex: number) =>
  new SnowflakeValueError({
    message: "Snowflake INSERT row width must match the column count",
    operation: "bind",
    rowIndex,
  });

// Budget placeholders, binding envelopes, identifier escaping, and text
// before constructing the parameter map. Charge explicit binding values at
// encoding time so their property getters are read just once.
const estimateBudget = (
  columns: readonly string[],
  values: readonly (SnowflakeBinding | undefined)[],
  array: boolean
) => {
  const cells = values.length;

  let remaining =
    maxEstimatedBytes - (array ? columns.length : cells) * 64 - cells * 4;

  for (const name of columns) {
    remaining -= name.length * 6 + 4;
  }

  for (const value of values) {
    if (Predicate.isString(value)) {
      remaining -= value.length * 3;
    } else if (ArrayBuffer.isView(value)) {
      remaining -= value.byteLength * 2;
    }

    if (remaining < 0) {
      return remaining;
    }
  }

  return remaining;
};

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

const snapshotInsert = (input: SnowflakeInsert, array: boolean) => {
  let rowIndex = 0;
  let columnIndex = 0;
  let width = 0;

  return Effect.try({
    catch: () =>
      insertBindingError(
        unsupportedBinding,
        rowIndex,
        columnIndex,
        array ? columnIndex : rowIndex * width + columnIndex
      ),
    try: () => {
      const { table: target, columns: names, rows } = input;

      if (
        !Array.isArray(target) ||
        !Array.isArray(names) ||
        !Array.isArray(rows)
      ) {
        return new SnowflakeValueError({
          message: "Expected a Snowflake INSERT with table, columns and rows",
          operation: "bind",
        });
      }

      const table = target.slice(0, 4);

      if (!validObjectPath(table)) {
        return new SnowflakeValueError({
          message:
            "Expected one to three valid Snowflake INSERT table identifier segments",
          operation: "bind",
        });
      }

      width = names.length;

      if (width > maxInsertCells) {
        return insertTooLarge();
      }

      const columns = Array.from({ length: width }, (_, index) => names[index]);

      if (width === 0 || columns.some((column) => !validIdentifier(column))) {
        return new SnowflakeValueError({
          message: "Expected valid Snowflake INSERT column identifiers",
          operation: "bind",
        });
      }

      if (new Set(columns).size !== width) {
        return new SnowflakeValueError({
          message: "Snowflake INSERT column identifiers must be unique",
          operation: "bind",
        });
      }

      const rowCount = rows.length;

      if (rowCount === 0 || rowCount > maxValuesRows) {
        return new SnowflakeValueError({
          message: "Snowflake INSERT requires between 1 and 200,000 rows",
          operation: "bind",
        });
      }

      const cells = rowCount * width;

      if (cells > maxInsertCells) {
        return insertTooLarge();
      }

      // A getter can return different values or throw on a second read. The
      // bounded snapshot keeps validation, budgeting and encoding consistent.
      const values: (SnowflakeBinding | undefined)[] = [];

      for (; rowIndex < rowCount; rowIndex += 1) {
        columnIndex = 0;
        const row = rows[rowIndex];

        if (!Array.isArray(row) || row.length !== width) {
          return rowWidthError(rowIndex);
        }

        for (; columnIndex < width; columnIndex += 1) {
          values.push(row[columnIndex]);
        }
      }

      return { columns, rowCount, table, values, width };
    },
  });
};

const prepareInsertHeader = Effect.fnUntraced(function* prepareInsertHeader(
  input: SnowflakeInsert,
  array: boolean,
  transformQueryNames?: (name: string) => string
) {
  const snapshot = yield* snapshotInsert(input, array);

  if (snapshot instanceof SnowflakeValueError) {
    return yield* snapshot;
  }

  const { table, columns, values, rowCount, width } = snapshot;

  const namesToQuote =
    transformQueryNames === undefined
      ? { columns, table }
      : yield* transformNames(table, columns, transformQueryNames);

  let remaining = yield* Effect.try({
    catch: () =>
      new SnowflakeValueError({
        message: unsupportedBinding,
        operation: "bind",
      }),
    try: () => estimateBudget(namesToQuote.columns, values, array),
  });

  if (remaining < 0) {
    return yield* insertTooLarge();
  }

  const target = namesToQuote.table.map(quoteIdentifierPart).join(".");
  const names = namesToQuote.columns.map(quoteIdentifierPart).join(", ");
  const tuple = `(?${", ?".repeat(width - 1)})`;

  return {
    fits: (
      value: SnowflakeBinding | undefined,
      binding: SnowflakeEncodedBinding
    ) => {
      if (!Predicate.isString(value) && !ArrayBuffer.isView(value)) {
        remaining -= (binding.value?.length ?? 0) * 3;
      }

      return remaining >= 0;
    },
    prefix: `INSERT INTO ${target} (${names}) VALUES ${tuple}`,
    rowCount,
    tuple,
    values,
    width,
  };
});

export const prepareInsert = Effect.fnUntraced(function* prepareInsert(
  input: SnowflakeInsert,
  transformQueryNames?: (name: string) => string
) {
  const { fits, prefix, rowCount, values, tuple, width } =
    yield* prepareInsertHeader(input, false, transformQueryNames);

  const bindings: Record<string, SnowflakeEncodedBinding> = {};
  let parameterIndex = 0;

  for (let rowIndex = 0; rowIndex < rowCount; rowIndex += 1) {
    for (let columnIndex = 0; columnIndex < width; columnIndex += 1) {
      const value = values[rowIndex * width + columnIndex];
      const binding = encodeBinding(value);

      if (binding === undefined) {
        return yield* insertBindingError(
          unsupportedBinding,
          rowIndex,
          columnIndex,
          parameterIndex
        );
      }

      if (!fits(value, binding)) {
        return yield* insertTooLarge();
      }

      parameterIndex += 1;
      bindings[parameterIndex] = binding;
    }
  }

  const statement = prefix + `, ${tuple}`.repeat(rowCount - 1);

  return { bindings, statement };
});

export const prepareArrayInsert = Effect.fnUntraced(
  function* prepareArrayInsert(
    input: SnowflakeInsert,
    transformQueryNames?: (name: string) => string
  ) {
    const { fits, prefix, rowCount, values, width } =
      yield* prepareInsertHeader(input, true, transformQueryNames);

    const columns = Array.from({ length: width }, (): PendingArrayBinding => ({
      type: undefined,
      value: [],
    }));

    for (let rowIndex = 0; rowIndex < rowCount; rowIndex += 1) {
      for (let columnIndex = 0; columnIndex < width; columnIndex += 1) {
        // SAFETY: columns was densely initialized with exactly width entries.
        const column = columns[columnIndex] as PendingArrayBinding;
        const value = values[rowIndex * width + columnIndex];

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

        if (!fits(value, binding)) {
          return yield* insertTooLarge();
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
