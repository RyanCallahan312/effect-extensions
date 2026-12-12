import { Predicate } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import * as Statement from "effect/sql/Statement";

// SAFETY: Effect's closed dialect union doesn't include Snowflake. Its
// onDialectOrElse implementation uses this runtime key to choose the branch.
export const snowflakeDialect = "snowflake" as Statement.Dialect;

export class DialectNotSupportedError extends Error {
  constructor() {
    super(
      "sql.onDialect requires a snowflake branch on Snowflake. Use sql.onDialectOrElse for a portable fallback."
    );
    this.name = "DialectNotSupportedError";
  }
}

type DialectBranches = Readonly<
  Partial<Record<Statement.Dialect, (() => void) | undefined>>
>;

type WithoutReturning<Helper> = Helper & { readonly returning: never };

export interface SnowflakeConstructorOverrides {
  readonly insert: (
    value:
      | Statement.RecordInsertHelper["value"]
      | Statement.RecordUpdateHelperSingle["value"]
  ) => WithoutReturning<Statement.RecordInsertHelper>;
  readonly update: <A extends Statement.RecordUpdateHelperSingle["value"]>(
    value: A,
    omit?: readonly (keyof A)[]
  ) => WithoutReturning<Statement.RecordUpdateHelperSingle>;
  readonly updateValues: (
    value: Statement.RecordUpdateHelper["value"],
    alias: string
  ) => WithoutReturning<Statement.RecordUpdateHelper>;
  readonly onDialect: (<A>(
    options: DialectBranches & { readonly snowflake: () => A }
  ) => A) &
    Statement.Constructor["onDialect"];
  readonly onDialectOrElse: {
    <A>(
      options: DialectBranches & {
        readonly snowflake: () => A;
        readonly orElse: () => void;
      }
    ): A;
    <A, G = never>(
      options: DialectBranches & {
        readonly snowflake?: (() => G) | undefined;
        readonly orElse: () => A;
      }
    ): A | G;
  };
}

const onDialect = <A>(options: {
  readonly snowflake?: (() => A) | undefined;
}): A => {
  if (options.snowflake === undefined) {
    throw new DialectNotSupportedError();
  }

  return options.snowflake();
};

type Row = Statement.RecordUpdateHelperSingle["value"];

type Rows = Statement.RecordInsertHelper["value"];

// Effect extracts primitives before the dialect compiler runs. Snapshot
// fields first so a getter cannot supply a different fragment at compile time.
const record = (row: Row, first?: Row) => {
  const result: Row = Object.create(null);

  for (const [key, value] of Object.entries(row)) {
    if (first !== undefined && !Object.hasOwn(first, key)) {
      throw new TypeError(
        "Snowflake record contains a column missing from the first row"
      );
    }

    if (!Statement.isFragment(value)) {
      result[key] = value;
      continue;
    }

    const [head] = value.segments;

    if (value.segments.length !== 1 || !Predicate.isTagged(head, "Parameter")) {
      throw new TypeError(
        "Use SQL fragments directly in the statement, outside Snowflake record helpers"
      );
    }

    result[key] = head.value;
  }

  return result;
};

const records = ([head, ...tail]: Rows): Rows => {
  const first = record(head);

  return [first, ...tail.map((row) => record(row, first))];
};

const isRows = (value: Row | Rows): value is Rows => Array.isArray(value);

const insert = (value: Row | Rows) =>
  Statement.recordInsertHelper(
    isRows(value) ? records(value) : [record(value)]
  );

const update = (value: Row, omit: readonly string[] = []) =>
  Statement.recordUpdateHelperSingle(record(value), omit);

const updateValues = (value: Rows, alias: string) =>
  Statement.recordUpdateHelper(records(value), alias);

export const applySnowflakeDialect = <T extends Statement.Constructor>(
  client: T
): SnowflakeConstructorOverrides & T =>
  // SAFETY: Effect's onDialectOrElse reads the compiler dialect key. The
  // narrowed helper types reflect the compiler's rejection of RETURNING.
  Object.assign(client, {
    insert,
    onDialect,
    update,
    updateValues,
  }) as SnowflakeConstructorOverrides & T;

// The connection projects names while decoding each column. This marker
// distinguishes the configured view from a transform-free statement.
export const useConfiguredNames: NonNullable<
  Parameters<Connection["execute"]>[2]
> = (rows) => rows;

export const sqlViews = <T extends SqlClient>(
  client: T,
  transforms: {
    readonly transformQueryNames?: ((name: string) => string) | undefined;
    readonly transformResultNames?: ((name: string) => string) | undefined;
  },
  plainMethods?: () => Partial<T>
) => {
  const configured = applySnowflakeDialect(client);

  const plain =
    transforms.transformQueryNames === undefined &&
    transforms.transformResultNames === undefined
      ? configured
      : applySnowflakeDialect(
          Object.assign(client.withoutTransforms(), plainMethods?.())
        );

  return Object.assign(configured, { withoutTransforms: () => plain });
};
