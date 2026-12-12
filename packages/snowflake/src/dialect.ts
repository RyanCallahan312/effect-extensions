import type * as Statement from "effect/sql/Statement";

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

const onDialectOrElse = <A, G = never>(options: {
  readonly snowflake?: (() => G) | undefined;
  readonly orElse: () => A;
}): A | G =>
  options.snowflake === undefined ? options.orElse() : options.snowflake();

export const applySnowflakeDialect = <T extends Statement.Constructor>(
  client: T
): SnowflakeConstructorOverrides & T =>
  // SAFETY: The dialect methods implement the active branches. The helpers are
  // structurally unchanged; their narrowed type reflects the compiler's rejection of RETURNING.
  Object.assign(client, {
    onDialect,
    onDialectOrElse,
  }) as SnowflakeConstructorOverrides & T;
