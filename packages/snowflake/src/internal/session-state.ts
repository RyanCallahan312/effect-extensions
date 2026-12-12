import { Predicate, Schema } from "effect";

import { isDmlStatement, SelectStatement } from "./statement-result.ts";

const ContextValue = Schema.optionalKey(Schema.NullOr(Schema.String));

const QuerySessionState = Schema.Struct({
  finalDatabaseName: ContextValue,
  finalRoleName: ContextValue,
  finalSchemaName: ContextValue,
  finalWarehouseName: ContextValue,
  statementTypeId: Schema.optionalKey(Schema.NullOr(Schema.Int)),
});

export const isQuerySessionState = Schema.is(QuerySessionState);

// Snowflake's login sessionInfo and terminal query response use different keys.
const contextFields = [
  ["databaseName", "finalDatabaseName"],
  ["schemaName", "finalSchemaName"],
  ["roleName", "finalRoleName"],
  ["warehouseName", "finalWarehouseName"],
] as const;

export const transactionStatement = (data: typeof QuerySessionState.Type) =>
  Predicate.isNumber(data.statementTypeId) &&
  data.statementTypeId >= 0x50_00 &&
  data.statementTypeId < 0x60_00;

export const originalSessionContext = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- The server's optional sessionInfo is inspected field by field.
  info: unknown,
  data: typeof QuerySessionState.Type
) => {
  const baseline = Predicate.isObject(info) ? info : undefined;

  for (const [initial, final] of contextFields) {
    if (!Object.hasOwn(data, final)) {
      continue;
    }

    const value = data[final] ?? "";

    if (value !== (baseline?.[initial] ?? "")) {
      return false;
    }
  }

  return true;
};

export const reusableStatement = (
  data: typeof QuerySessionState.Type,
  managedControl: boolean,
  autocommit: boolean
) => {
  // DDL can create temporary objects, and CALL and session control commands
  // can change parameters or session variables. Keep them local to this lease.
  const id = data.statementTypeId;

  if (transactionStatement(data)) {
    return managedControl;
  }

  if (!Predicate.isNumber(id)) {
    return false;
  }

  // SHOW and DESCRIBE are the two read-only session control classes.
  return (
    id === SelectStatement ||
    id === 0x44_00 ||
    id === 0x45_00 ||
    (autocommit && isDmlStatement(id))
  );
};

const LoginParameters = Schema.Array(Schema.Unknown);

// A server or account default can differ from Snowflake's default. Only reuse
// after DML when the login or an explicit login parameter enabled autocommit.
export const sessionAutocommit = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Snowflake reports login parameters as an optional list of name/value records.
  parameters?: unknown,
  requested?: string | number | boolean
) => {
  const entry = Schema.is(LoginParameters)(parameters)
    ? parameters.find(
        (item) => Predicate.isObject(item) && item.name === "AUTOCOMMIT"
      )
    : undefined;

  const value = Predicate.isObject(entry) ? entry.value : requested;

  return (
    value === true ||
    value === 1 ||
    (Predicate.isString(value) && value.toUpperCase() === "TRUE")
  );
};
