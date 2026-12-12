import {
  AuthenticationError,
  AuthorizationError,
  ConnectionError,
  ConstraintError,
  SerializationError,
  SqlError,
  SqlSyntaxError,
  StatementTimeoutError,
  UniqueViolation,
  UnknownError,
} from "effect/sql/SqlError";

interface SnowflakeErrorDetails {
  readonly message: string;
  readonly operation: string;
  readonly status?: number | undefined;
  readonly code?: string | undefined;
  readonly sqlState?: string | undefined;
  readonly timedOut?: true;
}

export const classifySqlError = (
  error: SnowflakeErrorDetails,
  connectionFailure = false
): SqlError => {
  const fields = {
    cause: error,
    message: error.message,
    operation: error.operation,
  };

  if (error.status === 401 || error.sqlState?.startsWith("28")) {
    return new SqlError({ reason: new AuthenticationError(fields) });
  }

  if (error.status === 403 || error.sqlState === "42501") {
    return new SqlError({ reason: new AuthorizationError(fields) });
  }

  if (error.timedOut || error.status === 408 || error.code === "000630") {
    return new SqlError({
      reason:
        error.operation === "login" || error.operation === "reserve"
          ? new ConnectionError(fields)
          : new StatementTimeoutError(fields),
    });
  }

  if (error.sqlState === "23505") {
    return new SqlError({
      reason: new UniqueViolation({ ...fields, constraint: "unknown" }),
    });
  }

  if (error.sqlState?.startsWith("23") || error.code === "100072") {
    return new SqlError({ reason: new ConstraintError(fields) });
  }

  if (error.sqlState === "40001") {
    return new SqlError({ reason: new SerializationError(fields) });
  }

  if (error.sqlState?.startsWith("42")) {
    return new SqlError({ reason: new SqlSyntaxError(fields) });
  }

  return new SqlError({
    reason: connectionFailure
      ? new ConnectionError(fields)
      : new UnknownError(fields),
  });
};
