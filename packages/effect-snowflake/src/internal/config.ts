import { Duration, Effect, Option } from "effect";

import { SnowflakeOperation } from "../operations.ts";
import type { SnowflakeClientConfig } from "../snowflake-client.ts";
import type { DecodeOptions } from "../snowflake-types.ts";
import { driverError } from "./sql-error.ts";

/** Defaults applied by {@link resolvePoolConfig}. */
export const poolDefaults = Object.freeze({
  acquireTimeout: Duration.seconds(30),
  cancelTimeout: Duration.seconds(5),
  connectionTTL: Duration.minutes(45),
  maxConnections: 10,
  minConnections: 0,
});

/** Settings each pooled connection needs. */
export interface ConnectionSettings {
  readonly exposeRawCause: boolean;
  readonly statementTimeoutSeconds: number | undefined;
  readonly typeMapping: DecodeOptions | undefined;
}

export interface ResolvedPoolConfig extends ConnectionSettings {
  readonly acquireTimeout: Duration.Duration;
  readonly cancelTimeout: Duration.Duration;
  readonly connectionTTL: Duration.Duration;
  readonly maxConnections: number;
  readonly minConnections: number;
  readonly warmUp: boolean;
  readonly warmUpControlConnection: boolean;
}

// Snowflake's documented maximum for STATEMENT_TIMEOUT_IN_SECONDS (7 days).
const maxStatementTimeoutSeconds = 604_800;

const invalid = Effect.fail(driverError(SnowflakeOperation.Options, "unknown"));

const duration = (input: Duration.Input) =>
  Option.getOrUndefined(Duration.fromInput(input));

const validSizes = (min: number, max: number) =>
  Number.isSafeInteger(min) &&
  Number.isSafeInteger(max) &&
  min >= 0 &&
  max >= 1 &&
  min <= max;

const positive = (input: Duration.Input) => {
  const value = duration(input);

  return value !== undefined && Duration.isPositive(value) ? value : undefined;
};

// Whole seconds in 0..604800, or `undefined` when invalid.
const timeoutSeconds = (input: Duration.Input) => {
  const value = duration(input);

  const seconds =
    value === undefined ? Number.NaN : Math.ceil(Duration.toSeconds(value));

  return Number.isSafeInteger(seconds) &&
    seconds >= 0 &&
    seconds <= maxStatementTimeoutSeconds
    ? seconds
    : undefined;
};

/** Validate pool settings; invalid values fail with operation `options`. */
export const resolvePoolConfig = Effect.fnUntraced(function* resolve(
  config: SnowflakeClientConfig
) {
  const minConnections = config.minConnections ?? poolDefaults.minConnections;
  const maxConnections = config.maxConnections ?? poolDefaults.maxConnections;

  const acquireTimeout = positive(
    config.acquireTimeout ?? poolDefaults.acquireTimeout
  );

  const connectionTTL = positive(
    config.connectionTTL ?? poolDefaults.connectionTTL
  );

  // Positive or infinite: a zero wait would retire every interrupted
  // connection before a cancel could land.
  const cancelTimeout = positive(
    config.cancelTimeout ?? poolDefaults.cancelTimeout
  );

  const statementTimeoutSeconds =
    config.statementTimeout === undefined
      ? undefined
      : timeoutSeconds(config.statementTimeout);

  if (
    !validSizes(minConnections, maxConnections) ||
    acquireTimeout === undefined ||
    connectionTTL === undefined ||
    cancelTimeout === undefined ||
    (config.statementTimeout !== undefined &&
      statementTimeoutSeconds === undefined)
  ) {
    return yield* invalid;
  }

  return {
    acquireTimeout,
    cancelTimeout,
    connectionTTL,
    exposeRawCause: config.exposeRawCause === true,
    maxConnections,
    minConnections,
    statementTimeoutSeconds,
    typeMapping: config.typeMapping,
    warmUp: config.warmUp === true,
    warmUpControlConnection: config.warmUpControlConnection === true,
  } satisfies ResolvedPoolConfig;
});
