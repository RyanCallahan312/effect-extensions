import { Duration, Effect, Option } from "effect";

import type { SnowflakeOptions } from "../models.ts";
import { SnowflakeOperation } from "../operations.ts";
import type { DecodeOptions } from "../snowflake-types.ts";
import { driverError } from "./sql-error.ts";

/**
 * Pool and connection settings of the future `SnowflakeClientConfig`, shaped
 * like `MssqlClientConfig`. Stage 3 re-exports these fields.
 * @since 0.4.0
 */
export interface PoolConfig {
  /** Connections kept open. Defaults to `0`: connections open on demand. */
  readonly minConnections?: number | undefined;
  /** Upper bound on native connections. Defaults to `10`. */
  readonly maxConnections?: number | undefined;
  /** Age after which a connection is closed and replaced. Defaults to 45 minutes. */
  readonly connectionTTL?: Duration.Input | undefined;
  /** Bound on waiting for, opening, and validating a lease. Defaults to 30 seconds. */
  readonly acquireTimeout?: Duration.Input | undefined;
  /**
   * Open one connection while the pool is made. A failed handshake is logged and
   * tolerated: the pool is still made and a later lease connects again.
   * Defaults to `false`.
   */
  readonly warmUp?: boolean | undefined;
  /**
   * Session `STATEMENT_TIMEOUT_IN_SECONDS`, set on every connection when it
   * opens. Rounded up to whole seconds, at most 604800. Unset keeps the
   * account/user/warehouse value (Snowflake's default is two days).
   */
  readonly statementTimeout?: Duration.Input | undefined;
  /** Put the raw native error on `SqlError` reasons. Defaults to `false`. */
  readonly exposeRawCause?: boolean | undefined;
  /** Per-kind result decoding overrides; see `SnowflakeTypes.DecodeOptions`. */
  readonly typeMapping?: DecodeOptions | undefined;
}

/** Native connection settings plus pool settings. */
export interface SnowflakePoolConfig extends SnowflakeOptions, PoolConfig {}

/** Defaults applied by {@link resolvePoolConfig}. */
export const poolDefaults = Object.freeze({
  acquireTimeout: Duration.seconds(30),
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
  readonly connectionTTL: Duration.Duration;
  readonly maxConnections: number;
  readonly minConnections: number;
  readonly warmUp: boolean;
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
  config: PoolConfig
) {
  const minConnections = config.minConnections ?? poolDefaults.minConnections;
  const maxConnections = config.maxConnections ?? poolDefaults.maxConnections;

  const acquireTimeout = positive(
    config.acquireTimeout ?? poolDefaults.acquireTimeout
  );

  const connectionTTL = positive(
    config.connectionTTL ?? poolDefaults.connectionTTL
  );

  const statementTimeoutSeconds =
    config.statementTimeout === undefined
      ? undefined
      : timeoutSeconds(config.statementTimeout);

  if (
    !validSizes(minConnections, maxConnections) ||
    acquireTimeout === undefined ||
    connectionTTL === undefined ||
    (config.statementTimeout !== undefined &&
      statementTimeoutSeconds === undefined)
  ) {
    return yield* invalid;
  }

  return {
    acquireTimeout,
    connectionTTL,
    exposeRawCause: config.exposeRawCause === true,
    maxConnections,
    minConnections,
    statementTimeoutSeconds,
    typeMapping: config.typeMapping,
    warmUp: config.warmUp === true,
  } satisfies ResolvedPoolConfig;
});
