import { check } from "./arrow-flatbuffer.ts";

const nanosPerSecond = 1_000_000_000n;
const nanosPerDay = 86_400n * nanosPerSecond;

export const isTimestamp = (logical: string | undefined) =>
  logical === "TIMESTAMP_NTZ" ||
  logical === "TIMESTAMP_LTZ" ||
  logical === "TIMESTAMP_TZ";

export const isTemporal = (logical: string) =>
  logical === "DATE" || logical === "TIME" || isTimestamp(logical);

export const temporalScale = (scale: number | undefined) => {
  check(
    scale === undefined ||
      (Number.isInteger(scale) && scale >= 0 && scale <= 9),
    "invalid temporal scale"
  );

  return scale;
};

export const tickSize = (scale: number) => 10n ** BigInt(9 - scale);

export const unitScale = (unit: number) => {
  const scale = [0, 3, 6, 9][unit];
  check(scale !== undefined, "unsupported Arrow time unit");

  return scale;
};

const formatSeconds = (nanos: bigint) => {
  const negative = nanos < 0n;
  const magnitude = negative ? -nanos : nanos;
  const fraction = (magnitude % nanosPerSecond).toString().padStart(9, "0");

  return `${negative ? "-" : ""}${magnitude / nanosPerSecond}.${fraction}`;
};

export const formatTime = (nanos: bigint) => {
  check(nanos >= 0n && nanos < nanosPerDay, "TIME outside a day");

  return formatSeconds(nanos);
};

export const validateTimestampOffset = (offset: number) => {
  // Snowflake stores the signed fixed offset in minutes, biased by 1440.
  // Use the fixed-offset range (strictly less than one day), not an IANA range.
  check(
    Number.isInteger(offset) && offset > 0 && offset < 2880,
    "invalid timestamp timezone offset"
  );
};

export const formatTimestamp = (nanos: bigint, offset?: number) => {
  if (offset === undefined) {
    return formatSeconds(nanos);
  }

  validateTimestampOffset(offset);

  return `${formatSeconds(nanos)} ${offset}`;
};

export const timestampNanos = (epoch: bigint, fraction: number) => {
  check(
    Number.isInteger(fraction) && fraction >= 0 && fraction < 1_000_000_000,
    "invalid timestamp fraction"
  );

  return epoch * nanosPerSecond + BigInt(fraction);
};
