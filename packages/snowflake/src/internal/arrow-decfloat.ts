import { check } from "./arrow-flatbuffer.ts";

/** Convert a Snowflake DECFLOAT's Int16 exponent and signed big-endian Binary significand. */
export const decodeArrowDecfloat = (
  exponent: number,
  significand: Uint8Array
): string => {
  // The wire exponent belongs to an unnormalized coefficient. Its physical
  // Int16 bound is separate from SQL's limit on the decimal magnitude.
  check(
    Number.isInteger(exponent) && exponent >= -32_768 && exponent <= 32_767,
    "invalid DECFLOAT exponent"
  );
  const [head] = significand;
  check(
    head !== undefined && significand.length <= 16,
    "invalid DECFLOAT significand length"
  );

  const { length } = significand;
  let coefficient: bigint;
  let next: number;

  if (length >= 8) {
    const view = new DataView(
      significand.buffer,
      significand.byteOffset,
      length
    );

    coefficient = view.getBigInt64(0);
    next = 8;

    if (length === 16) {
      // oxlint-disable-next-line eslint/no-bitwise -- Combine the signed and unsigned big-endian words exactly.
      coefficient = (coefficient << 64n) | view.getBigUint64(8);
      next = 16;
    }
  } else {
    // Sign-extend short significands from the first byte.
    coefficient = BigInt(head >= 128 ? head - 256 : head);
    next = 1;
  }

  for (; next < length; next += 1) {
    coefficient = coefficient * 256n + BigInt(significand[next] ?? 0);
  }

  if (coefficient === 0n) {
    return "0";
  }

  const negative = coefficient < 0n;
  const digits = (negative ? -coefficient : coefficient).toString();
  check(digits.length <= 38, "DECFLOAT significand exceeds precision");

  // Match the Go driver's exact default representation without expanding
  // the exponent or dropping trailing significant zeroes.
  const adjustedExponent = exponent + digits.length - 1;

  const mantissa =
    digits.length === 1 ? digits : `${digits.slice(0, 1)}.${digits.slice(1)}`;

  return `${negative ? "-" : ""}${mantissa}${adjustedExponent === 0 ? "" : `e${adjustedExponent}`}`;
};
