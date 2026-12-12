import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { test } from "node:test";

import { decodeArrowDecfloat } from "../src/internal/arrow-decfloat.ts";

const signed128 = (value: bigint) =>
  Buffer.from(BigInt.asUintN(128, value).toString(16).padStart(32, "0"), "hex");

test("decodes signed variable-length significands without guessing byte order", () => {
  assert.equal(decodeArrowDecfloat(0, Uint8Array.of(0x02, 0x2b)), "5.55e2");
  assert.equal(decodeArrowDecfloat(0, Uint8Array.of(0x80)), "-1.28e2");
  assert.equal(decodeArrowDecfloat(0, Uint8Array.of(0x00, 0x80)), "1.28e2");
  assert.equal(decodeArrowDecfloat(-4, Uint8Array.of(0x80, 0x00)), "-3.2768");
  assert.equal(decodeArrowDecfloat(-4, signed128(-12_300n)), "-1.2300");
  assert.equal(decodeArrowDecfloat(-1, Uint8Array.of(0x00, 0x0a)), "1.0");
  assert.equal(decodeArrowDecfloat(-16_383, Uint8Array.of(0)), "0");
});

test("keeps 38 digits and extreme scientific exponents in bounded text", () => {
  const coefficient = 10n ** 38n - 1n;
  const allDigits = `9.${"9".repeat(37)}`;
  assert.equal(
    decodeArrowDecfloat(-16_420, signed128(coefficient)),
    `${allDigits}e-16383`
  );
  assert.equal(
    decodeArrowDecfloat(16_347, signed128(-coefficient)),
    `-${allDigits}e16384`
  );
  assert.equal(decodeArrowDecfloat(16_384, Uint8Array.of(1)), "1e16384");
  assert.equal(decodeArrowDecfloat(32_767, Uint8Array.of(12)), "1.2e32768");
});

test("preserves signed word boundaries and view offsets", () => {
  const padded = Buffer.from("ff008000000000000000ff", "hex");
  assert.equal(
    decodeArrowDecfloat(0, padded.subarray(1, 10)),
    "9.223372036854775808e18"
  );
  const negative = Buffer.from("ff7fffffffffffffff", "hex");
  assert.equal(decodeArrowDecfloat(0, negative), "-9.223372036854775809e18");
  assert.equal(
    decodeArrowDecfloat(0, signed128(2n ** 64n - 1n)),
    "1.8446744073709551615e19"
  );
  assert.equal(
    decodeArrowDecfloat(0, signed128(-(2n ** 64n) - 1n)),
    "-1.8446744073709551617e19"
  );
});

test("rejects malformed DECFLOAT fields with sanitized errors", () => {
  assert.throws(
    () => decodeArrowDecfloat(0, new Uint8Array()),
    /invalid DECFLOAT significand length/u
  );
  assert.throws(
    () => decodeArrowDecfloat(0, new Uint8Array(17)),
    /invalid DECFLOAT significand length/u
  );
  assert.throws(
    () => decodeArrowDecfloat(0, signed128(10n ** 38n)),
    /significand exceeds precision/u
  );
  assert.throws(
    () => decodeArrowDecfloat(0, signed128(-(10n ** 38n))),
    /significand exceeds precision/u
  );

  for (const exponent of [-32_769, 32_768, 1.5, Number.NaN]) {
    assert.throws(
      () => decodeArrowDecfloat(exponent, Uint8Array.of(1)),
      /invalid DECFLOAT exponent/u
    );
  }
});
