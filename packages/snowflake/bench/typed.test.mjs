import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";

import { decimal128Reader } from "./typed.mjs";

const requireAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { Decimal, makeData, makeVector } = requireAdbc("apache-arrow");

const makeDecimalVector = (integers, options = {}) => {
  // Leave 4 bytes before the values to also exercise a non-64-bit-aligned base.
  const storage = new ArrayBuffer(4 + integers.length * 16);
  const data = new Uint32Array(storage, 4);
  const words = new DataView(storage, 4);

  for (const [index, value] of integers.entries()) {
    const offset = index * 16;
    words.setBigUint64(offset, BigInt.asUintN(64, value), true);
    // oxlint-disable-next-line no-bitwise -- The upper 64 bits of Decimal128 are signed.
    words.setBigInt64(offset + 8, value >> 64n, true);
  }

  return makeVector(
    makeData({
      data,
      length: integers.length,
      type: new Decimal(2, 38, 128),
      ...options,
    })
  );
};

test("the bulk Decimal128 reader respects signed values and Arrow slices", () => {
  const values = [
    7n,
    -1n,
    -12_345_678_901_234_567_890_123_456n,
    19_999_999_999_999_999_999n,
    1n,
  ];

  const vector = makeDecimalVector(values);
  const middle = vector.slice(1, 4);
  const read = decimal128Reader(middle);

  assert.equal(middle.data[0].offset, 1);
  assert.deepEqual(
    Array.from({ length: middle.length }, (_value, index) => read(index)),
    values.slice(1, 4)
  );
});

test("nullable Decimal128 retains a validity offset while its value view is sliced", () => {
  const vector = makeDecimalVector([1n, 0n, -123n, 19n], {
    nullBitmap: Uint8Array.of(0b1101),
    nullCount: 1,
  }).slice(1, 4);

  assert.throws(() => decimal128Reader(vector), /non-null/u);
  const read = decimal128Reader(vector, true);
  assert.deepEqual([read(0), read(1), read(2)], [null, -123n, 19n]);
});
