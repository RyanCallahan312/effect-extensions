import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";

import { Predicate } from "effect";

export const typedSql =
  "SELECT ID, EXACT_INT, EXACT_DECIMAL, NULLABLE_TEXT, BYTES FROM BENCH_TYPED_ROWS ORDER BY N";

export const decimal128Reader = (vector, allowNulls = false) => {
  const [data] = vector.data;
  assert.ok(
    vector.data.length === 1 &&
      data.values instanceof Uint32Array &&
      data.stride === 4 &&
      data.values.byteLength >= data.length * 16,
    "expected an exact Arrow Decimal128"
  );

  if (!allowNulls) {
    assert.equal(data.nullCount, 0, "expected non-null numeric values");
  }

  const { values } = data;

  // Arrow slices the fixed-width values view when slicing Data. Its offset
  // still indexes the validity bitmap, so it must not be applied a second time.
  const words = new DataView(
    values.buffer,
    values.byteOffset,
    data.length * 16
  );

  const read = (index) =>
    words.getBigInt64(index * 16 + 8, true) * 2n ** 64n +
    words.getBigUint64(index * 16, true);

  return data.nullCount === 0
    ? read
    : (index) => (vector.isValid(index) ? read(index) : null);
};

export const exactIntegerReader = (vector) => {
  const [data] = vector.data;

  if (vector.data.length === 1 && data.values instanceof BigInt64Array) {
    assert.equal(data.nullCount, 0, "expected non-null numeric values");
    const { values } = data;

    return (index) => values[index];
  }

  assert.equal(vector.type.scale, 0, "expected an unscaled integer");

  return decimal128Reader(vector);
};

export const typedArrowRow = (batch, accept, formatDecimal) => {
  const ids = batch.getChild("ID");
  const integers = batch.getChild("EXACT_INT");
  const decimals = batch.getChild("EXACT_DECIMAL");
  const texts = batch.getChild("NULLABLE_TEXT");
  const bytes = batch.getChild("BYTES");
  assert.equal(decimals.type.scale, 2);
  const readInteger = exactIntegerReader(integers);
  const readDecimal = decimal128Reader(decimals);

  for (let index = 0; index < batch.numRows; index += 1) {
    accept({
      BYTES: bytes.get(index),
      EXACT_DECIMAL: formatDecimal(readDecimal(index), 2),
      EXACT_INT: readInteger(index),
      ID: ids.get(index),
      NULLABLE_TEXT: texts.get(index),
    });
  }
};

export const typedPayload = (row) => {
  assert.ok(Predicate.isBigInt(row.EXACT_INT), "expected exact bigint");
  assert.ok(Predicate.isString(row.EXACT_DECIMAL), "expected decimal text");
  assert.ok(
    row.NULLABLE_TEXT === null || Predicate.isString(row.NULLABLE_TEXT)
  );
  assert.ok(row.BYTES instanceof Uint8Array, "expected binary bytes");

  return JSON.stringify([
    row.EXACT_INT.toString(),
    row.EXACT_DECIMAL,
    row.NULLABLE_TEXT,
    Buffer.from(row.BYTES).toString("hex"),
  ]);
};

export const typedChecksum = (rows) => {
  const hash = createHash("sha256");

  for (let n = 1; n <= rows; n += 1) {
    const id = String(n);
    const integer = (9_007_199_254_740_992n + BigInt(n)).toString();
    const fraction = String(n % 100).padStart(2, "0");
    const text = n % 4 === 0 ? null : `tag-${id}`;
    const bytes = createHash("sha256").update(id).digest("hex").slice(0, 8);
    hash.update(
      JSON.stringify([integer, `12345678901234567890.${fraction}`, text, bytes])
    );
    hash.update("\n");
  }

  return hash.digest("hex");
};
