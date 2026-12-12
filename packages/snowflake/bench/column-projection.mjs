import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";

import { Predicate } from "effect";

export const collectColumn = (length, read) => {
  // oxlint-disable-next-line unicorn/no-new-array -- Match the built-in physical column getter's exact allocation.
  const values = new Array(length);

  for (let index = 0; index < length; index += 1) {
    values[index] = read(index);
  }

  return values;
};

export const verifyProjection = (batches, workload, borrow) => {
  const hash = createHash("sha256");
  const arrays = new Set();
  const buffers = new Set();
  let rows = 0;
  let nonemptyCells = 0;
  let nonnullCells = 0;

  for (const [amounts, binaries] of batches) {
    assert.ok(Array.isArray(amounts) && Array.isArray(binaries));
    assert.equal(amounts.length, binaries.length);
    arrays.add(amounts);
    arrays.add(binaries);
    rows += amounts.length;

    for (let row = 0; row < amounts.length; row += 1) {
      const amount = amounts[row];
      const bytes = binaries[row];
      assert.ok(amount === null || Predicate.isString(amount));
      assert.ok(bytes === null || bytes instanceof Uint8Array);
      hash.update(
        JSON.stringify([
          amount,
          bytes === null ? null : Buffer.from(bytes).toString("hex"),
        ])
      );
      hash.update("\n");

      if (bytes !== null) {
        assert.ok(
          bytes.byteOffset + bytes.byteLength <= bytes.buffer.byteLength
        );

        if (bytes.byteLength > 0) {
          nonemptyCells += 1;
        }

        if (!borrow || bytes.byteLength > 0) {
          buffers.add(bytes.buffer);
        }

        nonnullCells += 1;
      }
    }
  }

  assert.equal(rows, workload.rows);
  assert.equal(
    arrays.size,
    2 * batches.length,
    "each batch emits fresh column arrays"
  );
  assert.equal(hash.digest("hex"), workload.columnProjection.orderedSha256);

  if (borrow) {
    assert.ok(
      buffers.size < nonemptyCells,
      "expected shared backing among nonempty BINARY cells"
    );
  } else {
    assert.equal(
      buffers.size,
      nonnullCells,
      "expected independent BINARY copies"
    );
  }

  return {
    batches: batches.length,
    distinctBackings: buffers.size,
    nonemptyCells,
  };
};
