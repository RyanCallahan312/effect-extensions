import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";

import { Predicate } from "effect";

export const verify = (rows, workload, positional = false) => {
  assert.equal(rows.length, workload.rows);
  const hash = createHash("sha256");
  const vectors = new Set();

  for (let index = 0; index < rows.length; index += 1) {
    const row = rows[index];

    if (positional) {
      assert.ok(Array.isArray(row));
      assert.equal(row.length, workload.names.length);
    } else {
      assert.deepEqual(Object.keys(row), workload.names);
    }

    assert.equal(positional ? row[0] : row.ID, String(index + 1));

    const values = workload.names.map((name, column) => {
      const value = row[positional ? column : name];

      if (value === null) {
        return value;
      }

      if (name === "BYTES") {
        assert.ok(value instanceof Uint8Array);

        return Buffer.from(value).toString("hex");
      }

      if (name === "EMBEDDING") {
        assert.ok(Array.isArray(value));
        assert.equal(value.length, workload.dimension);
        assert.ok(value.every(Number.isFinite));
        assert.ok(!vectors.has(value), "expected a fresh vector per row");
        vectors.add(value);

        return value;
      }

      assert.ok(Predicate.isString(value));

      return value;
    });

    hash.update(JSON.stringify(values));
    hash.update("\n");
  }

  assert.equal(hash.digest("hex"), workload.orderedSha256);
};
