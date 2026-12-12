import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { test } from "node:test";

import { expectedNdjson, measureNdjson } from "./ndjson.mjs";

test("writes escaped text and SQL-null cells as positional UTF-8 NDJSON", async () => {
  const sample = await measureNdjson((emit) => {
    emit(["1", '雪\n"']);
    emit(["2", null]);
  });

  const bytes = '["1","雪\\n\\\""]\n["2",null]\n';

  assert.equal(sample.rows, 2);
  assert.equal(sample.bytes, Buffer.byteLength(bytes));
  assert.equal(sample.sha256, createHash("sha256").update(bytes).digest("hex"));
});

test("matches the independent expected export across writer flushes", async () => {
  const rows = 1025;

  const sample = await measureNdjson((emit) => {
    for (let n = 1; n <= rows; n += 1) {
      const id = String(n);
      emit([id, createHash("sha256").update(id).digest("hex")]);
    }
  });

  assert.deepEqual(
    { bytes: sample.bytes, rows: sample.rows, sha256: sample.sha256 },
    expectedNdjson(rows)
  );
});
