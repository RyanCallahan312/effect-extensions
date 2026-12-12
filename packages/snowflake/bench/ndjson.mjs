import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";

import { Predicate } from "effect";

const flushRows = 1024;

export const measureNdjson = async (consume) => {
  const hash = createHash("sha256");
  const pending = [];
  let bytes = 0;
  let rows = 0;
  let firstRowMs;
  const start = performance.now();

  const flush = () => {
    const chunk = Buffer.from(pending.join(""), "utf-8");
    bytes += chunk.byteLength;
    hash.update(chunk);
    pending.length = 0;
  };

  await consume((row) => {
    firstRowMs ??= performance.now() - start;
    rows += 1;
    assert.equal(row.length, 2);
    assert.equal(
      row[0],
      String(rows),
      "row IDs must be ordered and consecutive"
    );
    assert.ok(
      row[1] === null || Predicate.isString(row[1]),
      "expected text payload"
    );
    pending.push(`${JSON.stringify(row)}\n`);

    if (pending.length === flushRows) {
      flush();
    }
  });

  if (pending.length > 0) {
    flush();
  }

  const totalMs = performance.now() - start;

  return { bytes, firstRowMs, rows, sha256: hash.digest("hex"), totalMs };
};

export const expectedNdjson = (rows) => {
  const hash = createHash("sha256");
  let bytes = 0;

  for (let n = 1; n <= rows; n += 1) {
    const payload = createHash("sha256").update(String(n)).digest("hex");
    const line = `["${n}","${payload}"]\n`;
    bytes += Buffer.byteLength(line);
    hash.update(line);
  }

  return { bytes, rows, sha256: hash.digest("hex") };
};
