import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createRequire } from "node:module";
import { test } from "node:test";
import { zstdCompressSync } from "node:zlib";

import { readTextIpc } from "./ipc-text.mjs";

const requireFromAdbc = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const {
  CompressionType,
  Table,
  Utf8,
  compressionRegistry,
  vectorFromArray,
  tableToIPC,
} = requireFromAdbc("apache-arrow");

const batch = (ids, descriptions) =>
  new Table({
    ID: vectorFromArray(ids, new Utf8()),
    "名 💬": vectorFromArray(descriptions, new Utf8()),
  });

const fixture = () => {
  const first = batch(["1", "2", "3"], ["snow ☃", null, ""]);
  const second = batch(["4", "5"], ["\uFEFFBOM", "💧 café"]);

  return tableToIPC(new Table([...first.batches, ...second.batches]), "stream");
};

test("reads padded UTF-8 Arrow batches from offset byte views without losing data", () => {
  const bytes = Uint8Array.of(0, ...fixture(), 0).subarray(1, -1);
  const result = readTextIpc(bytes);

  assert.equal(result.numRows, 5);
  assert.equal(result.batchCount, 2);
  assert.deepEqual(result.names, ["ID", "名 💬"]);
  assert.deepEqual(
    result.batches.map(({ numRows }) => numRows),
    [3, 2]
  );
  assert.deepEqual(
    Array.from({ length: result.numRows }, (_, row) => [
      result.get(row, 0),
      result.get(row, 1),
    ]),
    [
      ["1", "snow ☃"],
      ["2", null],
      ["3", ""],
      ["4", "\uFEFFBOM"],
      ["5", "💧 café"],
    ]
  );
  assert.equal(result.batches[1].getChild("名 💬").get(1), "💧 café");
  assert.equal(result.batches[0].getChild("missing"), null);
  assert.throws(() => result.batches[1].getChild("ID").get(2), RangeError);
  assert.throws(() => result.get(5, 0), RangeError);
  assert.throws(() => result.get(0, -1), RangeError);
});

test("rejects Arrow files, dictionary columns and non-Utf8 columns", () => {
  assert.throws(
    () => readTextIpc(tableToIPC(batch(["1"], ["value"]), "file")),
    /continuation/u
  );

  const dictionary = new Table({
    DICTIONARY: vectorFromArray(["repeat", "repeat"]),
  });

  assert.throws(
    () => readTextIpc(tableToIPC(dictionary, "stream")),
    /dictionary/u
  );
  const numeric = new Table({ NUMBER: vectorFromArray([1, 2]) });
  assert.throws(
    () => readTextIpc(tableToIPC(numeric, "stream")),
    /UTF-8 columns/u
  );
});

test("rejects record batches compressed by the installed Arrow writer", () => {
  compressionRegistry.set(CompressionType.ZSTD, { encode: zstdCompressSync });

  const table = batch(["1"], ["repeated".repeat(500)]);
  const compressed = tableToIPC(table, "stream", CompressionType.ZSTD);

  assert.throws(() => readTextIpc(compressed), /compressed record batches/u);
});

test("rejects truncated messages, bad FlatBuffer references, and trailing bytes", () => {
  const bytes = fixture();
  const invalidReference = Uint8Array.from(bytes);
  const view = new DataView(invalidReference.buffer);
  view.setUint32(8, 65_535, true);

  assert.throws(() => readTextIpc(bytes.subarray(0, 4)), /end-of-stream/u);
  assert.throws(() => readTextIpc(bytes.subarray(0, 17)), /truncated/u);
  assert.throws(() => readTextIpc(bytes.subarray(0, -8)), /end-of-stream/u);
  assert.throws(
    () => readTextIpc(Uint8Array.of(...bytes, 0)),
    /invalid stream ending/u
  );
  assert.throws(() => readTextIpc(invalidReference), /metadata range/u);
});

const recordLocations = (bytes) => {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const at = 8 + view.getInt32(4, true);
  const metadata = at + 8;
  const body = metadata + view.getInt32(at + 4, true);

  const ref = (offset) => offset + view.getUint32(offset, true);

  const field = (table, index) =>
    table +
    view.getUint16(table - view.getInt32(table, true) + 4 + index * 2, true);

  const message = ref(metadata);
  const header = ref(field(message, 2));
  const nodes = ref(field(header, 1)) + 4;
  const buffers = ref(field(header, 2)) + 4;

  return { body, buffers, nodes, view };
};

test("rejects malformed body offsets, counts, and validity bitmaps", () => {
  const shortBody = fixture().subarray(0, -30);
  assert.throws(() => readTextIpc(shortBody), /length|truncated/u);

  const wrongCount = fixture();
  const invalidNode = recordLocations(wrongCount);
  invalidNode.view.setBigInt64(invalidNode.nodes, 1n, true);
  assert.throws(() => readTextIpc(wrongCount), /field node row count/u);

  const badOffsets = fixture();
  const invalidOffsets = recordLocations(badOffsets);

  const firstOffsets = Number(
    invalidOffsets.view.getBigInt64(invalidOffsets.buffers + 16, true)
  );

  invalidOffsets.view.setInt32(
    invalidOffsets.body + firstOffsets + 4,
    -1,
    true
  );
  assert.throws(() => readTextIpc(badOffsets), /invalid UTF-8 offsets/u);

  const badValidity = fixture();
  const invalidValidity = recordLocations(badValidity);

  const secondValidity = Number(
    invalidValidity.view.getBigInt64(invalidValidity.buffers + 48, true)
  );

  badValidity[invalidValidity.body + secondValidity] = 0;
  assert.throws(() => readTextIpc(badValidity), /validity bitmap/u);

  const badRange = fixture();
  const invalidRange = recordLocations(badRange);
  invalidRange.view.setBigInt64(invalidRange.buffers + 16 + 8, 100_000n, true);
  assert.throws(() => readTextIpc(badRange), /length or offset/u);
});

test("rejects malformed UTF-8 when a cell is accessed", () => {
  const bytes = Buffer.from(fixture());
  const start = bytes.indexOf("snow ☃");
  assert.ok(start > 0);
  bytes[start] = 0xff;

  const result = readTextIpc(bytes);
  assert.equal(result.get(0, 0), "1");
  assert.throws(() => result.get(0, 1), /utf-8/iu);
});
