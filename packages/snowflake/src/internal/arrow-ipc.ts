import {
  check,
  count64,
  metadataReader,
  readMetadata,
} from "./arrow-flatbuffer.ts";
import type { FlatTable, MetadataReader } from "./arrow-flatbuffer.ts";

// https://arrow.apache.org/docs/format/Columnar.html#streaming-format
const continuation = 0xff_ff_ff_ff;
const schemaMessage = 1;
const dictionaryMessage = 2;
const recordBatchMessage = 3;
const version4 = 3;
const version5 = 4;
const maxMetadataBytes = 1024 * 1024;
const maxMessages = 65_536;

export const maxArrowBytes = 512 * 1024 * 1024;
export const maxColumns = 256;
export const maxNestedDepth = 64;
export const maxPhysicalFields = 16_384;
export const maxRows = 20_000_000;

interface IpcVisitor {
  readonly raw?: boolean;
  readonly schema: (meta: MetadataReader, header: FlatTable) => void;
  readonly record: (
    meta: MetadataReader,
    header: FlatTable,
    body: Uint8Array,
    rows: number
  ) => void;
  readonly dictionary: (
    meta: MetadataReader,
    record: FlatTable,
    body: Uint8Array,
    batch: {
      readonly id: bigint;
      readonly delta: boolean;
      readonly rows: number;
    }
  ) => void;
}

const recordRows = (meta: MetadataReader, header: FlatTable) => {
  const length = meta.field(header, 0, 8);

  return length === null ? 0 : count64(meta.view, length, maxRows);
};

export const dictionaryId = (meta: MetadataReader, table: FlatTable) => {
  const field = meta.field(table, 0, 8);

  return field === null ? 0n : meta.view.getBigInt64(field, true);
};

// Only the typed reader interprets the physical type and logical metadata.
export const schemaField = (meta: MetadataReader, field: FlatTable) => {
  const typeRef = meta.reference(field, 3);
  const physicalType = meta.scalar(field, 2, 1);
  const nullable = meta.scalar(field, 1, 1);
  check(typeRef !== null && physicalType !== 0, "missing physical type");
  check(nullable === 0 || nullable === 1, "invalid column nullability");

  return {
    children: meta.vector(field, 5, 4),
    dictionaryOffset: meta.reference(field, 4),
    nullable,
    physicalType,
    type: meta.table(typeRef),
  };
};

export const recordNodes = (
  meta: MetadataReader,
  header: FlatTable,
  expected: number
) => {
  const nodes = meta.vector(header, 1, 16);
  check(nodes.count === expected, "field node count does not match schema");

  return nodes.start;
};

// A root node must match the batch. Child lengths depend on the physical
// layout, so only the typed reader can supply their expected row counts.
export const fieldNode = (
  view: DataView,
  position: number,
  expected?: number
) => {
  const length = count64(view, position, expected ?? Number.MAX_SAFE_INTEGER);
  check(expected === undefined || length === expected, "field node row count");

  return { length, nulls: count64(view, position + 8, length) };
};

export const visitBuffers = (
  meta: MetadataReader,
  header: FlatTable,
  bodyLength: number,
  visit?: (offset: number, length: number) => void,
  expectedCount?: number
) => {
  const buffers = meta.vector(header, 2, 16);
  check(
    expectedCount === undefined || buffers.count === expectedCount,
    "buffer count does not match schema"
  );

  let end = 0;

  // Buffer is an inline FlatBuffer struct with 64-bit offset and length.
  for (let index = 0; index < buffers.count; index += 1) {
    const entry = buffers.start + index * 16;
    const offset = count64(meta.view, entry, bodyLength);
    const length = count64(meta.view, entry + 8, bodyLength);
    check(
      offset % 8 === 0 && offset + length <= bodyLength,
      "record batch body bounds"
    );

    if (length > 0) {
      check(offset >= end, "overlapping record batch buffers");
      end = offset + length;
    }

    visit?.(offset, length);
  }

  return buffers.count;
};

const readMessage = (
  bytes: Uint8Array,
  start: number,
  metadataSize: number,
  raw: boolean
) => {
  check(
    metadataSize > 0 &&
      metadataSize % 8 === 0 &&
      metadataSize <= maxMetadataBytes &&
      start + metadataSize <= bytes.length,
    "truncated or oversized message metadata"
  );

  const bodyStart = start + metadataSize;
  const meta = metadataReader(bytes.subarray(start, bodyStart));
  const message = meta.table(meta.relativeOffset(0));
  const version = meta.scalar(message, 0, 2);
  check(
    version === version5 || (raw && version === version4),
    raw ? "expected V4 or V5 metadata" : "expected V5 metadata"
  );

  if (raw) {
    // Custom metadata is opaque on the raw path. Validate its enclosing vector.
    meta.vector(message, 4, 4);
  } else {
    readMetadata(meta, message, 4);
  }

  const bodyLengthField = meta.field(message, 3, 8);

  const bodyLength =
    bodyLengthField === null
      ? 0
      : count64(meta.view, bodyLengthField, bytes.length - bodyStart);

  check(bodyLength % 8 === 0, "unaligned message body length");
  const end = bodyStart + bodyLength;

  const headerOffset = meta.reference(message, 2);
  check(headerOffset !== null, "missing message header");
  const header = meta.table(headerOffset);
  const kind = meta.scalar(message, 1, 1);

  return { bodyStart, end, header, kind, meta };
};

/** Scan modern encapsulated IPC messages. Only the typed consumer requires V5. */
export const scanArrowIpc = (
  bytes: Uint8Array,
  expectedRows: number | undefined,
  visitor: IpcVisitor
) => {
  check(
    bytes instanceof Uint8Array && bytes.length <= maxArrowBytes,
    "expected bounded byte input"
  );
  check(
    expectedRows === undefined ||
      (Number.isSafeInteger(expectedRows) &&
        expectedRows >= 0 &&
        expectedRows <= maxRows),
    "invalid connector row count"
  );

  const raw = visitor.raw === true;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let sawSchema = false;
  let ended = false;
  let cursor = 0;
  let numRows = 0;
  let count = 0;

  while (cursor + 8 <= bytes.length) {
    check(
      view.getUint32(cursor, true) === continuation,
      "expected modern IPC continuation marker"
    );
    const metadataSize = view.getInt32(cursor + 4, true);
    const start = cursor + 8;

    if (metadataSize === 0) {
      check(sawSchema && start === bytes.length, "invalid stream ending");
      cursor = start;
      ended = true;
      break;
    }

    const { bodyStart, end, header, kind, meta } = readMessage(
      bytes,
      start,
      metadataSize,
      raw
    );

    cursor = end;

    if (!sawSchema) {
      check(
        kind === schemaMessage && end === bodyStart,
        "expected initial schema message"
      );
      visitor.schema(meta, header);
      sawSchema = true;
      continue;
    }

    check(count < maxMessages, "expected record batches within batch limit");
    count += 1;
    const body = bytes.subarray(bodyStart, cursor);

    if (kind === dictionaryMessage) {
      const data = meta.reference(header, 1);
      const delta = meta.scalar(header, 2, 1);
      check(data !== null && delta <= 1, "invalid dictionary batch");
      const record = meta.table(data);
      visitor.dictionary(meta, record, body, {
        delta: delta === 1,
        id: dictionaryId(meta, header),
        rows: recordRows(meta, record),
      });
      continue;
    }

    check(
      kind === recordBatchMessage,
      "expected record batches within batch limit"
    );
    const rows = recordRows(meta, header);
    visitor.record(meta, header, body, rows);
    numRows += rows;
    check(numRows <= maxRows, "row limit");
  }

  // An independent manifest count distinguishes clean EOF from missing batches.
  check(
    ended ||
      (cursor === bytes.length && sawSchema && expectedRows !== undefined),
    "missing end-of-stream marker"
  );
  check(
    expectedRows === undefined || expectedRows === numRows,
    "connector and Arrow row count mismatch"
  );

  return numRows;
};
