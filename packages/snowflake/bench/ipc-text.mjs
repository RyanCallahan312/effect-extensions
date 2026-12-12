// Benchmark-only reader for complete V5 Arrow IPC streams with flat Utf8
// fields. Columnar format: https://arrow.apache.org/docs/format/Columnar.html
// Metadata layout: https://flatbuffers.dev/internals/
const CONTINUATION = 0xff_ff_ff_ff;
const SCHEMA = 1;
const RECORD_BATCH = 3;
const V5 = 4;
const UTF8 = 5;
const MAX_BYTES = 512 * 1024 * 1024;
const MAX_METADATA_BYTES = 1024 * 1024;
const MAX_METADATA_STRING_BYTES = 4096;
const MAX_METADATA_PAIRS = 64;
const MAX_COLUMNS = 256;
const MAX_BATCHES = 65_536;

const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

const check = (condition, detail) => {
  if (!condition) {
    throw new Error(`Invalid or unsupported Arrow IPC: ${detail}`);
  }
};

const count64 = (view, position, max) => {
  const value = view.getBigInt64(position, true);
  check(value >= 0n && value <= BigInt(max), "invalid 64-bit length or offset");

  return Number(value);
};

const metadataReader = (bytes) => {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);

  const checkRange = (start, width) => {
    check(
      start >= 0 && start + width <= bytes.length,
      "FlatBuffer metadata range"
    );
  };

  const relativeOffset = (at) => {
    checkRange(at, 4);
    check(at % 4 === 0, "unaligned FlatBuffer reference");
    const distance = view.getUint32(at, true);

    check(distance >= 4, "FlatBuffer reference");
    checkRange(at + distance, 4);

    return at + distance;
  };

  const table = (at) => {
    checkRange(at, 4);
    const vtable = at - view.getInt32(at, true);
    checkRange(vtable, 4);
    check(
      at % 4 === 0 && vtable >= 4 && vtable % 2 === 0,
      "unaligned FlatBuffer table"
    );

    const vtableSize = view.getUint16(vtable, true);
    const objectSize = view.getUint16(vtable + 2, true);
    check(
      vtableSize >= 4 && vtableSize % 2 === 0 && objectSize >= 4,
      "FlatBuffer table size"
    );
    checkRange(vtable, vtableSize);
    checkRange(at, objectSize);
    check(
      vtable + vtableSize <= at || at + objectSize <= vtable,
      "FlatBuffer overlapping table"
    );

    return { at, objectSize, vtable, vtableSize };
  };

  const field = (entry, index, width) => {
    const slot = 4 + index * 2;

    if (slot >= entry.vtableSize) {
      return null;
    }

    const offset = view.getUint16(entry.vtable + slot, true);

    if (offset === 0) {
      return null;
    }

    check(
      offset >= 4 &&
        offset + width <= entry.objectSize &&
        (entry.at + offset) % width === 0,
      "FlatBuffer field location"
    );

    return entry.at + offset;
  };

  const scalar = (entry, index, width) => {
    const at = field(entry, index, width);

    if (at === null) {
      return 0;
    }

    return width === 1 ? view.getUint8(at) : view.getInt16(at, true);
  };

  const reference = (entry, index) => {
    const at = field(entry, index, 4);

    return at === null ? null : relativeOffset(at);
  };

  const vector = (entry, index, width) => {
    const at = reference(entry, index);

    if (at === null) {
      return { count: 0, start: 0 };
    }

    const count = view.getUint32(at, true);
    const start = at + 4;
    checkRange(start, count * width);
    check(start % Math.min(width, 8) === 0, "unaligned FlatBuffer vector");

    return { count, start };
  };

  const string = (entry, index) => {
    const at = reference(entry, index);
    check(at !== null, "missing FlatBuffer string");

    const start = at + 4;
    const length = view.getUint32(at, true);
    check(length <= MAX_METADATA_STRING_BYTES, "oversized FlatBuffer string");
    checkRange(start, length + 1);
    check(bytes[start + length] === 0, "missing FlatBuffer string terminator");

    return utf8.decode(bytes.subarray(start, start + length));
  };

  return {
    field,
    reference,
    relativeOffset,
    scalar,
    string,
    table,
    vector,
    view,
  };
};

const validateCustomMetadata = (meta, table, slot) => {
  const { count, start } = meta.vector(table, slot, 4);
  check(count <= MAX_METADATA_PAIRS, "too many FlatBuffer metadata entries");

  for (let index = 0; index < count; index += 1) {
    const pair = meta.table(meta.relativeOffset(start + index * 4));
    const key = meta.string(pair, 0);

    check(!key.startsWith("ARROW:extension:"), "extension metadata");

    if (meta.reference(pair, 1) !== null) {
      meta.string(pair, 1);
    }
  }
};

const readSchema = (meta, schema) => {
  check(meta.scalar(schema, 0, 2) === 0, "big-endian schema");
  check(meta.vector(schema, 3, 8).count === 0, "schema features");
  validateCustomMetadata(meta, schema, 2);

  const { count, start } = meta.vector(schema, 1, 4);
  check(count > 0 && count <= MAX_COLUMNS, "column limit");

  const fields = [];

  for (let index = 0; index < count; index += 1) {
    const field = meta.table(meta.relativeOffset(start + index * 4));
    check(meta.scalar(field, 2, 1) === UTF8, "expected UTF-8 columns");
    check(meta.reference(field, 4) === null, "dictionary columns");
    check(meta.vector(field, 5, 4).count === 0, "nested columns");

    const type = meta.reference(field, 3);
    check(type !== null, "missing UTF-8 type details");
    check(meta.table(type).vtableSize === 4, "unexpected UTF-8 type details");

    const nullable = meta.scalar(field, 1, 1);
    check(nullable === 0 || nullable === 1, "invalid column nullability");
    validateCustomMetadata(meta, field, 6);

    fields.push({ name: meta.string(field, 0), nullable: nullable === 1 });
  }

  return fields;
};

// A Buffer struct consists of two 64-bit fields: the offset and length.
const readBuffers = (meta, header, body, count) => {
  const buffers = meta.vector(header, 2, 16);
  check(buffers.count === count, "buffer count does not match schema");

  const views = [];
  let end = 0;

  for (let index = 0; index < count; index += 1) {
    const entry = buffers.start + index * 16;
    const offset = count64(meta.view, entry, body.length);
    const length = count64(meta.view, entry + 8, body.length);
    check(
      offset % 8 === 0 && offset + length <= body.length,
      "record batch body bounds"
    );

    if (length > 0) {
      check(offset >= end, "overlapping record batch buffers");
      end = offset + length;
    }

    views.push(body.subarray(offset, offset + length));
  }

  return views;
};

// Validity bits are numbered from the least significant bit in each byte.
const isValid = (validity, index) =>
  // oxlint-disable-next-line eslint/no-bitwise -- Arrow specifies a packed bitmask.
  (validity[index >>> 3] & (1 << (index & 7))) !== 0;

const readColumn = (numRows, nulls, validity, offsets, values) => {
  check(
    validity.length >= Math.ceil(numRows / 8) ||
      (validity.length === 0 && nulls === 0),
    "truncated validity bitmap"
  );
  check(offsets.length >= (numRows + 1) * 4, "truncated UTF-8 offsets");

  const offsetView = new DataView(
    offsets.buffer,
    offsets.byteOffset,
    offsets.byteLength
  );

  let previous = offsetView.getInt32(0, true);
  check(
    previous >= 0 && previous <= values.length,
    "invalid initial UTF-8 offset"
  );

  for (let index = 1; index <= numRows; index += 1) {
    const offset = offsetView.getInt32(index * 4, true);
    check(
      offset >= previous && offset <= values.length,
      "invalid UTF-8 offsets"
    );
    previous = offset;
  }

  if (validity.length !== 0) {
    let invalidBits = 0;

    for (let index = 0; index < numRows; index += 1) {
      if (!isValid(validity, index)) {
        invalidBits += 1;
      }
    }

    check(invalidBits === nulls, "null count does not match validity bitmap");
  }

  return {
    get(index) {
      if (!Number.isInteger(index) || index < 0 || index >= numRows) {
        throw new RangeError("Arrow row index out of range");
      }

      if (nulls > 0 && !isValid(validity, index)) {
        return null;
      }

      const offset = index * 4;

      return utf8.decode(
        values.subarray(
          offsetView.getInt32(offset, true),
          offsetView.getInt32(offset + 4, true)
        )
      );
    },
  };
};

const readBatch = (meta, header, body, fields) => {
  check(meta.reference(header, 3) === null, "compressed record batches");
  check(meta.vector(header, 4, 8).count === 0, "variadic record batch buffers");

  const length = meta.field(header, 0, 8);

  const numRows =
    length === null
      ? 0
      : count64(meta.view, length, Math.floor(body.length / 4));

  const nodes = meta.vector(header, 1, 16);
  check(
    nodes.count === fields.length,
    "field node count does not match schema"
  );

  const buffers = readBuffers(meta, header, body, fields.length * 3);

  const columns = fields.map(({ nullable }, index) => {
    const node = nodes.start + index * 16;
    check(
      count64(meta.view, node, numRows) === numRows,
      "field node row count"
    );

    const nulls = count64(meta.view, node + 8, numRows);
    check(nullable || nulls === 0, "NULL in nonnullable column");

    const start = index * 3;

    return readColumn(
      numRows,
      nulls,
      buffers[start],
      buffers[start + 1],
      buffers[start + 2]
    );
  });

  return { columns, numRows };
};

const readMessages = (bytes) => {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let fields;
  let cursor = 0;
  const records = [];

  while (cursor + 8 <= bytes.length) {
    check(
      view.getUint32(cursor, true) === CONTINUATION,
      "expected modern IPC continuation marker"
    );
    const metadataSize = view.getInt32(cursor + 4, true);
    const start = cursor + 8;

    if (metadataSize === 0) {
      check(
        fields !== undefined && start === bytes.length,
        "invalid stream ending"
      );

      return { fields, records };
    }

    check(
      metadataSize > 0 &&
        metadataSize % 8 === 0 &&
        metadataSize <= MAX_METADATA_BYTES &&
        start + metadataSize <= bytes.length,
      "truncated or oversized message metadata"
    );

    const bodyStart = start + metadataSize;
    const meta = metadataReader(bytes.subarray(start, bodyStart));
    const message = meta.table(meta.relativeOffset(0));
    check(meta.scalar(message, 0, 2) === V5, "expected V5 metadata");
    validateCustomMetadata(meta, message, 4);

    const bodyLengthField = meta.field(message, 3, 8);

    const bodyLength =
      bodyLengthField === null
        ? 0
        : count64(meta.view, bodyLengthField, bytes.length - bodyStart);

    check(bodyLength % 8 === 0, "unaligned message body length");
    cursor = bodyStart + bodyLength;

    const headerOffset = meta.reference(message, 2);
    check(headerOffset !== null, "missing message header");

    const header = meta.table(headerOffset);
    const kind = meta.scalar(message, 1, 1);

    if (fields === undefined) {
      check(
        kind === SCHEMA && bodyLength === 0,
        "expected initial schema message"
      );
      fields = readSchema(meta, header);
    } else {
      check(
        kind === RECORD_BATCH && records.length < MAX_BATCHES,
        "expected uncompressed record batches within batch limit"
      );
      records.push(
        readBatch(meta, header, bytes.subarray(bodyStart, cursor), fields)
      );
    }
  }

  throw new Error(
    "Invalid or unsupported Arrow IPC: missing end-of-stream marker"
  );
};

/**
 * Read complete little-endian, uncompressed Arrow IPC streams with a V5
 * schema and flat Utf8 columns. Requires the modern explicit end marker.
 * Bounds input to 512 MiB, metadata to 1 MiB per message, and the schema to
 * 256 columns. No file format, dictionaries, extensions, or nested types.
 * Returned views borrow the input bytes. Keep them unchanged. UTF-8
 * contents are checked when a non-null cell is read.
 */
export const readTextIpc = (bytes) => {
  check(
    bytes instanceof Uint8Array && bytes.length <= MAX_BYTES,
    "expected bounded byte input"
  );
  const { fields, records } = readMessages(bytes);
  const names = Object.freeze(fields.map(({ name }) => name));
  let numRows = 0;

  const ends = records.map((record) => {
    numRows += record.numRows;

    return numRows;
  });

  const batches = Object.freeze(
    records.map(({ columns, numRows: count }) => ({
      getChild: (name) => columns[names.indexOf(name)] ?? null,
      numRows: count,
    }))
  );

  return {
    batchCount: batches.length,
    batches,
    get(row, column) {
      if (
        !Number.isInteger(row) ||
        row < 0 ||
        row >= numRows ||
        !Number.isInteger(column) ||
        column < 0 ||
        column >= names.length
      ) {
        throw new RangeError("Arrow cell index out of range");
      }

      let low = 0;
      let high = records.length - 1;

      while (low < high) {
        const middle = Math.floor((low + high) / 2);

        if (row < ends[middle]) {
          high = middle;
        } else {
          low = middle + 1;
        }
      }

      return records[low].columns[column].get(row - (ends[low - 1] ?? 0));
    },
    names,
    numRows,
  };
};
