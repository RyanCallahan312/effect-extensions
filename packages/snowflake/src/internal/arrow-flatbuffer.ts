// Arrow metadata follows the FlatBuffers binary format:
// https://flatbuffers.dev/internals/
const MAX_METADATA_STRING_BYTES = 4096;
const MAX_METADATA_PAIRS = 64;

export interface FlatTable {
  readonly at: number;
  readonly objectSize: number;
  readonly vtable: number;
  readonly vtableSize: number;
}

const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export const check: (
  condition: unknown,
  detail: string
) => asserts condition = (condition, detail) => {
  if (!condition) {
    throw new Error(`Invalid or unsupported Arrow IPC: ${detail}`);
  }
};

export const count64 = (view: DataView, position: number, max: number) => {
  const value = view.getBigInt64(position, true);
  check(value >= 0n && value <= BigInt(max), "invalid 64-bit length or offset");

  return Number(value);
};

export const decodeUtf8 = (bytes: Uint8Array) => {
  try {
    return utf8.decode(bytes);
  } catch {
    throw new Error("Invalid Arrow IPC UTF-8 text");
  }
};

export const metadataReader = (bytes: Uint8Array) => {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);

  const checkRange = (start: number, width: number) => {
    check(
      start >= 0 && start + width <= bytes.length,
      "FlatBuffer metadata range"
    );
  };

  const relativeOffset = (at: number) => {
    checkRange(at, 4);
    check(at % 4 === 0, "unaligned FlatBuffer reference");
    const distance = view.getUint32(at, true);

    check(distance >= 4, "FlatBuffer reference");
    checkRange(at + distance, 4);

    return at + distance;
  };

  const table = (at: number): FlatTable => {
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

  const field = (entry: FlatTable, index: number, width: number) => {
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

  const scalar = (entry: FlatTable, index: number, width: number) => {
    const at = field(entry, index, width);

    if (at === null) {
      return 0;
    }

    switch (width) {
      case 1: {
        return view.getUint8(at);
      }

      case 2: {
        return view.getInt16(at, true);
      }

      default: {
        return view.getInt32(at, true);
      }
    }
  };

  const reference = (entry: FlatTable, index: number) => {
    const at = field(entry, index, 4);

    return at === null ? null : relativeOffset(at);
  };

  const vector = (entry: FlatTable, index: number, width: number) => {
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

  const string = (entry: FlatTable, index: number) => {
    const at = reference(entry, index);
    check(at !== null, "missing FlatBuffer string");

    const start = at + 4;
    const length = view.getUint32(at, true);
    check(length <= MAX_METADATA_STRING_BYTES, "oversized FlatBuffer string");
    checkRange(start, length + 1);
    check(bytes[start + length] === 0, "missing FlatBuffer string terminator");

    return decodeUtf8(bytes.subarray(start, start + length));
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

export type MetadataReader = ReturnType<typeof metadataReader>;

export const readMetadata = (
  meta: MetadataReader,
  table: FlatTable,
  slot: number
) => {
  const values = new Map<string, string | null>();
  const { count, start } = meta.vector(table, slot, 4);
  check(count <= MAX_METADATA_PAIRS, "too many FlatBuffer metadata entries");

  for (let index = 0; index < count; index += 1) {
    const pair = meta.table(meta.relativeOffset(start + index * 4));
    const key = meta.string(pair, 0);

    check(!key.startsWith("ARROW:extension:"), "extension metadata");

    check(!values.has(key), "duplicate FlatBuffer metadata key");
    values.set(
      key,
      meta.reference(pair, 1) === null ? null : meta.string(pair, 1)
    );
  }

  return values;
};
