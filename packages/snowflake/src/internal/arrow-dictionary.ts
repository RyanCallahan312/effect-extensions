import type { SnowflakeField, SnowflakeValue } from "../values.ts";
import { check, readMetadata } from "./arrow-flatbuffer.ts";
import type { FlatTable, MetadataReader } from "./arrow-flatbuffer.ts";
import { dictionaryId, maxRows } from "./arrow-ipc.ts";
import { logicalType, reconcileColumn } from "./arrow-types.ts";

export const dictionaryIndex = (meta: MetadataReader, table: FlatTable) => {
  check(
    meta.scalar(table, 2, 1) <= 1 && meta.scalar(table, 3, 2) === 0,
    "invalid Arrow dictionary encoding"
  );
  const type = meta.reference(table, 1);
  const index = type === null ? undefined : meta.table(type);
  const width = index === undefined ? 32 : meta.scalar(index, 0, 4);
  const signed = index === undefined ? 1 : meta.scalar(index, 1, 1);
  check(
    (width === 8 || width === 16 || width === 32 || width === 64) &&
      signed <= 1,
    "invalid dictionary index type"
  );

  return { id: dictionaryId(meta, table), signed: signed === 1, width };
};

export type DictionaryIndex = ReturnType<typeof dictionaryIndex>;

export const readIndexArray = (
  layout: DictionaryIndex,
  data: Uint8Array,
  rows: number
) => {
  const width = layout.width / 8;
  check(data.length >= rows * width, "truncated dictionary indices");
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);

  switch (layout.width) {
    case 8: {
      return layout.signed
        ? (row: number) => view.getInt8(row)
        : (row: number) => view.getUint8(row);
    }

    case 16: {
      return layout.signed
        ? (row: number) => view.getInt16(row * 2, true)
        : (row: number) => view.getUint16(row * 2, true);
    }

    case 32: {
      return layout.signed
        ? (row: number) => view.getInt32(row * 4, true)
        : (row: number) => view.getUint32(row * 4, true);
    }

    case 64: {
      // Dictionary length is bounded far below the largest exact JS integer.
      // Any value too large for Number to preserve remains out of range.
      return layout.signed
        ? (row: number) => Number(view.getBigInt64(row * 8, true))
        : (row: number) => Number(view.getBigUint64(row * 8, true));
    }

    default: {
      throw new Error(
        "Invalid or unsupported Arrow IPC: dictionary index type"
      );
    }
  }
};

type ReadValue = (row: number) => SnowflakeValue;

interface Segment {
  readonly start: number;
  readonly read: ReadValue;
}

/** Append-only on delta. Record batches capture the length before later messages. */
export class DictionaryValues {
  readonly #segments: Segment[] = [];
  #length = 0;

  append(length: number, read: ReadValue) {
    if (length !== 0) {
      check(this.#length + length <= maxRows, "dictionary value count limit");
      this.#segments.push({ read, start: this.#length });
      this.#length += length;
    }
  }

  snapshot(): ReadValue {
    const segments = this.#segments;
    const length = this.#length;
    const limit = segments.length;

    if (limit === 1) {
      const [first] = segments;
      check(first !== undefined, "missing dictionary entries");

      return (index) => {
        check(index >= 0 && index < length, "dictionary index out of bounds");

        return first.read(index);
      };
    }

    return (index) => {
      check(index >= 0 && index < length, "dictionary index out of bounds");
      let low = 0;
      let high = limit - 1;

      while (low < high) {
        const middle = Math.ceil((low + high) / 2);
        const segment = segments[middle];
        check(segment !== undefined, "missing dictionary entries");

        if (index < segment.start) {
          high = middle - 1;
        } else {
          low = middle;
        }
      }

      const segment = segments[low];
      check(segment !== undefined, "missing dictionary entries");

      return segment.read(index - segment.start);
    };
  }
}

// Arrow Schema.fbs discriminants/parameters for types the typed reader handles.
const valueTypeParameters = (meta: MetadataReader, field: FlatTable) => {
  const tag = meta.scalar(field, 2, 1);
  const offset = meta.reference(field, 3);
  check(offset !== null, "missing dictionary value type");
  const type = meta.table(offset);

  const unit = () =>
    meta.field(type, 0, 2) === null ? 1 : meta.scalar(type, 0, 2);

  switch (tag) {
    case 2: {
      return [tag, meta.scalar(type, 0, 4), meta.scalar(type, 1, 1)];
    }

    case 7: {
      return [
        tag,
        meta.scalar(type, 0, 4),
        meta.scalar(type, 1, 4),
        meta.scalar(type, 2, 4) || 128,
      ];
    }

    case 9: {
      return [
        tag,
        unit(),
        meta.field(type, 1, 4) === null ? 32 : meta.scalar(type, 1, 4),
      ];
    }

    case 10: {
      const timezone =
        meta.reference(type, 1) === null ? "" : meta.string(type, 1);

      return [tag, meta.scalar(type, 0, 2), timezone];
    }

    case 8: {
      return [tag, unit()];
    }

    case 3: {
      return [tag, meta.scalar(type, 0, 2)];
    }

    case 16: {
      return [tag, meta.scalar(type, 0, 4)];
    }

    case 17: {
      return [tag, meta.scalar(type, 0, 1)];
    }

    default: {
      return [tag];
    }
  }
};

interface ValueType {
  readonly parameters: readonly (number | string)[];
  readonly metadata: readonly (string | null | undefined)[];
  readonly children: readonly ValueType[];
  readonly name: string | undefined;
  readonly nullable: boolean | undefined;
  readonly dictionary: string | undefined;
}

/** Fingerprint decoded-value schema only, independent of top-level field name/index type. */
const valueType = (
  meta: MetadataReader,
  field: FlatTable,
  expected: SnowflakeField | undefined,
  root: boolean,
  mapFields?: readonly SnowflakeField[]
): ValueType => {
  const parameters = valueTypeParameters(meta, field);
  const metadata = readMetadata(meta, field, 6);

  if (expected !== undefined) {
    reconcileColumn(metadata, expected);
  }

  const dictionaryOffset = meta.reference(field, 4);

  const dictionary =
    root || dictionaryOffset === null
      ? undefined
      : dictionaryIndex(meta, meta.table(dictionaryOffset));

  const children = meta.vector(field, 5, 4);

  return {
    children: Array.from({ length: children.count }, (_, index) => {
      const child = meta.table(meta.relativeOffset(children.start + index * 4));

      return parameters[0] === 17
        ? valueType(meta, child, undefined, false, expected?.fields)
        : valueType(
            meta,
            child,
            (mapFields ?? expected?.fields)?.[index],
            false
          );
    }),
    dictionary:
      dictionary === undefined
        ? undefined
        : `${dictionary.id}:${dictionary.width}:${dictionary.signed}`,
    metadata: [
      logicalType(metadata),
      metadata.get("scale"),
      metadata.get("precision"),
    ],
    name: root ? undefined : meta.string(field, 0),
    nullable: root
      ? undefined
      : meta.scalar(field, 1, 1) === 1 && expected?.nullable !== false,
    parameters,
  };
};

export const dictionaryValueTypeKey = (
  meta: MetadataReader,
  field: FlatTable,
  expected: SnowflakeField | undefined
) => JSON.stringify(valueType(meta, field, expected, true));
