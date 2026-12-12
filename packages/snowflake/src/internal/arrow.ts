import { Predicate } from "effect";

import type {
  SnowflakeColumn,
  SnowflakeField,
  SnowflakeValue,
} from "../values.ts";
import { decodeArrowDecfloat } from "./arrow-decfloat.ts";
import {
  DictionaryValues,
  dictionaryIndex,
  dictionaryValueTypeKey,
  readIndexArray,
} from "./arrow-dictionary.ts";
import type { DictionaryIndex } from "./arrow-dictionary.ts";
import {
  check,
  count64,
  decodeUtf8,
  readMetadata,
} from "./arrow-flatbuffer.ts";
import type { FlatTable, MetadataReader } from "./arrow-flatbuffer.ts";
import {
  dictionaryId,
  maxColumns,
  maxRows,
  recordRows,
  scanArrowIpc,
  visitBuffers,
} from "./arrow-ipc.ts";
import {
  formatTimestamp,
  isTimestamp,
  tickSize,
  timestampNanos,
} from "./arrow-temporal.ts";
import {
  arrowLayout,
  checkArrowMapKey,
  fieldScale,
  logicalType,
  reconcileColumn,
  signedWidth,
} from "./arrow-types.ts";
import type { ArrowLayout } from "./arrow-types.ts";
import { maxVectorDimension } from "./vector.ts";

export { maxArrowBytes } from "./arrow-ipc.ts";

export { inspectSnowflakeArrowIpc } from "./arrow-raw.ts";

const listType = 12;
const structType = 13;
const mapType = 17;
const integerType = 2;
const floatType = 3;
const binaryType = 4;
const fixedSizeListType = 16;

export type ArrowBinaryMode = "copy" | "view";

interface ArrowField {
  readonly name: string;
  readonly nullable: boolean;
  readonly layout:
    | ArrowLayout
    | TimestampStruct
    | DecfloatStruct
    | VectorLayout
    | DictionaryLayout
    | NativeLayout;
}

interface DictionaryLayout extends DictionaryIndex {
  readonly kind: "dictionary";
  readonly requireValue: boolean;
}

interface DictionaryDefinition {
  readonly field: ArrowField;
  readonly valueTypeKey: string;
}

type NativeLayout =
  | { readonly kind: "list"; readonly child: ArrowField }
  | { readonly kind: "object"; readonly fields: readonly ArrowField[] }
  | {
      readonly kind: "map";
      readonly key: ArrowField;
      readonly value: ArrowField;
    };

const maxNestedDepth = 64;
const maxPhysicalFields = 16_384;
const maxMemoizedDictionaryRows = 256;
const maxMemoizedDictionaryTextLength = 4096;
const maxMemoizedDictionaryTextUnits = 512 * 1024;
const maxMemoizedDictionarySlots = 4096;

interface VectorLayout {
  readonly kind: "vector";
  readonly dimension: number;
  readonly readElement: (view: DataView, offset: number) => number;
}

interface DecfloatStruct {
  readonly kind: "decfloatStruct";
  readonly exponentFirst: boolean;
}

interface TimestampStruct {
  readonly kind: "timestampStruct";
  readonly count: number;
  readonly hasOffset: boolean;
  readonly scale: number | undefined;
}

export interface ArrowBatch {
  readonly numRows: number;
  readonly get: (row: number, column: number) => SnowflakeValue;
  /** Read one physical Arrow column into a fresh array in row order. */
  readonly getColumn?:
    | ((column: number) => readonly SnowflakeValue[])
    | undefined;
}

interface PhysicalArrowBatch extends ArrowBatch {
  readonly getColumn: (column: number) => readonly SnowflakeValue[];
}

export interface ArrowResult {
  readonly names: readonly string[];
  readonly batches: readonly PhysicalArrowBatch[];
  readonly numRows: number;
}

export type ArrowColumnReader = (row: number) => SnowflakeValue;

const columnReaders = new WeakMap<ArrowBatch, readonly ArrowColumnReader[]>();

/** Used only by the connector projector, which bounds the row range first. */
export const arrowColumnReaders = (batch: ArrowBatch) =>
  columnReaders.get(batch);

const timestampStruct = (
  meta: MetadataReader,
  type: FlatTable,
  children: { readonly count: number; readonly start: number },
  metadata: ReadonlyMap<string, string | null>
): TimestampStruct => {
  const logical = logicalType(metadata);
  check(
    isTimestamp(logical) && type.vtableSize === 4,
    "unsupported nested columns"
  );
  const hasOffset = logical === "TIMESTAMP_TZ";
  const { count, start } = children;
  check(
    count === 2 || (hasOffset && count === 3),
    "invalid timestamp struct field count"
  );
  const scale = fieldScale(metadata);
  check(
    !(hasOffset && count === 2) || scale !== undefined,
    "missing packed timestamp scale"
  );

  // Snowflake's Go driver specifies these children by ordinal. The two-field
  // TZ variant stores scaled ticks, whereas the wide variant stores whole
  // epoch seconds and a nanosecond remainder.
  for (let index = 0; index < count; index += 1) {
    const child = meta.table(meta.relativeOffset(start + index * 4));
    const childType = meta.reference(child, 3);
    const nullable = meta.scalar(child, 1, 1);
    check(
      meta.scalar(child, 2, 1) === integerType &&
        childType !== null &&
        meta.reference(child, 4) === null &&
        meta.vector(child, 5, 4).count === 0 &&
        (nullable === 0 || nullable === 1),
      "invalid timestamp struct child"
    );
    meta.string(child, 0);
    readMetadata(meta, child, 6);
    check(
      signedWidth(meta, meta.table(childType)) === (index === 0 ? 64 : 32),
      "invalid timestamp struct child width"
    );
  }

  return { count, hasOffset, kind: "timestampStruct", scale };
};

const decfloatStruct = (
  meta: MetadataReader,
  type: FlatTable,
  children: { readonly count: number; readonly start: number }
): DecfloatStruct => {
  check(
    children.count === 2 && type.vtableSize === 4,
    "invalid DECFLOAT struct"
  );
  let exponentIndex: number | undefined;
  let significandIndex: number | undefined;

  // Python locates these fields by name; Go reads exponent then significand.
  for (let index = 0; index < children.count; index += 1) {
    const child = meta.table(meta.relativeOffset(children.start + index * 4));
    const physicalType = meta.scalar(child, 2, 1);
    const childType = meta.reference(child, 3);
    const nullable = meta.scalar(child, 1, 1);
    check(
      childType !== null &&
        meta.reference(child, 4) === null &&
        meta.vector(child, 5, 4).count === 0 &&
        (nullable === 0 || nullable === 1),
      "invalid DECFLOAT struct child"
    );
    const name = meta.string(child, 0);
    const parameters = meta.table(childType);
    readMetadata(meta, child, 6);

    if (name === "exponent") {
      check(
        exponentIndex === undefined &&
          physicalType === integerType &&
          signedWidth(meta, parameters) === 16,
        "invalid DECFLOAT exponent field"
      );
      exponentIndex = index;
    } else {
      check(
        name === "significand" &&
          significandIndex === undefined &&
          physicalType === binaryType &&
          parameters.vtableSize === 4,
        "invalid DECFLOAT significand field"
      );
      significandIndex = index;
    }
  }

  check(
    exponentIndex !== undefined && significandIndex !== undefined,
    "missing DECFLOAT struct child"
  );

  return { exponentFirst: exponentIndex === 0, kind: "decfloatStruct" };
};

const readStructLayout = (
  meta: MetadataReader,
  type: FlatTable,
  children: { readonly count: number; readonly start: number },
  metadata: ReadonlyMap<string, string | null>
) =>
  logicalType(metadata) === "DECFLOAT"
    ? decfloatStruct(meta, type, children)
    : timestampStruct(meta, type, children, metadata);

const readVectorInt = (view: DataView, offset: number) =>
  view.getInt32(offset, true);

const readVectorFloat = (view: DataView, offset: number) =>
  view.getFloat32(offset, true);

const checkVectorElement = (
  expected: SnowflakeField | undefined,
  elementType: "INT" | "FLOAT"
) =>
  check(
    (expected?.vectorElementType ?? elementType) === elementType,
    "connector and Arrow VECTOR element type mismatch"
  );

const readVectorLayout = (
  meta: MetadataReader,
  type: FlatTable,
  children: { readonly count: number; readonly start: number },
  metadata: ReadonlyMap<string, string | null>,
  expected: SnowflakeField | undefined
): VectorLayout => {
  check(logicalType(metadata) === "VECTOR", "unsupported nested columns");
  const dimension = meta.scalar(type, 0, 4);
  check(
    dimension >= 1 && dimension <= maxVectorDimension,
    "invalid VECTOR dimension"
  );
  check(
    (expected?.vectorDimension ?? dimension) === dimension,
    "connector and Arrow VECTOR dimension mismatch"
  );
  check(children.count === 1, "invalid VECTOR child count");
  const child = meta.table(meta.relativeOffset(children.start));
  const childType = meta.reference(child, 3);
  const nullable = meta.scalar(child, 1, 1);
  check(
    childType !== null &&
      meta.reference(child, 4) === null &&
      meta.vector(child, 5, 4).count === 0 &&
      (nullable === 0 || nullable === 1),
    "invalid VECTOR child"
  );
  meta.string(child, 0);
  readMetadata(meta, child, 6);
  const parameters = meta.table(childType);
  const physicalType = meta.scalar(child, 2, 1);

  switch (physicalType) {
    case integerType: {
      check(
        signedWidth(meta, parameters) === 32,
        "expected VECTOR INT32 elements"
      );
      checkVectorElement(expected, "INT");

      return { dimension, kind: "vector", readElement: readVectorInt };
    }

    case floatType: {
      check(
        meta.scalar(parameters, 0, 2) === 1,
        "expected VECTOR FLOAT32 elements"
      );
      checkVectorElement(expected, "FLOAT");

      return { dimension, kind: "vector", readElement: readVectorFloat };
    }

    default: {
      throw new Error("Invalid or unsupported Arrow IPC: VECTOR element type");
    }
  }
};

const readLayout = (
  physicalType: number,
  meta: MetadataReader,
  type: FlatTable,
  children: { readonly count: number; readonly start: number },
  metadata: ReadonlyMap<string, string | null>,
  expected: SnowflakeField | undefined
) => {
  switch (physicalType) {
    case structType: {
      return readStructLayout(meta, type, children, metadata);
    }

    case fixedSizeListType: {
      return readVectorLayout(meta, type, children, metadata, expected);
    }

    default: {
      check(children.count === 0, "unsupported nested columns");

      return arrowLayout(physicalType, meta, type, metadata);
    }
  }
};

const readSchema = (
  meta: MetadataReader,
  header: FlatTable,
  expectedColumns: readonly SnowflakeColumn[] | undefined,
  dictionaryDefinitions: Map<bigint, DictionaryDefinition>
) => {
  check(meta.scalar(header, 0, 2) === 0, "big-endian schema");
  const features = meta.vector(header, 3, 8);
  check(
    features.count === 0 ||
      (features.count === 1 &&
        meta.view.getBigInt64(features.start, true) === 1n),
    "schema features"
  );
  readMetadata(meta, header, 2);

  const { count, start } = meta.vector(header, 1, 4);
  check(count > 0 && count <= maxColumns, "column limit");
  check(
    expectedColumns === undefined || expectedColumns.length === count,
    "connector and Arrow column count mismatch"
  );

  let fieldBudget = maxPhysicalFields;

  const consumeField = (depth: number) => {
    fieldBudget -= 1;
    check(
      fieldBudget >= 0 && depth <= maxNestedDepth,
      "nested Arrow schema limit"
    );
  };

  const readMapEntries = (childStart: number, depth: number) => {
    consumeField(depth + 1);
    const entries = meta.table(meta.relativeOffset(childStart));
    meta.string(entries, 0);
    const entriesType = meta.reference(entries, 3);
    const entriesFields = meta.vector(entries, 5, 4);
    check(
      meta.reference(entries, 4) === null &&
        meta.scalar(entries, 1, 1) === 0 &&
        meta.scalar(entries, 2, 1) === structType &&
        entriesType !== null &&
        meta.table(entriesType).vtableSize === 4 &&
        entriesFields.count === 2,
      "invalid Arrow Map entries"
    );
    readMetadata(meta, entries, 6);

    return entriesFields.start;
  };

  const readField = (
    field: FlatTable,
    expected: SnowflakeField | undefined,
    depth: number,
    role: "column" | "objectField" | "element" | "mapKey"
  ): ArrowField => {
    consumeField(depth);
    const dictionaryOffset = meta.reference(field, 4);
    const children = meta.vector(field, 5, 4);
    const typeRef = meta.reference(field, 3);
    check(typeRef !== null, "missing physical type");

    const type = meta.table(typeRef);
    const nullable = meta.scalar(field, 1, 1);
    check(nullable === 0 || nullable === 1, "invalid column nullability");

    const name = meta.string(field, 0);
    const metadata = readMetadata(meta, field, 6);
    const physicalType = meta.scalar(field, 2, 1);

    if (expected !== undefined) {
      const label = expected.name;
      check(
        role === "element" ||
          role === "mapKey" ||
          Predicate.isNullish(label) ||
          label === name,
        "connector and Arrow column name mismatch"
      );
      reconcileColumn(metadata, expected);
    }

    if (role === "mapKey") {
      check(nullable === 0, "nullable MAP key field");
      checkArrowMapKey(physicalType, meta, type, metadata);
    }

    const resultField = (layout: ArrowField["layout"]): ArrowField => {
      const allowsNull =
        nullable === 1 && (depth === 0 || expected?.nullable !== false);

      if (dictionaryOffset === null) {
        return { layout, name, nullable: allowsNull };
      }

      const index = dictionaryIndex(meta, meta.table(dictionaryOffset));
      const valueTypeKey = dictionaryValueTypeKey(meta, field, expected);
      const definition = dictionaryDefinitions.get(index.id);

      if (definition === undefined) {
        dictionaryDefinitions.set(index.id, {
          field: { layout, name, nullable: true },
          valueTypeKey,
        });
      } else {
        check(
          definition.valueTypeKey === valueTypeKey,
          "inconsistent dictionary value layout"
        );
      }

      return {
        layout: {
          ...index,
          kind: "dictionary",
          requireValue: depth > 0 && expected?.nullable === false,
        },
        name,
        nullable: allowsNull,
      };
    };

    const logical = logicalType(metadata);
    const manifest = expected?.fields;

    if (physicalType === listType) {
      check(logical === "ARRAY", "unsupported native ARRAY metadata");
      check(
        type.vtableSize === 4 && children.count === 1,
        "invalid Arrow List"
      );
      check(
        manifest === undefined || manifest.length === 1,
        "connector and Arrow ARRAY schema mismatch"
      );
      const element = meta.table(meta.relativeOffset(children.start));

      return resultField({
        child: readField(element, manifest?.[0], depth + 1, "element"),
        kind: "list",
      });
    }

    if (physicalType === structType && logical === "OBJECT") {
      check(type.vtableSize === 4, "invalid Arrow Struct");
      check(
        manifest === undefined || manifest.length === children.count,
        "connector and Arrow OBJECT schema mismatch"
      );
      check(children.count <= fieldBudget, "nested Arrow schema limit");

      const fields = Array.from({ length: children.count }, (_, index) =>
        readField(
          meta.table(meta.relativeOffset(children.start + index * 4)),
          manifest?.[index],
          depth + 1,
          "objectField"
        )
      );

      check(
        new Set(fields.map((child) => child.name)).size === fields.length,
        "duplicate OBJECT field names"
      );

      return resultField({ fields, kind: "object" });
    }

    if (physicalType === mapType) {
      check(logical === "MAP", "unsupported native MAP metadata");
      check(
        meta.scalar(type, 0, 1) <= 1 && children.count === 1,
        "invalid Arrow Map"
      );
      check(
        manifest === undefined || manifest.length === 2,
        "connector and Arrow MAP schema mismatch"
      );

      const entriesStart = readMapEntries(children.start, depth);
      const key = meta.table(meta.relativeOffset(entriesStart));
      const value = meta.table(meta.relativeOffset(entriesStart + 4));

      return resultField({
        key: readField(key, manifest?.[0], depth + 2, "mapKey"),
        kind: "map",
        value: readField(value, manifest?.[1], depth + 2, "element"),
      });
    }

    return resultField(
      readLayout(physicalType, meta, type, children, metadata, expected)
    );
  };

  return Array.from({ length: count }, (_, index) => {
    const expected = expectedColumns?.[index];
    check(
      expectedColumns === undefined || expected !== undefined,
      "connector and Arrow column name mismatch"
    );

    return readField(
      meta.table(meta.relativeOffset(start + index * 4)),
      expected,
      0,
      "column"
    );
  });
};

const fieldBufferCount = (layout: ArrowField["layout"]) => {
  if (layout.kind === "object") {
    return 1;
  }

  if (layout.kind === "list" || layout.kind === "map") {
    return 2;
  }

  if (layout.kind === "null") {
    return 0;
  }

  if (layout.kind === "timestampStruct") {
    return 1 + layout.count * 2;
  }

  if (layout.kind === "decfloatStruct") {
    return 6;
  }

  return layout.kind === "variable" || layout.kind === "vector" ? 3 : 2;
};

const fieldChildCount = (layout: ArrowField["layout"]) => {
  switch (layout.kind) {
    case "timestampStruct": {
      return layout.count;
    }

    case "decfloatStruct": {
      return 2;
    }

    case "vector": {
      return 1;
    }

    default: {
      return 0;
    }
  }
};

interface LayoutCounts {
  buffers: number;
  nodes: number;
}

const layoutCounts = (layout: ArrowField["layout"]): LayoutCounts => {
  const own = fieldBufferCount(layout);

  switch (layout.kind) {
    case "list": {
      const child = layoutCounts(layout.child.layout);

      return { buffers: own + child.buffers, nodes: 1 + child.nodes };
    }

    case "object": {
      const sum = { buffers: own, nodes: 1 };

      for (const field of layout.fields) {
        const child = layoutCounts(field.layout);
        sum.buffers += child.buffers;
        sum.nodes += child.nodes;
      }

      return sum;
    }

    case "map": {
      const key = layoutCounts(layout.key.layout);
      const value = layoutCounts(layout.value.layout);

      return {
        buffers: own + 1 + key.buffers + value.buffers,
        nodes: 2 + key.nodes + value.nodes,
      };
    }

    default: {
      return { buffers: own, nodes: 1 + fieldChildCount(layout) };
    }
  }
};

const readBuffers = (
  meta: MetadataReader,
  header: FlatTable,
  body: Uint8Array,
  count: number
) => {
  const views: Uint8Array[] = [];
  visitBuffers(
    meta,
    header,
    body.length,
    (offset, length) => {
      views.push(body.subarray(offset, offset + length));
    },
    count
  );

  return views;
};

const bitIsSet = (bits: Uint8Array, index: number) =>
  // oxlint-disable-next-line eslint/no-bitwise -- Arrow bools and validity use packed bits.
  ((bits[index >>> 3] ?? 0) & (1 << (index & 7))) !== 0;

const byteBitCounts = new Uint8Array(256);

for (let byte = 1; byte < byteBitCounts.length; byte += 1) {
  byteBitCounts[byte] = (byteBitCounts[Math.floor(byte / 2)] ?? 0) + (byte % 2);
}

const validateValidity = (
  validity: Uint8Array,
  rows: number,
  nulls: number
) => {
  if (validity.length === 0 && nulls === 0) {
    return;
  }

  check(validity.length >= Math.ceil(rows / 8), "truncated validity bitmap");

  const completeBytes = Math.floor(rows / 8);
  let valid = 0;

  for (let byte = 0; byte < completeBytes; byte += 1) {
    valid += byteBitCounts[validity[byte] ?? 0] ?? 0;
  }

  // The remainder of the last byte is padding, not part of the bitmap count.
  for (let row = completeBytes * 8; row < rows; row += 1) {
    valid += Number(bitIsSet(validity, row));
  }

  check(rows - valid === nulls, "null count does not match validity bitmap");
};

const allBitsSet = (bits: Uint8Array, from: number, to: number) => {
  let index = from;

  // Check only the requested bits at both edges of an unaligned vector.
  for (; index < to && index % 8 !== 0; index += 1) {
    if (!bitIsSet(bits, index)) {
      return false;
    }
  }

  const completeEnd = to - (to % 8);

  for (; index < completeEnd; index += 8) {
    if (bits[index / 8] !== 255) {
      return false;
    }
  }

  for (; index < to; index += 1) {
    if (!bitIsSet(bits, index)) {
      return false;
    }
  }

  return true;
};

// Byte and JS string offsets coincide throughout an ASCII span. Limit how much
// decoded text a returned substring can retain.
const textReadAheadBytes = 16 * 1024;
const textReadAheadRows = 128;

const asciiPrefixEnd = (values: Uint8Array, from: number, to: number) => {
  for (let index = from; index < to; index += 1) {
    if ((values[index] ?? 255) >= 128) {
      return index;
    }
  }

  return to;
};

const asciiRowEnd = (
  offsets: DataView,
  firstEnd: number,
  limit: number,
  prefixEnd: number
) => {
  let end = firstEnd;

  while (end < limit && offsets.getInt32((end + 1) * 4, true) <= prefixEnd) {
    end += 1;
  }

  return end;
};

const readText = (
  offsets: DataView,
  values: Uint8Array,
  rows: number
): ArrowColumnReader => {
  let nextSequentialRow = -1;
  let first = 0;
  let end = 0;
  let base = 0;
  let text: string | undefined;
  let unicodeFirst = false;

  return (row) => {
    const from = offsets.getInt32(row * 4, true);
    const to = offsets.getInt32(row * 4 + 4, true);

    if (row < first || row >= end) {
      first = row;
      end = row + 1;
      text = undefined;

      // Empty spans, including skipped NULLs, can continue a sequential scan.
      const sequential =
        row === nextSequentialRow ||
        (nextSequentialRow >= 0 &&
          row > nextSequentialRow &&
          offsets.getInt32(nextSequentialRow * 4, true) === from);

      if (sequential) {
        end = Math.min(rows, row + textReadAheadRows);
        const spanEnd = offsets.getInt32(end * 4, true);

        if (spanEnd - from <= textReadAheadBytes) {
          const prefixEnd = asciiPrefixEnd(values, from, spanEnd);

          if (prefixEnd >= to) {
            // Keep only complete ASCII cells. Decode the next Unicode cell
            // on demand so invalid UTF-8 still fails at its own row.
            end =
              prefixEnd === spanEnd
                ? end
                : asciiRowEnd(offsets, row + 1, end, prefixEnd);
            base = from;
            text = decodeUtf8(
              values.subarray(
                from,
                prefixEnd === spanEnd
                  ? spanEnd
                  : offsets.getInt32(end * 4, true)
              )
            );
            unicodeFirst = false;
          } else if (!unicodeFirst) {
            // Retry after one Unicode cell. If the next scan also starts
            // with Unicode, read cells individually for the whole window.
            unicodeFirst = true;
            end = row + 1;
          }
        }
      } else {
        unicodeFirst = false;
      }
    }

    nextSequentialRow = row + 1;

    return text === undefined
      ? decodeUtf8(values.subarray(from, to))
      : text.slice(from - base, to - base);
  };
};

const checkedOffsets = (
  offsets: Uint8Array,
  valueCount: number,
  rows: number
) => {
  check(offsets.length >= (rows + 1) * 4, "truncated variable-width offsets");

  const offsetView = new DataView(
    offsets.buffer,
    offsets.byteOffset,
    offsets.byteLength
  );

  let previous = offsetView.getInt32(0, true);
  check(
    previous >= 0 && previous <= valueCount,
    "invalid initial variable-width offset"
  );

  for (let row = 1; row <= rows; row += 1) {
    const offset = offsetView.getInt32(row * 4, true);
    check(
      offset >= previous && offset <= valueCount,
      "invalid variable-width offsets"
    );
    previous = offset;
  }

  return offsetView;
};

const readVariable = (
  layout: Extract<ArrowLayout, { kind: "variable" }>,
  offsets: Uint8Array,
  values: Uint8Array,
  rows: number,
  binaryMode: ArrowBinaryMode,
  standaloneText: boolean
): ArrowColumnReader => {
  const offsetView = checkedOffsets(offsets, values.length, rows);

  if (layout.encoding === "utf-8") {
    if (standaloneText) {
      return (row) => {
        const index = row * 4;

        return decodeUtf8(
          values.subarray(
            offsetView.getInt32(index, true),
            offsetView.getInt32(index + 4, true)
          )
        );
      };
    }

    return readText(offsetView, values, rows);
  }

  // A plain view keeps the source offset and ensures slice copies Buffer input.
  const bytes = new Uint8Array(
    values.buffer,
    values.byteOffset,
    values.byteLength
  );

  return (row) => {
    const offset = row * 4;
    const from = offsetView.getInt32(offset, true);
    const to = offsetView.getInt32(offset + 4, true);

    return binaryMode === "view"
      ? bytes.subarray(from, to)
      : bytes.slice(from, to);
  };
};

const readValues = (
  layout: Exclude<ArrowLayout, { kind: "null" }>,
  data: Uint8Array,
  variableData: Uint8Array | undefined,
  rows: number,
  binaryMode: ArrowBinaryMode,
  standaloneText: boolean
): ArrowColumnReader => {
  switch (layout.kind) {
    case "variable": {
      check(variableData !== undefined, "missing variable-width data");

      return readVariable(
        layout,
        data,
        variableData,
        rows,
        binaryMode,
        standaloneText
      );
    }

    case "boolean": {
      check(data.length >= Math.ceil(rows / 8), "truncated boolean bitmap");

      return (row) => bitIsSet(data, row);
    }

    default: {
      check(data.length >= rows * layout.width, "truncated fixed-width data");
      const view = new DataView(data.buffer, data.byteOffset, data.byteLength);

      return (row) => layout.read(view, row);
    }
  }
};

const readColumn = (
  layout: ArrowLayout,
  buffers: readonly Uint8Array[],
  start: number,
  rows: number,
  nulls: number,
  binaryMode: ArrowBinaryMode,
  standaloneText: boolean
): ArrowColumnReader => {
  if (layout.kind === "null") {
    check(nulls === rows, "invalid Null field count");

    return () => null;
  }

  const validity = buffers[start];
  const data = buffers[start + 1];
  check(validity !== undefined && data !== undefined, "missing column buffers");
  validateValidity(validity, rows, nulls);

  const read = readValues(
    layout,
    data,
    buffers[start + 2],
    rows,
    binaryMode,
    standaloneText
  );

  return nulls === 0
    ? read
    : (row) => (bitIsSet(validity, row) ? read(row) : null);
};

const readTimestampStruct = (
  layout: TimestampStruct,
  buffers: readonly Uint8Array[],
  start: number,
  rows: number,
  nulls: number,
  childNulls: readonly number[]
): ArrowColumnReader => {
  const validity = buffers[start];
  check(validity !== undefined, "missing timestamp struct validity");
  validateValidity(validity, rows, nulls);

  const children = childNulls.map((missing, index) => {
    const bitmap = buffers[start + 1 + index * 2];
    const data = buffers[start + 2 + index * 2];
    const width = index === 0 ? 8 : 4;
    check(
      bitmap !== undefined && data !== undefined && data.length >= rows * width,
      "truncated timestamp struct child"
    );
    validateValidity(bitmap, rows, missing);

    if (missing > 0) {
      for (let row = 0; row < rows; row += 1) {
        check(
          bitIsSet(bitmap, row) || (nulls > 0 && !bitIsSet(validity, row)),
          "NULL timestamp child in valid row"
        );
      }
    }

    return new DataView(data.buffer, data.byteOffset, data.byteLength);
  });

  const [epoch, second, third] = children;
  check(
    epoch !== undefined && second !== undefined,
    "missing timestamp struct child"
  );
  const packed = layout.hasOffset && third === undefined;
  const factor = tickSize(layout.scale ?? 9);

  return (row) => {
    if (nulls > 0 && !bitIsSet(validity, row)) {
      return null;
    }

    const whole = epoch.getBigInt64(row * 8, true);
    const part = second.getInt32(row * 4, true);

    if (packed) {
      return formatTimestamp(whole * factor, part);
    }

    const nanos = timestampNanos(whole, part);
    check(nanos % factor === 0n, "timestamp exceeds declared scale");

    return formatTimestamp(nanos, third?.getInt32(row * 4, true));
  };
};

const readDecfloatStruct = (
  layout: DecfloatStruct,
  buffers: readonly Uint8Array[],
  start: number,
  rows: number,
  nulls: number,
  firstNulls: number,
  secondNulls: number
): ArrowColumnReader => {
  const validity = buffers[start];
  const exponent = start + (layout.exponentFirst ? 1 : 4);
  const significand = start + (layout.exponentFirst ? 3 : 1);
  const exponentValidity = buffers[exponent];
  const exponentData = buffers[exponent + 1];
  const significandValidity = buffers[significand];
  const significandOffsets = buffers[significand + 1];
  const significandData = buffers[significand + 2];
  check(
    validity !== undefined &&
      exponentValidity !== undefined &&
      exponentData !== undefined &&
      exponentData.length >= rows * 2 &&
      significandValidity !== undefined &&
      significandOffsets !== undefined &&
      significandData !== undefined,
    "truncated DECFLOAT struct buffers"
  );
  validateValidity(validity, rows, nulls);
  const exponentNulls = layout.exponentFirst ? firstNulls : secondNulls;
  const significandNulls = layout.exponentFirst ? secondNulls : firstNulls;
  validateValidity(exponentValidity, rows, exponentNulls);
  validateValidity(significandValidity, rows, significandNulls);

  if (exponentNulls > 0 || significandNulls > 0) {
    for (let row = 0; row < rows; row += 1) {
      check(
        (nulls > 0 && !bitIsSet(validity, row)) ||
          ((exponentNulls === 0 || bitIsSet(exponentValidity, row)) &&
            (significandNulls === 0 || bitIsSet(significandValidity, row))),
        "NULL DECFLOAT child in valid row"
      );
    }
  }

  const exponents = new DataView(
    exponentData.buffer,
    exponentData.byteOffset,
    exponentData.byteLength
  );

  const offsets = checkedOffsets(
    significandOffsets,
    significandData.length,
    rows
  );

  return (row) => {
    if (nulls > 0 && !bitIsSet(validity, row)) {
      return null;
    }

    const offset = row * 4;
    const from = offsets.getInt32(offset, true);
    const to = offsets.getInt32(offset + 4, true);

    return decodeArrowDecfloat(
      exponents.getInt16(row * 2, true),
      significandData.subarray(from, to)
    );
  };
};

const readVector = (
  { dimension, readElement }: VectorLayout,
  buffers: readonly Uint8Array[],
  start: number,
  rows: number,
  nulls: number,
  childNulls: number
): ArrowColumnReader => {
  const validity = buffers[start];
  const childValidity = buffers[start + 1];
  const data = buffers[start + 2];
  const childRows = rows * dimension;
  check(
    validity !== undefined &&
      childValidity !== undefined &&
      data !== undefined &&
      data.length >= childRows * 4,
    "truncated VECTOR buffers"
  );
  validateValidity(validity, rows, nulls);
  validateValidity(childValidity, childRows, childNulls);

  if (childNulls > 0) {
    check(nulls > 0, "NULL VECTOR element in valid row");

    for (let row = 0; row < rows; row += 1) {
      if (!bitIsSet(validity, row)) {
        continue;
      }

      check(
        allBitsSet(childValidity, row * dimension, (row + 1) * dimension),
        "NULL VECTOR element in valid row"
      );
    }
  }

  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);

  return (row) => {
    if (nulls > 0 && !bitIsSet(validity, row)) {
      return null;
    }

    const values: number[] = [];
    const startByte = row * dimension * 4;

    for (let index = 0; index < dimension; index += 1) {
      values.push(readElement(view, startByte + index * 4));
    }

    return values;
  };
};

const readBatchColumns = (
  meta: MetadataReader,
  header: FlatTable,
  body: Uint8Array,
  fields: readonly ArrowField[],
  numRows: number,
  binaryMode: ArrowBinaryMode,
  dictionaries: ReadonlyMap<bigint, DictionaryValues>,
  standaloneText = false
): readonly ArrowColumnReader[] => {
  check(meta.reference(header, 3) === null, "compressed record batches");
  check(meta.vector(header, 4, 8).count === 0, "variadic record batch buffers");

  const nodes = meta.vector(header, 1, 16);

  const counts = { buffers: 0, nodes: 0 };

  for (const field of fields) {
    const count = layoutCounts(field.layout);
    counts.buffers += count.buffers;
    counts.nodes += count.nodes;
  }

  check(nodes.count === counts.nodes, "field node count does not match schema");

  const buffers = readBuffers(meta, header, body, counts.buffers);

  let start = 0;
  let fieldIndex = 0;

  const nextLength = (limit = maxRows) =>
    count64(meta.view, nodes.start + fieldIndex * 16, limit);

  const nextNullCount = (expectedRows: number) => {
    const length = nextLength(expectedRows);
    const node = nodes.start + fieldIndex * 16;
    fieldIndex += 1;
    check(length === expectedRows, "field node row count");

    return count64(meta.view, node + 8, expectedRows);
  };

  const readContainer = (
    layout: NativeLayout,
    rows: number,
    offset: number,
    readChild: (field: ArrowField, rows: number) => ArrowColumnReader
  ): ArrowColumnReader => {
    if (layout.kind === "object") {
      const children = layout.fields.map((field) => ({
        name: field.name,
        read: readChild(field, rows),
      }));

      return (row) => {
        const value: Record<string, SnowflakeValue> = {};

        for (const field of children) {
          const decoded = field.read(row);

          if (field.name === "__proto__") {
            Object.defineProperty(value, field.name, {
              configurable: true,
              enumerable: true,
              value: decoded,
              writable: true,
            });
          } else {
            value[field.name] = decoded;
          }
        }

        return value;
      };
    }

    const childRows = nextLength();
    const data = buffers[offset + 1];
    check(data !== undefined, "missing container offsets");
    const offsets = checkedOffsets(data, childRows, rows);

    if (layout.kind === "list") {
      const child = readChild(layout.child, childRows);

      return (row) => {
        const values: SnowflakeValue[] = [];
        const begin = offsets.getInt32(row * 4, true);
        const end = offsets.getInt32(row * 4 + 4, true);

        for (let index = begin; index < end; index += 1) {
          values.push(child(index));
        }

        return values;
      };
    }

    check(nextNullCount(childRows) === 0, "NULL in Arrow Map entries");
    const entriesValidity = buffers[start];
    start += 1;
    check(entriesValidity !== undefined, "missing Arrow Map entries validity");
    validateValidity(entriesValidity, childRows, 0);

    const key = readChild(layout.key, childRows);
    const value = readChild(layout.value, childRows);

    return (row) => {
      const map = new Map<string | bigint, SnowflakeValue>();
      const begin = offsets.getInt32(row * 4, true);
      const end = offsets.getInt32(row * 4 + 4, true);

      for (let index = begin; index < end; index += 1) {
        const decoded = key(index);
        check(
          Predicate.isString(decoded) || Predicate.isBigInt(decoded),
          "invalid MAP key"
        );
        check(!map.has(decoded), "duplicate MAP key");
        map.set(decoded, value(index));
      }

      return map;
    };
  };

  const rawField = (
    layout: ArrowField["layout"],
    offset: number,
    rows: number,
    nulls: number,
    readChild: (field: ArrowField, rows: number) => ArrowColumnReader
  ): ArrowColumnReader => {
    switch (layout.kind) {
      case "timestampStruct": {
        return readTimestampStruct(
          layout,
          buffers,
          offset,
          rows,
          nulls,
          Array.from({ length: layout.count }, () => nextNullCount(rows))
        );
      }

      case "decfloatStruct": {
        return readDecfloatStruct(
          layout,
          buffers,
          offset,
          rows,
          nulls,
          nextNullCount(rows),
          nextNullCount(rows)
        );
      }

      case "vector": {
        return readVector(
          layout,
          buffers,
          offset,
          rows,
          nulls,
          nextNullCount(rows * layout.dimension)
        );
      }

      case "dictionary": {
        const validity = buffers[offset];
        const data = buffers[offset + 1];
        check(
          validity !== undefined && data !== undefined,
          "missing dictionary buffers"
        );
        validateValidity(validity, rows, nulls);
        const indices = readIndexArray(layout, data, rows);

        if (rows === nulls) {
          return () => null;
        }

        const dictionary = dictionaries.get(layout.id);
        check(
          dictionary !== undefined,
          "missing dictionary for nonnull indices"
        );
        const read = dictionary.snapshot();

        return nulls === 0
          ? (row) => read(indices(row))
          : (row) => (bitIsSet(validity, row) ? read(indices(row)) : null);
      }

      case "object":
      case "list":
      case "map": {
        const validity = buffers[offset];
        check(validity !== undefined, "missing container validity");
        validateValidity(validity, rows, nulls);

        const read = readContainer(layout, rows, offset, readChild);

        return nulls === 0
          ? read
          : (row) => (bitIsSet(validity, row) ? read(row) : null);
      }

      default: {
        return readColumn(
          layout,
          buffers,
          offset,
          rows,
          nulls,
          binaryMode,
          standaloneText
        );
      }
    }
  };

  const readField = (
    { layout, nullable }: ArrowField,
    rows: number,
    nested: boolean
  ): ArrowColumnReader => {
    const nulls = nextNullCount(rows);
    check(nested || nullable || nulls === 0, "NULL in nonnullable column");

    const offset = start;
    start += fieldBufferCount(layout);

    const read = rawField(layout, offset, rows, nulls, (field, childRows) =>
      readField(field, childRows, true)
    );

    if (layout.kind === "dictionary") {
      const requiredIndex = !nullable && nulls > 0;

      if (!requiredIndex && !layout.requireValue) {
        return read;
      }

      const validity = buffers[offset];
      check(validity !== undefined, "missing dictionary validity");

      return (row) => {
        check(
          !requiredIndex || bitIsSet(validity, row),
          "NULL dictionary index in nonnullable child"
        );
        const value = read(row);
        check(
          !layout.requireValue || value !== null,
          "NULL dictionary value in nonnullable child"
        );

        return value;
      };
    }

    if (nullable || nulls === 0) {
      return read;
    }

    // Struct/List parents can mask child null placeholders, including for
    // nonnullable fields. Only enforce child nullability when it is visible.
    return (row) => {
      const value = read(row);
      check(value !== null, "NULL in nonnullable child");

      return value;
    };
  };

  const columns = fields.map((field) => readField(field, numRows, false));
  check(
    fieldIndex === counts.nodes && start === counts.buffers,
    "unused field nodes or buffers"
  );

  return columns;
};

export const validIndex = (index: number, length: number) =>
  Number.isInteger(index) && index >= 0 && index < length;

const arrowBatch = (
  columns: readonly ArrowColumnReader[],
  numRows: number
): PhysicalArrowBatch => {
  const batch: PhysicalArrowBatch = {
    get(row, column) {
      const read = validIndex(column, columns.length)
        ? columns[column]
        : undefined;

      if (!validIndex(row, numRows) || read === undefined) {
        throw new RangeError("Arrow cell index out of range");
      }

      return read(row);
    },
    getColumn(column) {
      const read = validIndex(column, columns.length)
        ? columns[column]
        : undefined;

      if (read === undefined) {
        throw new RangeError("Arrow column index out of range");
      }

      // oxlint-disable-next-line unicorn/no-new-array -- Reserve the known row count; every slot is filled below.
      const values = new Array<SnowflakeValue>(numRows);

      for (let row = 0; row < numRows; row += 1) {
        values[row] = read(row);
      }

      return values;
    },
    numRows,
  };

  columnReaders.set(batch, columns);

  return batch;
};

/**
 * Decode a little-endian V5 Arrow IPC stream. Each connector chunk carries its
 * own schema. A declared row count is required to accept implicit stream EOF.
 * Keep the input unchanged while returned batches are in use. Structural
 * validation is eager. Cell access decodes UTF-8, exact numbers, and temporal
 * strings and reads native VECTOR cells as number arrays. Binary cells copy by
 * default. Binary views share the input backing buffer and must stay read-only.
 * Snowflake timestamp and DECFLOAT structs are supported.
 * Native intervals return decimal strings of whole months or nanoseconds.
 * Native structured ARRAY, OBJECT, and MAP use List, Struct, and Map.
 * UTF-8 representations of these values retain their wire text.
 * Arrow files, compressed batches, and other nested types are
 * unsupported.
 */
export const readSnowflakeArrow = (
  bytes: Uint8Array,
  expectedColumns?: readonly SnowflakeColumn[],
  expectedRows?: number,
  binaryMode: ArrowBinaryMode = "copy"
): ArrowResult => {
  const batches: PhysicalArrowBatch[] = [];
  const definitions = new Map<bigint, DictionaryDefinition>();
  const dictionaries = new Map<bigint, DictionaryValues>();
  let remainingMemoSlots = maxMemoizedDictionarySlots;
  let remainingMemoUnits = maxMemoizedDictionaryTextUnits;
  let fields: readonly ArrowField[] = [];

  const memoizeText = (
    read: ArrowColumnReader,
    rows: number
  ): ArrowColumnReader => {
    remainingMemoSlots -= rows;
    let cached: (string | null | undefined)[] | undefined;

    return (index) => {
      const hit = cached?.[index];

      if (hit !== undefined) {
        return hit;
      }

      const value = read(index);

      if (value !== null && !Predicate.isString(value)) {
        return value;
      }

      const units = value?.length ?? 0;

      if (
        units <= maxMemoizedDictionaryTextLength &&
        units <= remainingMemoUnits
      ) {
        // oxlint-disable-next-line unicorn/no-new-array -- Address cached values by physical dictionary index.
        cached ??= new Array<string | null | undefined>(rows);
        cached[index] = value;
        remainingMemoUnits -= units;
      }

      return value;
    };
  };

  const numRows = scanArrowIpc(bytes, expectedRows, {
    dictionary(meta, header, body) {
      const id = dictionaryId(meta, header);
      const definition = definitions.get(id);
      const data = meta.reference(header, 1);
      const delta = meta.scalar(header, 2, 1);
      check(
        definition !== undefined && data !== null && delta <= 1,
        "invalid dictionary batch"
      );

      const values =
        delta === 1 ? dictionaries.get(id) : new DictionaryValues();

      check(values !== undefined, "dictionary delta before initial dictionary");
      const record = meta.table(data);
      const rows = recordRows(meta, record);
      const { layout } = definition.field;

      // Keep retained strings independent from the larger ASCII read-ahead
      // windows. Charge only the UTF-16 units of each decoded label.
      const memoize =
        layout.kind === "variable" &&
        layout.encoding === "utf-8" &&
        rows > 0 &&
        rows <= maxMemoizedDictionaryRows &&
        rows <= remainingMemoSlots;

      const [read] = readBatchColumns(
        meta,
        record,
        body,
        [definition.field],
        rows,
        binaryMode,
        dictionaries,
        memoize
      );

      check(read !== undefined, "missing dictionary values");
      values.append(rows, memoize ? memoizeText(read, rows) : read);
      dictionaries.set(id, values);
    },
    record(meta, header, body, rows) {
      batches.push(
        arrowBatch(
          readBatchColumns(
            meta,
            header,
            body,
            fields,
            rows,
            binaryMode,
            dictionaries
          ),
          rows
        )
      );
    },
    schema(meta, header) {
      fields = readSchema(meta, header, expectedColumns, definitions);
    },
  });

  return { batches, names: fields.map(({ name }) => name), numRows };
};
