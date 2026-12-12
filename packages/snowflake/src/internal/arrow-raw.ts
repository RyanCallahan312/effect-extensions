import { check, count64 } from "./arrow-flatbuffer.ts";
import type { FlatTable, MetadataReader } from "./arrow-flatbuffer.ts";
import {
  dictionaryId,
  fieldNode,
  maxNestedDepth,
  maxPhysicalFields,
  recordNodes,
  scanArrowIpc,
  schemaField,
  visitBuffers,
} from "./arrow-ipc.ts";

const maxRawColumns = 1024;

interface RecordLayout {
  readonly buffers: number | undefined;
  readonly nodes: number;
  readonly roots: ReadonlySet<number>;
  readonly references: ReadonlyMap<number, bigint>;
}

// Arrow Schema.fbs physical types. Children contribute their own buffers.
// Leave unions (version-specific), variadic views and unknown layouts opaque.
const ownBuffers = (type: number) => {
  switch (type) {
    // Null and RunEndEncoded
    case 1:
    case 22: {
      return 0;
    }

    // Struct and FixedSizeList
    case 13:
    case 16: {
      return 1;
    }

    // Binary, Utf8, ListView and large variants
    case 4:
    case 5:
    case 19:
    case 20:
    case 25:
    case 26: {
      return 3;
    }

    default: {
      // Other fixed-width scalars and offset-based lists/maps.
      return type >= 2 && type <= 21 && type !== 14 ? 2 : undefined;
    }
  }
};

const addBuffers = (parent: number | undefined, child: number | undefined) =>
  parent === undefined || child === undefined ? undefined : parent + child;

const inspectSchema = (
  meta: MetadataReader,
  header: FlatTable,
  columns: readonly { readonly name: string }[]
) => {
  const endian = meta.scalar(header, 0, 2);
  check(endian === 0 || endian === 1, "invalid schema endianness");
  meta.vector(header, 2, 4);
  meta.vector(header, 3, 8);

  const { count, start } = meta.vector(header, 1, 4);
  check(
    count <= maxRawColumns && count === columns.length,
    "connector and Arrow column count mismatch"
  );
  const dictionaries = new Map<bigint, RecordLayout>();
  const references = new Map<number, bigint>();
  const roots = new Set<number>();
  let visited = 0;

  const inspectField = (
    field: FlatTable,
    depth: number,
    indexOffset: number,
    parentReferences: Map<number, bigint>
  ): Pick<RecordLayout, "nodes" | "buffers"> => {
    visited += 1;
    check(
      depth <= maxNestedDepth && visited <= maxPhysicalFields,
      "schema nesting or field limit"
    );

    const { children, dictionaryOffset, physicalType } = schemaField(
      meta,
      field
    );

    meta.vector(field, 6, 4);

    const childReferences =
      dictionaryOffset === null ? parentReferences : new Map<number, bigint>();

    const childOffset = dictionaryOffset === null ? indexOffset : 0;
    let nodes = 1;
    let buffers = ownBuffers(physicalType);

    for (let index = 0; index < children.count; index += 1) {
      const child = meta.table(meta.relativeOffset(children.start + index * 4));

      const layout = inspectField(
        child,
        depth + 1,
        childOffset + nodes,
        childReferences
      );

      nodes += layout.nodes;
      buffers = addBuffers(buffers, layout.buffers);
    }

    if (dictionaryOffset === null) {
      return { buffers, nodes };
    }

    const dictionary = meta.table(dictionaryOffset);
    const id = dictionaryId(meta, dictionary);
    const previous = dictionaries.get(id);
    check(
      previous === undefined ||
        (previous.nodes === nodes &&
          previous.buffers === buffers &&
          previous.references.size === childReferences.size &&
          [...childReferences].every(
            ([index, childId]) => previous.references.get(index) === childId
          )),
      "inconsistent dictionary layout"
    );
    parentReferences.set(indexOffset, id);
    dictionaries.set(id, {
      buffers,
      nodes,
      references: childReferences,
      roots: new Set([0]),
    });

    // Record batches carry just the index vector. Dictionary values and
    // their child nodes instead belong to the DictionaryBatch message.
    return { buffers: 2, nodes: 1 };
  };

  let nodes = 0;
  let buffers: number | undefined = 0;

  for (let index = 0; index < count; index += 1) {
    const field = meta.table(meta.relativeOffset(start + index * 4));
    check(
      meta.string(field, 0) === columns[index]?.name,
      "connector and Arrow column name mismatch"
    );
    roots.add(nodes);
    const layout = inspectField(field, 1, nodes, references);
    nodes += layout.nodes;
    buffers = addBuffers(buffers, layout.buffers);
  }

  return { dictionaries, layout: { buffers, nodes, references, roots } };
};

const inspectRecord = (
  meta: MetadataReader,
  header: FlatTable,
  body: Uint8Array,
  rows: number,
  layout: RecordLayout,
  available: ReadonlySet<bigint>
) => {
  const nodes = recordNodes(meta, header, layout.nodes);

  for (let index = 0; index < layout.nodes; index += 1) {
    const { length, nulls } = fieldNode(
      meta.view,
      nodes + index * 16,
      layout.roots.has(index) ? rows : undefined
    );

    const dictionary = layout.references.get(index);
    // Completely null index arrays may precede their dictionary definition.
    check(
      dictionary === undefined || available.has(dictionary) || length === nulls,
      "missing dictionary for nonnull indices"
    );
  }

  const compression = meta.reference(header, 3);

  if (compression !== null) {
    meta.table(compression);
  }

  const variadic = meta.vector(header, 4, 8);
  check(
    layout.buffers === undefined || variadic.count === 0,
    "unexpected variadic buffers"
  );

  const buffers = visitBuffers(
    meta,
    header,
    body.length,
    undefined,
    layout.buffers
  );

  let variadicBuffers = 0;

  for (let index = 0; index < variadic.count; index += 1) {
    variadicBuffers += count64(
      meta.view,
      variadic.start + index * 8,
      buffers - variadicBuffers
    );
  }
};

/** Inspect IPC framing and metadata. Cell and buffer contents remain opaque. */
export const inspectSnowflakeArrowIpc = (
  bytes: Uint8Array,
  columns: readonly { readonly name: string }[],
  expectedRows?: number
): number => {
  let schema: ReturnType<typeof inspectSchema> | undefined;
  const available = new Set<bigint>();

  return scanArrowIpc(bytes, expectedRows, {
    dictionary(meta, record, body, { id, delta, rows }) {
      const layout = schema?.dictionaries.get(id);
      check(
        layout !== undefined && (!delta || available.has(id)),
        "invalid dictionary batch"
      );
      inspectRecord(meta, record, body, rows, layout, available);
      available.add(id);
    },
    raw: true,
    record(meta, header, body, rows) {
      check(schema !== undefined, "expected initial schema message");
      inspectRecord(meta, header, body, rows, schema.layout, available);
    },
    schema(meta, header) {
      schema = inspectSchema(meta, header, columns);
    },
  });
};
