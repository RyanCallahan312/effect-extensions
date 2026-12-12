import { Effect } from "effect";

import type {
  SnowflakeRow,
  SnowflakeRowDecoder,
  SnowflakeValueRow,
} from "../values.ts";
import { decodeUtf8 } from "./arrow-flatbuffer.ts";
import { resultDecodeError, resultValueError } from "./session-error.ts";

export const decodeJsonChunk = Effect.fnUntraced(function* decodeJsonChunk<
  Row extends SnowflakeRow | SnowflakeValueRow,
>(
  bytes: Uint8Array,
  queryId: string,
  expectedRows: number,
  decodeRows: SnowflakeRowDecoder<Row>,
  chunkIndex: number
) {
  // Connector storage contains comma-separated row arrays without an outer
  // array. The official Python and Node connector readers both add brackets.
  const parsed = yield* Effect.try({
    catch: () =>
      resultDecodeError(queryId, "Malformed Snowflake JSON chunk", chunkIndex),
    try: () => {
      const text = decodeUtf8(bytes);

      // A single wide row is already valid JSON. Wrapping its text would
      // force the parser to allocate a second copy of the entire chunk.
      const rows: unknown =
        expectedRows === 1 ? [JSON.parse(text)] : JSON.parse(`[${text}]`);

      return Array.isArray(rows) && rows.every(Array.isArray)
        ? rows
        : undefined;
    },
  });

  if (parsed === undefined || parsed.length !== expectedRows) {
    return yield* resultDecodeError(
      queryId,
      "Snowflake JSON chunk rows do not match result metadata",
      chunkIndex
    );
  }

  // The shared decoder checks widths and each cell before materializing rows.
  return yield* decodeRows(parsed).pipe(
    Effect.mapError((error) => resultValueError(queryId, error, chunkIndex))
  );
});
