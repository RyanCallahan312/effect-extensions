import { Data } from "effect";

import type { SnowflakeValueError } from "./values.ts";

export class SessionError extends Data.TaggedError("SessionError")<{
  readonly operation:
    | "configure"
    | "login"
    | "renew"
    | "query"
    | "describe"
    | "submit"
    | "status"
    | "result"
    | "reserve"
    | "transaction"
    | "chunk"
    | "cancel"
    | "logout"
    | "bind"
    | "decode";
  readonly kind:
    | "configuration"
    | "capacity"
    | "transport"
    | "http"
    | "protocol"
    | "statement"
    | "unsupported";
  readonly message: string;
  /** Zero-based Arrow record batch within its result chunk. */
  readonly batchIndex?: number | undefined;
  /** Zero for the inline result, one or greater for an external chunk. */
  readonly chunkIndex?: number | undefined;
  readonly columnIndex?: number | undefined;
  readonly decodeSource?: SnowflakeValueError["decodeSource"];
  /** Zero-based row within the decoded chunk or Arrow batch, or within the input rows for a bind error. */
  readonly rowIndex?: number | undefined;
  /** Zero-based parameter index in statement order. */
  readonly parameterIndex?: number | undefined;
  readonly status?: number;
  readonly code?: string | undefined;
  readonly queryId?: string | undefined;
  /** Original connector submission UUID, when available. */
  readonly requestId?: string | undefined;
  /** The configured local query deadline elapsed. */
  readonly timedOut?: true;
  /** The request was sent but its acknowledgement could not be established. */
  readonly acknowledgementUnknown?: true | undefined;
  /** The statement was acknowledged but its terminal execution outcome is unknown. */
  readonly queryOutcomeUnknown?: true | undefined;
  /** The outcome of a sent COMMIT could not be established. */
  readonly commitUnknown?: true;
  readonly sqlState?: string | undefined;
}> {}

export const resultDecodeError = (
  queryId: string,
  message: string,
  chunkIndex?: number,
  batchIndex?: number
) =>
  new SessionError({
    batchIndex,
    chunkIndex,
    decodeSource: "wire",
    kind: "protocol",
    message,
    operation: "decode",
    queryId,
  });

export const resultValueError = (
  queryId: string,
  error: SnowflakeValueError,
  chunkIndex?: number,
  batchIndex?: number,
  rowOffset = 0
) =>
  new SessionError({
    batchIndex,
    chunkIndex,
    columnIndex: error.columnIndex,
    decodeSource: error.decodeSource,
    kind: "protocol",
    message: error.message,
    operation: "decode",
    queryId,
    rowIndex:
      error.rowIndex === undefined ? undefined : rowOffset + error.rowIndex,
  });
