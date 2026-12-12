import { Stream } from "effect";

import type { ConnectorSessionService } from "../session.ts";
import type { SnowflakeBinding } from "../values.ts";
import { SessionError } from "./session-error.ts";

export const sessionArrowIpc = (
  session: ConnectorSessionService,
  sql: string,
  binds?: readonly SnowflakeBinding[]
) =>
  session.streamArrowIpc?.(sql, binds) ??
  Stream.fail(
    new SessionError({
      kind: "unsupported",
      message: "Snowflake connector does not provide raw Arrow IPC streaming",
      operation: "decode",
    })
  );
