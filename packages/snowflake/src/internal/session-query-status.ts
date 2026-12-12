import { Effect, Schema } from "effect";

import { SessionError } from "./session-error.ts";

const isUuid = Schema.is(
  Schema.String.check(
    Schema.isPattern(/^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/iu)
  )
);

// Exact matching still applies to legacy opaque (non-UUID) connector IDs.
export const sameQueryId = (left: string | undefined, right: string) =>
  left === right ||
  (left?.length === 36 &&
    right.length === 36 &&
    isUuid(left) &&
    left.toLowerCase() === right.toLowerCase());

export const isQueryUuid = (queryId: string | undefined): queryId is string =>
  queryId?.length === 36 && isUuid(queryId);

export const validateQueryUuid = (
  queryId: string,
  operation: "status" | "result" | "cancel" = "status"
): Effect.Effect<string, SessionError> =>
  isQueryUuid(queryId)
    ? Effect.succeed(queryId)
    : Effect.fail(
        new SessionError({
          kind: "configuration",
          message:
            operation === "cancel"
              ? "Snowflake query cancellation requires a valid query UUID"
              : "Snowflake query lookup requires a valid query UUID",
          operation,
        })
      );

const isStatusData = Schema.is(
  Schema.NullOr(
    Schema.Struct({
      queries: Schema.optionalKey(Schema.NullOr(Schema.Array(Schema.Unknown))),
    })
  )
);

const isStatusEntry = Schema.is(
  Schema.Struct({
    id: Schema.optionalKey(Schema.String),
    status: Schema.String,
  })
);

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- The status schemas validate the raw response payload.
export const decodeQueryStatus = (queryId: string, data: unknown) =>
  Effect.gen(function* decodeStatus() {
    const invalid = () =>
      new SessionError({
        kind: "protocol",
        message: "Snowflake returned an invalid query status response",
        operation: "status",
        queryId,
      });

    if (data === undefined) {
      return "NO_QUERY_DATA";
    }

    if (!isStatusData(data)) {
      return yield* invalid();
    }

    const entries = data?.queries;

    if (!entries?.length) {
      return "NO_QUERY_DATA";
    }

    const [entry] = entries;

    if (
      !isStatusEntry(entry) ||
      entry.status.trim() === "" ||
      (entry.id !== undefined && !sameQueryId(entry.id, queryId))
    ) {
      return yield* invalid();
    }

    return entry.status;
  });
