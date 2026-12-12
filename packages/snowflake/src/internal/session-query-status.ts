import { Effect, Schema } from "effect";

import type { ConnectorSessionService } from "../session.ts";
import { SessionError } from "./session-error.ts";

const QueryUuid = Schema.String.check(
  Schema.isPattern(/^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/iu)
).pipe(Schema.brand("ConnectorQueryId"));

export type ConnectorQueryId = typeof QueryUuid.Type;

const isUuid = Schema.is(QueryUuid);

// Exact matching still applies to legacy opaque (non-UUID) connector IDs.
export const sameQueryId = (left: string | undefined, right: string) =>
  left === right ||
  (left?.length === 36 &&
    right.length === 36 &&
    isUuid(left) &&
    left.toLowerCase() === right.toLowerCase());

export const isQueryUuid = (
  queryId: string | undefined
): queryId is ConnectorQueryId => queryId?.length === 36 && isUuid(queryId);

export const validateQueryUuid = (
  queryId: string,
  operation: "status" | "result" | "cancel" = "status"
): Effect.Effect<ConnectorQueryId, SessionError> =>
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

// Attach the fast path to the method itself. A user-provided override on
// a copied service must still receive validated calls.
const verified = Symbol("Snowflake checked query ID");

type Checked<A> = (id: ConnectorQueryId) => Effect.Effect<A, SessionError>;

type Lookup<A> = ((id: string) => Effect.Effect<A, SessionError>) & {
  readonly [verified]?: Checked<A>;
};

export const queryMethod = <A>(
  operation: "cancel" | "status" | "result",
  handler: Checked<A>
): ((id: string) => Effect.Effect<A, SessionError>) =>
  Object.assign(
    (value: string) =>
      validateQueryUuid(value, operation).pipe(Effect.flatMap(handler)),
    { [verified]: handler }
  );

export const withCheckedId = <A>(
  lookup: Lookup<A>,
  id: ConnectorQueryId,
  receiver?: ConnectorSessionService
) => lookup[verified]?.(id) ?? lookup.call(receiver, id);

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
