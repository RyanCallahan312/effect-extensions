import { Duration, Effect, Option, Predicate, Schedule, Schema } from "effect";

import { SessionError } from "./session-error.ts";
import { sameQueryId } from "./session-query-status.ts";

export const SessionQueryId = Schema.String.check(
  Schema.isPattern(/^[a-zA-Z0-9_-]{1,128}$/u)
);

export interface PendingQuery {
  readonly queryId: string;
  readonly url: string;
}

const PendingCode = Schema.Literals(["333333", "333334"]);
export const pendingCode = Schema.is(PendingCode);

const pendingBody = Schema.Struct({
  code: Schema.optionalKey(Schema.NullOr(PendingCode)),
  data: Schema.optionalKey(
    Schema.NullOr(
      Schema.Struct({
        getResultUrl: Schema.optionalKey(Schema.Unknown),
        queryId: Schema.optionalKey(Schema.NullOr(SessionQueryId)),
      })
    )
  ),
  success: Schema.optionalKey(Schema.Boolean),
});

const isPendingBody = Schema.is(
  pendingBody.check(
    Schema.makeFilter(
      (payload) => payload.success !== false || pendingCode(payload.code)
    )
  )
);

const resultUrl = Option.liftThrowable(
  (raw: string, base: string) => new URL(raw, base)
);

const statusPath = /^\/queries\/(?<queryId>[a-zA-Z0-9_-]{1,128})\/result$/u;

const safeStatusUrl = (
  raw: string,
  origin: string
): PendingQuery | undefined => {
  // oxlint-disable-next-line eslint/no-control-regex -- Do not allow URL parser whitespace/authority rewriting.
  const invalidCharacters = /[\u0000-\u0020\u007F\\#]/u;

  if (
    invalidCharacters.test(raw) ||
    !(
      /^https:\/\//iu.test(raw) ||
      (raw.startsWith("/") && !raw.startsWith("//"))
    )
  ) {
    return;
  }

  const url = Option.getOrUndefined(resultUrl(raw, origin));
  const rawPath = raw.split("?", 1)[0]?.replace(/^https:\/\/[^/]+/iu, "");

  if (
    url !== undefined &&
    url.origin === origin &&
    url.username === "" &&
    url.password === "" &&
    rawPath === url.pathname
  ) {
    const queryId = statusPath.exec(url.pathname)?.groups?.["queryId"];

    if (queryId !== undefined) {
      return { queryId, url: url.href };
    }
  }
};

const pollError = (message: string, queryId?: string) =>
  new SessionError({
    kind: "protocol",
    message,
    operation: "query",
    queryId,
  });

const pendingUrl = (
  data: (typeof pendingBody.Type)["data"],
  queryId?: string,
  previous?: PendingQuery
) =>
  data?.getResultUrl ??
  previous?.url ??
  (queryId === undefined ? undefined : `/queries/${queryId}/result`);

export const parsePending = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- The HTTP 202 envelope can omit its normal connector fields.
  body: unknown,
  origin: string,
  previous?: PendingQuery
) =>
  Effect.suspend(() => {
    const envelope = isPendingBody(body) ? body : undefined;

    if (body !== undefined && !envelope) {
      return Effect.fail(
        pollError(
          "Snowflake returned invalid pending query metadata",
          previous?.queryId
        )
      );
    }

    const data = envelope?.data;
    const queryId = previous?.queryId ?? data?.queryId ?? undefined;

    if (
      previous !== undefined &&
      data?.queryId &&
      !sameQueryId(data.queryId, previous.queryId)
    ) {
      return Effect.fail(
        pollError(
          "Snowflake returned a mismatched pending query ID",
          previous.queryId
        )
      );
    }

    const raw = pendingUrl(data, queryId, previous);

    if (!Predicate.isString(raw)) {
      return Effect.fail(
        pollError("Snowflake returned an invalid query status URL", queryId)
      );
    }

    const pending = safeStatusUrl(raw, origin);

    if (
      pending === undefined ||
      (queryId !== undefined && !sameQueryId(pending.queryId, queryId))
    ) {
      return Effect.fail(
        pollError("Snowflake returned an unsafe query status URL", queryId)
      );
    }

    return Effect.succeed({
      queryId: queryId ?? pending.queryId,
      url: pending.url,
    });
  });

export const sessionTimeout = (
  setting: Duration.Input | undefined,
  operation: "connect" | "query"
) => {
  if (setting === undefined) {
    return Effect.undefined;
  }

  const timeout = Option.getOrUndefined(Duration.fromInput(setting));

  if (timeout !== undefined && Duration.isFinite(timeout)) {
    const millis = Duration.toMillis(timeout);

    if (millis > 0 && Number.isFinite(millis)) {
      return Effect.succeed(timeout);
    }
  }

  return Effect.fail(
    new SessionError({
      kind: "configuration",
      message: `Snowflake connector ${operation} timeout must be a finite, positive duration`,
      operation: "configure",
    })
  );
};

export const pollDelay = (polls: number, fromServer?: Duration.Duration) => {
  const delay =
    polls === 0
      ? Duration.zero
      : Duration.millis(Math.min(1000, 30 * 2 ** Math.min(6, polls - 1)));

  return fromServer === undefined ? delay : Duration.max(delay, fromServer);
};

// Keep provider pacing internal to the transport. The caller still receives
// the last sanitized SessionError, including the HTTP operation and status.
type ReadFailure =
  | SessionError
  | {
      readonly error: SessionError;
      readonly retryAfter: Duration.Duration | undefined;
    };

export const sessionFailure = (failure: ReadFailure) =>
  failure instanceof SessionError ? failure : failure.error;

const transientStatuses = new Set([408, 429, 500, 502, 503, 504]);
const readBudget = Duration.seconds(60);

const readRetry = {
  schedule: Schedule.exponential("250 millis").pipe(
    Schedule.jittered,
    Schedule.upTo({ times: 3 }),
    Schedule.setInputType<ReadFailure>(),
    Schedule.modifyDelay(({ input, duration }) =>
      Effect.succeed(
        input instanceof SessionError || input.retryAfter === undefined
          ? duration
          : Duration.max(duration, input.retryAfter)
      )
    ),
    // Do not shorten a provider delay or pass an oversized wait to a timer.
    Schedule.while(
      ({ duration, elapsed }) =>
        Duration.toMillis(duration) + elapsed < Duration.toMillis(readBudget)
    )
  ),
  while: (failure: ReadFailure) => {
    const error = sessionFailure(failure);

    return (
      (error.kind === "transport" && !error.timedOut) ||
      (error.status !== undefined && transientStatuses.has(error.status))
    );
  },
};

// Retry a single immutable GET, including its body, never a submission,
// cancellation or token renewal. Each attempt owns an independent HTTP scope.
export const readWithRetry = <A>(
  attempt: Effect.Effect<A, ReadFailure>,
  method: string,
  operation: "query" | "status" | "cancel"
) =>
  (method === "GET"
    ? attempt.pipe(
        Effect.retry(readRetry),
        Effect.timeoutOrElse({
          duration: readBudget,
          orElse: () =>
            Effect.fail(
              new SessionError({
                kind: "transport",
                message: "Snowflake connector read timed out",
                operation,
                timedOut: true,
              })
            ),
        })
      )
    : attempt
  ).pipe(Effect.mapError(sessionFailure));
