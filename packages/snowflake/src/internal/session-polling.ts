import { Duration, Effect, Option, Predicate, Schema } from "effect";

import { SessionError } from "./session-error.ts";
import { sameQueryId } from "./session-query-status.ts";

export const SessionQueryId = Schema.String.check(
  Schema.isPattern(/^[a-zA-Z0-9_-]{1,128}$/u)
);

export interface PendingQuery {
  readonly queryId: string;
  readonly url: string;
}

export interface QueryProgress {
  queryId?: string;
  acknowledged?: boolean;
  terminal?: boolean;
}

const pendingBody = Schema.Struct({
  data: Schema.optionalKey(
    Schema.NullOr(
      Schema.Struct({
        getResultUrl: Schema.optionalKey(Schema.Unknown),
        queryId: Schema.optionalKey(Schema.NullOr(SessionQueryId)),
      })
    )
  ),
});

const isPendingBody = Schema.is(pendingBody);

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

export const parsePending = (
  // oxlint-disable-next-line anti-slop/no-unknown-parameters -- The HTTP 202 envelope can omit its normal connector fields.
  body: unknown,
  origin: string,
  progress: QueryProgress,
  previous?: PendingQuery
) =>
  Effect.suspend(() => {
    if (body !== undefined && !isPendingBody(body)) {
      return Effect.fail(
        pollError(
          "Snowflake returned invalid pending query metadata",
          progress.queryId
        )
      );
    }

    const data = isPendingBody(body) ? body.data : undefined;
    const queryId = data?.queryId ?? progress.queryId;

    if (
      progress.queryId !== undefined &&
      !sameQueryId(queryId, progress.queryId)
    ) {
      return Effect.fail(
        pollError(
          "Snowflake returned a mismatched pending query ID",
          progress.queryId
        )
      );
    }

    if (queryId !== undefined) {
      progress.queryId = queryId;
    }

    const raw =
      data?.getResultUrl ??
      previous?.url ??
      (queryId === undefined ? undefined : `/queries/${queryId}/result`);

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

    progress.queryId = pending.queryId;
    progress.acknowledged = true;

    return Effect.succeed(pending);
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
