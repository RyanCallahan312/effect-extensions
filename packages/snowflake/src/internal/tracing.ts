import { Context, Effect } from "effect";

/** Include scoped query tags as span attributes when the caller opts in. */
export const TraceQueryTag = Context.Reference<boolean>(
  "@rc312/snowflake/TraceQueryTag",
  { defaultValue: () => false }
);

export const traceSubmission = (requestId: string, queryTag?: string) =>
  Effect.gen(function* annotateSubmission() {
    yield* Effect.annotateCurrentSpan("snowflake.request_id", requestId);

    if (queryTag !== undefined && (yield* TraceQueryTag)) {
      yield* Effect.annotateCurrentSpan(
        "snowflake.query_tag",
        queryTag.slice(0, 256)
      );
    }
  });

export const traceQueryId = (queryId: string) =>
  Effect.annotateCurrentSpan("snowflake.query_id", queryId);

export const traceResultStage = (
  stage: "decode.arrow" | "decode.json" | "download",
  queryId: string
) =>
  Effect.withSpan(`Snowflake.result.${stage}`, {
    attributes: { "snowflake.query_id": queryId },
  });
