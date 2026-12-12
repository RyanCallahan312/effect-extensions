import { Data, Effect, Stream } from "effect";
import type { Schema } from "effect";
import { HttpClientError } from "effect/http";
import type { HttpClientResponse } from "effect/http";

export class JsonBodyError extends Data.TaggedError("JsonBodyError")<{
  readonly reason: "oversized" | "unreadable" | "invalid";
}> {}

interface ReceivedBody {
  buffer: Uint8Array;
  bytes: number;
}

/** Bound the bytes exposed by HTTP, including decoded bodies and missing lengths. */
export const readBoundedJson = Effect.fnUntraced(function* readBoundedJson(
  response: HttpClientResponse.HttpClientResponse,
  maxBytes: number
): Effect.fn.Return<Schema.Json | undefined, JsonBodyError> {
  const oversized = () => new JsonBodyError({ reason: "oversized" });

  if (Number(response.headers["content-length"]) > maxBytes) {
    return yield* oversized();
  }

  const { bytes, buffer } = yield* response.stream.pipe(
    Stream.catch((error) =>
      // @effect-diagnostics-next-line unstableApiUsage:off
      error.reason instanceof HttpClientError.EmptyBodyError
        ? Stream.empty
        : Stream.fail(new JsonBodyError({ reason: "unreadable" }))
    ),
    Stream.runFoldEffect(
      (): ReceivedBody => ({
        buffer: new Uint8Array(0),
        bytes: 0,
      }),
      (body, chunk) => {
        const bytesAfter = body.bytes + chunk.byteLength;

        if (bytesAfter > maxBytes) {
          return Effect.fail(oversized());
        }

        if (body.bytes === 0) {
          body.buffer = chunk;
        } else {
          if (bytesAfter > body.buffer.byteLength) {
            const next = new Uint8Array(
              Math.min(
                maxBytes,
                Math.max(bytesAfter, body.buffer.byteLength * 2)
              )
            );

            next.set(body.buffer);
            body.buffer = next;
          }

          body.buffer.set(chunk, body.bytes);
        }

        body.bytes = bytesAfter;

        return Effect.succeed(body);
      }
    )
  );

  // Preserve the distinction between an absent body and a JSON null.
  if (bytes === 0) {
    return undefined;
  }

  return yield* Effect.try({
    catch: () => new JsonBodyError({ reason: "invalid" }),
    try: (): Schema.Json =>
      JSON.parse(
        new TextDecoder("utf-8", { fatal: true }).decode(
          buffer.subarray(0, bytes)
        )
      ),
  });
});
