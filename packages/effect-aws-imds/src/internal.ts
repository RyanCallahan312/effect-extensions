import { Cache, Duration, Effect, Exit } from "effect";
import { HttpClientError } from "effect/http";

// Why: Keep only the message and status: client errors retain the request headers.
const failureDetails = (cause: Error) => {
  const status = HttpClientError.isHttpClientError(cause)
    ? cause.response?.status
    : undefined;

  return status === undefined || (status >= 200 && status < 300)
    ? { message: cause.message }
    : { message: cause.message, status };
};

const cacheSuccessfulRead = <A, E>(
  read: Effect.Effect<A, E>,
  ttl: Duration.Duration
) =>
  // Why: Publish the pending cache entry before a custom transport can wake another reader.
  Cache.makeWith(() => Effect.andThen(Effect.yieldNow, read), {
    capacity: 1,
    timeToLive: (exit) => (Exit.isSuccess(exit) ? ttl : Duration.zero),
  });

export { cacheSuccessfulRead, failureDetails };
