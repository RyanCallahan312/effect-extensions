import { Clock, Duration, Effect } from "effect";

/** Interpret HTTP delta-seconds and dates against the caller's Effect clock. */
export const readRetryAfter = Effect.fnUntraced(function* readRetryAfter(
  header: string | undefined
) {
  const value = header?.trim();

  if (!value) {
    return;
  }

  if (/^\d+$/u.test(value)) {
    return Duration.seconds(Number(value));
  }

  const date = Date.parse(value);

  if (!/[a-z]/iu.test(value) || !Number.isFinite(date)) {
    return;
  }

  const now = yield* Clock.currentTimeMillis;

  return Duration.millis(Math.max(0, date - now));
});
