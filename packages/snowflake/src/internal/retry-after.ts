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
    const millis = Number(value) * 1000;

    return Number.isSafeInteger(millis) ? Duration.millis(millis) : undefined;
  }

  const date = Date.parse(value);

  // Date.parse also accepts partial dates, invalid days and non-HTTP formats.
  if (!Number.isFinite(date) || new Date(date).toUTCString() !== value) {
    return;
  }

  const now = yield* Clock.currentTimeMillis;

  const delay = Math.max(0, date - now);

  return Number.isSafeInteger(delay) ? Duration.millis(delay) : undefined;
});
