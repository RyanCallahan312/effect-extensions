import { Effect, Predicate, Redacted } from "effect";

import type { SnowflakeTokenProvider } from "./js-runtime.ts";

/** Snapshot the JavaScript boundary without leaking errors from option getters. */
export const readOptions = <
  A extends { readonly fetch?: typeof globalThis.fetch },
>(
  options: A,
  invalid: (message: string) => Error
) => {
  let copy: A;

  try {
    copy = { ...options };
  } catch {
    throw invalid("Could not read Snowflake options");
  }

  if (copy.fetch !== undefined && !Predicate.isFunction(copy.fetch)) {
    throw invalid("Snowflake fetch must be callable");
  }

  if (
    "token" in copy
      ? "privateKey" in copy ||
        !(Predicate.isString(copy.token) || Predicate.isFunction(copy.token))
      : "tokenType" in copy ||
        !("privateKey" in copy && Predicate.isString(copy.privateKey))
  ) {
    throw invalid("Snowflake requires a token or a username and private key");
  }

  return copy;
};

/** Providers stay lazy and receive a new abort signal for each acquisition. */
export const credential = <E>(
  token: string | SnowflakeTokenProvider,
  onError: () => E
) =>
  Predicate.isString(token)
    ? Redacted.make(token)
    : Effect.tryPromise({
        catch: onError,
        try: (signal) => token(signal),
      }).pipe(Effect.map(Redacted.make));
