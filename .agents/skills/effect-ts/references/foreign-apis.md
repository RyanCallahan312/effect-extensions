# Foreign API Adapters

Keep the adapter small: translate failure,
cancellation, and lifetime once, then keep the feature Effect-native.

## Choose the Boundary Adapter

| Foreign API | Use |
|---|---|
| Cannot throw | `Effect.sync` |
| May throw synchronously | `Effect.try({ try, catch })` |
| Returns a Promise or may throw before returning one | `Effect.tryPromise({ try, catch })` |
| Reports one callback result | `Effect.callback` |
| Reports many values | `Stream.callback` |

Normalize unknown failures immediately using the [boundary error rules](../SKILL.md#boundary-rules).

```ts
import { Effect, Redacted, Schema } from "effect"

class RequestError extends Schema.TaggedError<
  RequestError,
  { readonly brand: unique symbol }
>()("RequestError", {
  url: Schema.String,
  cause: Schema.Redacted(Schema.Unknown)
}) {}

type RequestSignal = Parameters<Parameters<typeof Effect.promise>[0]>[0]

declare const request: (url: string, signal: RequestSignal) => Promise<string>

export const response = Effect.tryPromise({
  try: request.bind(null, "https://example.test"),
  catch: (cause) => new RequestError({
    url: "https://example.test",
    cause: Redacted.make(cause)
  })
})
```

Use `tryPromise` even if an API claims it cannot reject. Pass its supplied `AbortSignal`
to cancellation-aware APIs. Do not wrap an Effect-native API or yieldable query
builder.

## Callbacks, Events, and Streams

Use `Effect.callback` for a single completion and return the foreign cancellation
finalizer when one exists. Use `Stream.callback` for repeated values; acquire the
listener in stream scope and remove it when that scope closes. Do not let a
listener, timer, or subscription outlive its Effect scope.

Use `Stream.fromAsyncIterable` for async iterables. For Node, Bun, and Web native
streams, use an installed, compatible platform adapter. Translate foreign errors at this edge
instead of exposing `unknown` downstream.
