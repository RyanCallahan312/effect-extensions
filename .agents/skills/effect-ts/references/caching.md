# Caching and Memoization

Read this for keyed TTL caches, repeated expensive values, concurrent request
deduplication, or request batching.

Use `Cache` instead of a `Map` plus timestamp, prune loop, and in-flight map when
keyed memoization fits. `Cache.make({ capacity, lookup, timeToLive })` has a
fixed TTL; `Cache.makeWith(lookup, { capacity, timeToLive(exit, key) })` chooses
TTL from each lookup `Exit`. Both cache failures as well as successes unless
the TTL says otherwise. Effect accepts `Infinity`, but this workspace requires
a finite `capacity` to prevent unbounded memory growth.

Concurrent `Cache.get` calls for one missing key share a lookup while its
pending entry remains in the cache. At capacity, least-recently-used (LRU) eviction
can remove an in-flight entry. Use separate single-flight coordination if
duplicate work must be impossible.

Construct the cache once in its owning Layer or Scope: a per-call cache has
no useful hits.
Use `Cache.invalidate`, `Cache.refresh`, and `Cache.has` for explicit staleness.
Use `Effect.cached` or `Effect.cachedWithTTL` for one unkeyed value.

```ts
import { Cache, Context, Duration, Effect, Exit, Layer, Schema } from "effect"

const Resolution = Schema.Struct({ value: Schema.String, cacheable: Schema.Boolean })

declare const resolveUncached: (key: string) => Effect.Effect<typeof Resolution.Type>

const make = Effect.gen(function* makeResolver() {
  const cache = yield* Cache.makeWith(resolveUncached, {
    capacity: 300,
    timeToLive: (exit) =>
      Exit.isSuccess(exit) && exit.value.cacheable
        ? "10 minutes"
        : Duration.zero
  })

  return {
    resolve: Effect.fn("Resolver.resolve")(function* resolve(key: string) {
      return yield* Cache.get(cache, key)
    })
  }
})

export class Resolver extends Context.Service<Resolver, Effect.Success<typeof make>>()("app/Resolver") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}
```

In the `Context.Service` factory (`make`), define the Effect-returning lookup
method with `Effect.fn("Resolver.resolve")` so both cache hits and misses appear
in traces. Reserve `Effect.withSpan` for additional internal tracing boundaries.

Choose failure TTLs by semantics: zero TTL for transient failures or degraded
fallbacks; short negative TTL only for stable failures such as not found. Keep
scoped client/resource acquisition out of a lookup—acquire it once in the owning
Layer. `Cache` stores values, not resource lifecycle cleanup.

For many distinct keys, use `Effect.request` with a `RequestResolver` only when
the backend has a genuine batch endpoint. A per-item REST API normally needs
bounded `Effect.forEach`, optionally through a Cache; a resolver that loops over
single-item calls is not batching.
