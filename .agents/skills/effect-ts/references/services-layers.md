# Services, Layers, and Modules

Contents: [Colocate a Capability](#colocate-a-capability) · [Pure Models and Ports](#pure-models-and-ports) · [Build and Compose Layers](#build-and-compose-layers)

## Colocate a Capability

Follow the manual slice layout in [architecture](./architecture.md). For `draft-slot`, put owned schemas
and typed errors in `src/draft-slot/model.ts`, the factory and service in
`src/draft-slot/service.ts`, and explicit named exports and accessors in
`src/draft-slot/draft-slot.ts`. Import from `#draft-slot/model` and
`#draft-slot/service` inside `src/`. In `test/draft-slot.test.ts`, import
from `../src/draft-slot/draft-slot.ts`.

The standalone example combines model and service. Expose `make` and `layer` as static members:

```ts
import { Context, Effect, Layer, Option, Ref, Schema } from "effect"

export class Draft extends Schema.Class<
  Draft,
  { readonly brand: unique symbol }
>("app/Draft")({
  title: Schema.NonEmptyString
}) {}

export class NoDraft extends Schema.TaggedError<
  NoDraft,
  { readonly brand: unique symbol }
>()("NoDraft", {}) {}

const make = Effect.gen(function* makeDraftSlot() {
  const current = yield* Ref.make(Option.none<Draft>())

  return {
    save: Effect.fn("DraftSlot.save")(function* save(draft: Draft) {
      yield* Ref.set(current, Option.some(draft))
    }),
    read: Effect.fn("DraftSlot.read")(function* read() {
      const draft = yield* Ref.get(current)

      return yield* Effect.fromOption(draft, () => NoDraft.make({}))
    })
  }
})

export class DraftSlot extends Context.Service<
  DraftSlot,
  Effect.Success<typeof make>
>()("app/DraftSlot") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}
```

`Draft` owns invariants and validated construction (`Draft.make(...)`) even
before any external parsing exists. `DraftSlot` owns mutable state, accepts
already-validated domain values, and derives its service contract from `make`
without a duplicate handwritten interface. Yield dependency services inside
`make` (`const db = yield* Database`) so callers still see `R = never` on every
method.

## Pure Models and Ports

Introduce `Context.Service` only for a real capability seam (I/O, state, or a
swappable runtime boundary). Keep pure domain models and functions as schema
classes or exported functions—do not wrap pure logic in a service.

When callers across features or light client bundles need pure models without
importing a service or layer, keep the pure schemas and functions in a sibling
primitive module inside the same slice (importing only `effect` and other pure
primitives). For slice boundaries, guarded records with multiple writers,
and consumer-owned ports, see
[Architecture](./architecture.md).

```ts
import { Schema } from "effect"

export const PhaseSchema = Schema.Literals(["normal", "drain", "locked"])

export type Phase = typeof PhaseSchema.Type

export class Budget extends Schema.Class<
  Budget,
  { readonly brand: unique symbol }
>("app/Budget")({
  minutes: Schema.Finite.check(Schema.isGreaterThan(0)),
  phase: PhaseSchema
}) {}

export const isLocked = Schema.is(PhaseSchema.pick(["locked"]))

export const openBudget = (minutes: number) =>
  Budget.make({ minutes, phase: "normal" })
```

For a port with multiple implementations, derive the contract from the
factory and check each alternate implementation with `Self.of(...)`. Provide
an existing implementation with `Layer.succeed`. Do not duplicate the method
signatures in a handwritten object type.

Name service classes after the domain capability and give them package-qualified
identifiers. Keep the slice facade's exports explicit. Do not add TypeScript
namespaces, namespace re-exports, or imports from the facade in its own leaves.

Use `Effect.fn("Namespace.method")` for every Effect-returning service operation
and every exported generator operation, including zero-argument reads.
Put the operation's meaning in its generator; attach retry,
timeout, logging, tracing, and provisioning policy to a specific invocation
unless it is intrinsic to every call.

## Build and Compose Layers

Choose the constructor that matches acquisition:

| Need | Layer API |
|---|---|
| `make` factory, effectful, or scoped construction | `Layer.effect` |
| Existing implementation or test double | `Layer.succeed` |
| Lazy synchronous construction | `Layer.sync` |
| Lifecycle work with no service | `Layer.effectDiscard` |
| Config or discovery selects a layer | `Layer.unwrap` |

Use `Layer.provide` to satisfy and hide dependencies, `Layer.provideMerge` only
when they must remain available, and `Layer.mergeAll` for independent peers.
Compose a named, topologically ordered runtime layer near the entrypoint and
provide it once. Reuse the same layer value when its scoped resource must be
shared.

Fork long-lived streams, listeners, workers, and loops into layer scope with
`Effect.forkScoped`; layer acquisition must complete. See [resource ownership](./resources-concurrency.md#ownership) for scoped and local acquisition.

```ts
import { Context, Effect, Layer, Redacted, Schema } from "effect"
import type { SqlError } from "effect/sql"

export class QueryFailed extends Schema.TaggedError<
  QueryFailed,
  { readonly brand: unique symbol }
>()("QueryFailed", {
  cause: Schema.Redacted(Schema.Unknown)
}) {}

const ConnectionId = Schema.String.pipe(Schema.brand("ConnectionId"))
declare const openConnection: Effect.Effect<typeof ConnectionId.Type, QueryFailed>
declare const closeConnection: (id: typeof ConnectionId.Type) => Effect.Effect<void>

declare const executeQuery: (
  id: typeof ConnectionId.Type,
  sql: string
) => Effect.Effect<readonly Schema.Json[], SqlError.SqlError>

const make = Effect.gen(function* makeDatabase() {
  const conn = yield* Effect.acquireRelease(openConnection, closeConnection)

  return {
    query: Effect.fn("Database.query")(function* query(sql: string) {
      return yield* executeQuery(conn, sql).pipe(
        Effect.mapError((cause) => QueryFailed.make({ cause: Redacted.make(cause) }))
      )
    })
  }
})

export class Database extends Context.Service<
  Database,
  Effect.Success<typeof make>
>()("app/Database") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}
```

`Layer.effect` supplies the Scope required by `acquireRelease`. The connection
stays open for that Layer instance and closes on normal shutdown, failure, or
interruption. Do not wrap this acquisition in `Effect.scoped` before returning
the Layer, which would close the resource before consumers can use it.

**Lifetime rule:** Retain one shared client per `Layer.effect` service scope.
Acquire the database or other shared client once when that layer is built, close
it with the layer's Scope, and reuse it for every operation. Never acquire a
shared client per query or per call. Short-lived connection leases belong
inside the operations that borrow them. Reuse
the same layer value when multiple services must share a client, and provide
the driver layer once near the runtime boundary. See [SQLite](./sqlite.md) for
the SQLite client lifetime, shared-connection serialization, and initialization
order.

Keep the runtime at the application boundary; reusable library code should not
construct application services or Layers on the caller's behalf.
