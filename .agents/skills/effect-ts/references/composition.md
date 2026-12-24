# Service composition and lifetimes

Contents: [Topic factories](#service-factories-for-a-family-of-topics) · [Layer plugins](#a-layer-as-a-plugin) · [Optional capabilities](#ordered-optional-capabilities) · [Stored callbacks](#dependencies-of-a-stored-callback) · [Handler registration](#layers-that-register-handlers)

## Service factories for a family of topics

Use a factory when several services share the same construction and differ by
identity and payload type. Give each member a unique package-qualified key.
The schema supplies the TypeScript payload type. Decode incoming data at the
boundary before publishing it.

```ts
import { Context, Effect, Layer, PubSub, Schema } from "effect"

const makeTopic = <Item>(schema: Schema.Schema<Item>) =>
  Effect.acquireRelease(PubSub.bounded<typeof schema.Type>(64), PubSub.shutdown)

class OrderPlaced extends Schema.Class<OrderPlaced, {
  readonly brand: unique symbol
}>("orders/OrderPlaced")({ orderId: Schema.String }) {}

const make = makeTopic(OrderPlaced)

class OrderEvents extends Context.Service<OrderEvents, Effect.Success<typeof make>>()("orders/OrderEvents") {
  static readonly schema = OrderPlaced
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}

export const publishOrder = Effect.fn("Orders.publish")(function* publishOrder(input: Schema.Json) {
  const event = yield* Schema.decodeUnknownEffect(OrderEvents.schema)(input)
  const events = yield* OrderEvents

  return yield* PubSub.publish(events, event)
})
```

Providing the topic separately inside a publisher and a consumer can allocate
two channels. Provide it once around both. A useful wiring test subscribes
before publishing, observes the event on that topic, and checks that a second
topic has no pending event. Feed malformed input through `publishOrder` and
check that decoding fails before publication. The bounded queue makes slow
subscribers exert backpressure.

## A layer as a plugin

Use when application wiring chooses one implementation of a known service.
Export the operation with its requirements intact. Select a layer at the app
boundary, where configuration errors become startup failures.

```ts
import { Config, Context, Effect, Layer } from "effect"

const make = Effect.succeed({ format: (value: string) => value.toUpperCase() })

class Formatter extends Context.Service<Formatter, Effect.Success<typeof make>>()("reports/Formatter") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}

export const render = Effect.fn("Reports.render")(function* render(value: string) {
  const formatter = yield* Formatter

  return formatter.format(value)
})

const plain = Layer.succeed(Formatter, { format: (value) => value })

export const formatterLayer = Layer.unwrap(
  Config.Boolean("UPPERCASE").pipe(Effect.map((upper) => upper ? Formatter.layer : plain))
)
```

In the app entrypoint, run `render("draft").pipe(Effect.provide(formatterLayer))`.
Use typed TypeScript configuration for code-supplied plugins. A runtime
`Layer.isLayer` check only recognizes a layer value. JSON configuration can
select among trusted implementations using a validated name.

For a stateful provider used across requests, move provisioning outside the
request loop. Exercise two requests under one instrumented provider. Its
acquisition count should be one and its release count one after shutdown.
If setup fails, that typed failure should reach the caller.

## Ordered optional capabilities

Use when request metadata declares compatible schemes in preference order and
each installation can supply a subset. Keep mandatory services in the effect's
requirements. Decide what an empty intersection means for this operation.

```ts test
import { it } from "@effect/vitest"
import { Context, Effect, Option, Schema } from "effect"
import { expect } from "vitest"

class DeliveryUnconfirmed extends Schema.TaggedError<DeliveryUnconfirmed, {
  readonly brand: unique symbol
}>()("DeliveryUnconfirmed", {}) {}

class NoDeliveryRoute extends Schema.TaggedError<NoDeliveryRoute, {
  readonly brand: unique symbol
}>()("NoDeliveryRoute", {}) {}

type Send = (body: string) => Effect.Effect<void, DeliveryUnconfirmed>

class Primary extends Context.Service<Primary, Send>()("delivery/Primary") {}

class Backup extends Context.Service<Backup, Send>()("delivery/Backup") {}

const deliver = Effect.fn("Delivery.submit")(function* deliver(
  accepted: readonly Context.Key<Primary | Backup, Send>[], body: string
) {
  for (const route of accepted) {
    const send = yield* Effect.serviceOption(route)

    if (Option.isSome(send)) {
      return yield* send.value(body)
    }
  }

  return yield* new NoDeliveryRoute()
})

it.effect("a lost receipt never submits the same delivery to the backup route", () =>
  Effect.gen(function* checkReceipts() {
    const calls: string[] = []

    const primary: Send = Effect.fn("Primary.send")(function* send() {
      calls.push("primary")

      return yield* new DeliveryUnconfirmed()
    })

    const backup: Send = Effect.fn("Backup.send")(function* send() {
      yield* Effect.sync(() => { calls.push("backup") })
    })

    const routes = Context.make(Primary, primary).pipe(Context.add(Backup, backup))
    const attempt = deliver([Primary, Backup], "order-42")

    expect(yield* Effect.flip(attempt.pipe(Effect.provideContext(routes)))).toBeInstanceOf(DeliveryUnconfirmed)
    expect(calls).toEqual(["primary"])
    yield* attempt.pipe(Effect.provideService(Backup, backup))
    expect(calls).toEqual(["primary", "backup"])
    expect(yield* Effect.flip(attempt)).toBeInstanceOf(NoDeliveryRoute)
  })
)
```

Reserve optional lookup for capabilities the operation can negotiate. Missing
receipts and unavailable routes need distinct error paths. Once submission
starts, trying a second route can deliver the same order twice. Fall back
after an attempt only if the first provider confirms it never accepted the
request, or both routes enforce the same deduplication contract. A key that
only the first provider recognizes gives no cross-provider guarantee. Keep required
credentials and authorization services as explicit requirements.

## Dependencies of a stored callback

Use when a dispatcher invokes an effect later under a different context.
`Effect.context<R>()` captures the whole runtime context even when `R` names
one service. Select only the services the callback should retain, and open a
fresh scope per invocation for resources that should close after each call.
Here the application owns the audit service and each delivery owns an open
writer. The test observes finalization while the registration scope is still
alive, including interruption after the writer starts using the resource.

```ts test
import { it } from "@effect/vitest"
import { Context, Deferred, Effect, Fiber, Ref } from "effect"
import type { Scope } from "effect"
import { expect } from "vitest"

type Write = (event: string) => Effect.Effect<void>

type Open = () => Effect.Effect<Write, never, Scope.Scope>

class AuditFiles extends Context.Service<AuditFiles, Open>()("hooks/AuditFiles") {}

const record = Effect.fn("Audit.record")(function* record(event: string) {
  const open = yield* AuditFiles
  const write = yield* open()
  yield* write(event)
})

export const bindAudit = Effect.fn("Audit.bind")(function* bindAudit() {
  const context = yield* Effect.context<AuditFiles>()
  const files = Context.pick(AuditFiles)(context)

  return (event: string) => record(event).pipe(Effect.provideContext(files), Effect.scoped)
})

it.effect("each completed or interrupted hook closes its writer", () =>
  Effect.gen(function* checkRelease() {
    const releases = yield* Ref.make(0)
    const started = yield* Deferred.make<string>()

    const write: Write = (event) => event === "blocked"
      ? Deferred.succeed(started, event).pipe(Effect.andThen(Effect.never))
      : Effect.void

    const open = Effect.fn("AuditFiles.open")(function* open() {
      return yield* Effect.acquireRelease(Effect.succeed(write), () => Ref.update(releases, (n) => n + 1))
    })

    const hook = yield* bindAudit().pipe(Effect.provideService(AuditFiles, open))

    yield* hook("created")
    expect(yield* Ref.get(releases)).toBe(1)
    const running = yield* Effect.forkChild(hook("blocked"))
    yield* Deferred.await(started)
    yield* Fiber.interrupt(running)
    expect(yield* Ref.get(releases)).toBe(2)
  })
)
```

Removing `Context.pick` here lets the captured registration scope override
the invocation scope. Both callbacks still typecheck, but the release count
can stay zero until shutdown. Retain only services that outlive the callback.
For request-local dependencies, bind under one tenant and invoke under
another to verify that the caller's tenant wins.

## Layers that register handlers

Use when multiple plugins contribute independently named actions and callers
discover them at dispatch time. Give each application or test its own registry.
In this example each name has one owner, duplicate registration fails during
layer construction, and the owner unregisters on scope close.

```ts test
import { it } from "@effect/vitest"
import { Context, Effect, Layer, Schema } from "effect"
import { expect } from "vitest"

type Handler = (input: string) => Effect.Effect<string>

const make = Effect.sync(() => new Map<string, Handler>())

class Registry extends Context.Service<Registry, Effect.Success<typeof make>>()("hooks/Registry") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}

class DuplicateHandler extends Schema.TaggedError<DuplicateHandler, {
  readonly brand: unique symbol
}>()("DuplicateHandler", { handlerName: Schema.String }) {}

const register = (name: string, handler: Handler) => Layer.effectDiscard(
  Effect.gen(function* registerHandler() {
    const entries = yield* Registry
    yield* Effect.acquireRelease(
      Effect.gen(function* claimName() {
        if (entries.has(name)) {
          return yield* new DuplicateHandler({ handlerName: name })
        }

        return entries.set(name, handler)
      }),
      () => Effect.sync(() => entries.delete(name))
    )
  })
)

const dispatch = Effect.fn("Hooks.dispatch")(function* dispatch(name: string, input: string) {
  const entries = yield* Registry
  const handler = yield* Effect.fromNullishOr(entries.get(name))

  return yield* handler(input)
})

const upper = register("upper", (text) => Effect.succeed(text.toUpperCase()))
const hooks = upper.pipe(Layer.provideMerge(Registry.layer))

export const example = dispatch("upper", "hi").pipe(
  Effect.provide(hooks)
)

it.effect("a rejected duplicate leaves the owner registered until it closes", () =>
  Effect.gen(function* checkDuplicate() {
    yield* Effect.scoped(Effect.gen(function* useOwner() {
      yield* Layer.build(upper)
      const replacement = register("upper", () => Effect.succeed("wrong handler"))
      const duplicate = yield* Effect.flip(Effect.scoped(Layer.build(replacement)))
      expect(duplicate).toBeInstanceOf(DuplicateHandler)
      expect(yield* dispatch("upper", "hi")).toBe("HI")
    }))
    const registry = yield* Registry
    expect(registry.has("upper")).toBe(false)
  }).pipe(Effect.provide(Registry.layer))
)
```

Use `Effect.provide(hooks)` only at the app or test boundary; library dispatch
keeps its `Registry` requirement. Allocate the map inside the layer's `make` effect. A module-level map or
mutable default on a `Context.Reference` can leak registrations between
runtimes. Look up the handler at dispatch time. Keep the duplicate check and
insert together with no asynchronous gap. If hot replacement is supported, issue an ownership
token per registration and delete only the current owner's entry. Test that
closing the old owner preserves its replacement. On unload, let in-flight
calls finish or interrupt and join them before closing their dependencies.
