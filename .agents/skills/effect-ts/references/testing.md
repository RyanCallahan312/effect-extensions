# Testing Effect code

Use the [workspace testing skill](../../testing/SKILL.md) for runner selection,
assertions, virtual time, fault injection and verification.

## Stateful test services

When a test needs inspection controls, provide the same instance under two
tags with `Layer.effectContext`. Give production callers only the narrow tag.
Build the layer per test so the `Ref` belongs to that test.

```ts test
import { it } from "@effect/vitest"
import { Context, Effect, Layer, Ref } from "effect"
import { expect } from "vitest"

const make = Effect.gen(function* makeTestNotifier() {
  const sent = yield* Ref.make<readonly string[]>([])

  return {
    send: Effect.fn("Notifier.send")(function* send(message: string) {
      yield* Ref.update(sent, (messages) => [...messages, message])
    }),
    sentMessages: Effect.fn("TestNotifier.sentMessages")(function* sentMessages() {
      return yield* Ref.get(sent)
    })
  }
})

type Controls = Effect.Success<typeof make>

class Notifier extends Context.Service<Notifier, Pick<Controls, "send">>()("app/Notifier") {}

class TestNotifier extends Context.Service<TestNotifier, Controls>()("app/Notifier/Test") {}

export const NotifierTestLayer = Layer.effectContext(
  make.pipe(Effect.map((service) =>
    Context.make(Notifier, service).pipe(Context.add(TestNotifier, service))
  ))
)

it.effect("observes sends through the test controls", () =>
  Effect.gen(function* checkNotifier() {
    const notifier = yield* Notifier
    const controls = yield* TestNotifier
    yield* notifier.send("ready")
    expect(yield* controls.sentMessages()).toEqual(["ready"])
  }).pipe(Effect.provide(NotifierTestLayer))
)
```

In a package test, import the production tag instead of defining it from the
test controls. The two declarations above keep the example self-contained.
