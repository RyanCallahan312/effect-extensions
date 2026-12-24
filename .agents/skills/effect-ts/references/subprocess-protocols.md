# Subprocess protocols

Use this when a long-lived child process exchanges request and reply messages over
pipes. Keep one stdout consumer, one stdin writer, and one place that settles
pending requests.

Contents: [Protocol example](#protocol-example) · [Rules](#rules)

## Protocol example

The example speaks newline-delimited JSON to a worker process. The pending
`Ref` map stores a one-shot `Deferred` per request id. The stdout reader is
the only consumer of `handle.stdout`; it offers decoded replies to a bounded
inbound queue. A single dispatcher drains that queue with `Stream.fromQueue`
and completes each pending `Deferred`. A `Semaphore` bounds in-flight
requests, but reply dispatch never acquires or releases a permit, so duplicate
or unknown replies cannot block or over-release it.

```ts
import { Context, Deferred, Effect, HashMap, Layer, Option, Queue, Redacted, Ref, Schema, Semaphore, Stream } from "effect"
import type { Cause } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"

const Id = Schema.Int.pipe(Schema.brand("RequestId"))

const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Struct({
  id: Id,
  query: Schema.String
})))

const Reply = Schema.Struct({ id: Id, value: Schema.String })
const decode = Schema.decodeEffect(Schema.fromJsonString(Reply))

class ProtocolError extends Schema.TaggedError<ProtocolError, {
  readonly brand: unique symbol
}>()("ProtocolError", { cause: Schema.Redacted(Schema.Unknown) }) {}

const failed = (cause: unknown) => new ProtocolError({ cause: Redacted.make(cause) })

const make = Effect.gen(function* makeClient() {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner

  const handle = yield* spawner.spawn(ChildProcess.make("worker", [], {
    stdin: "pipe", stdout: "pipe", stderr: "inherit"
  }))

  const empty = HashMap.empty<typeof Id.Type, Deferred.Deferred<string, ProtocolError>>()
  const pending = yield* Ref.make(empty)
  const next = yield* Ref.make(0)
  const permits = yield* Semaphore.make(8)
  const inbound = yield* Queue.bounded<typeof Reply.Type, ProtocolError | Cause.Done>(64)
  const outbound = yield* Queue.bounded<string, Cause.Done>(64)

  const close = Effect.fn("Protocol.close")(function* close(reason: ProtocolError) {
    yield* Queue.shutdown(outbound)
    const waiters = yield* Ref.getAndSet(pending, empty)
    yield* Effect.forEach(HashMap.values(waiters), (waiter) => Deferred.fail(waiter, reason), {
      concurrency: 1, discard: true
    })
  })

  const reader = handle.stdout.pipe(
    Stream.decodeText(),
    Stream.splitLines,
    Stream.mapEffect((line) => decode(line), { concurrency: 1 }),
    Stream.mapError(failed),
    Stream.runIntoQueue(inbound)
  )

  const writer = Stream.fromQueue(outbound).pipe(
    Stream.encodeText,
    Stream.run(handle.stdin),
    Effect.matchEffect({
      onFailure: (cause) => Queue.fail(inbound, failed(cause)),
      onSuccess: () => Effect.void
    })
  )

  const dispatch = Effect.fn("Protocol.dispatch")(function* dispatch(reply: typeof Reply.Type) {
    const waiter = HashMap.get(yield* Ref.get(pending), reply.id)

    if (Option.isSome(waiter)) {
      yield* Deferred.succeed(waiter.value, reply.value)
    }
  })

  const dispatcher = Stream.fromQueue(inbound).pipe(
    Stream.runForEach(dispatch),
    Effect.matchEffect({
      onFailure: close,
      onSuccess: () => close(failed("Premature EOF"))
    })
  )

  yield* Effect.addFinalizer(() => close(failed("Scope closed")))
  yield* Effect.forkScoped(writer)
  yield* Effect.forkScoped(reader)
  yield* Effect.forkScoped(dispatcher)

  const send = Effect.fn("Protocol.send")(function* send(query: string) {
    const id = Id.make(yield* Ref.updateAndGet(next, (n) => n + 1))
    const line = yield* encode({ id, query })
    const reply = yield* Deferred.make<string, ProtocolError>()

    return yield* Effect.acquireUseRelease(
      Ref.update(pending, (map) => HashMap.set(map, id, reply)),
      () => Effect.gen(function* wait() {
        const accepted = yield* Queue.offer(outbound, `${line}\n`)

        if (!accepted) {
          return yield* failed("Worker closed")
        }

        return yield* Deferred.await(reply)
      }),
      () => Ref.update(pending, (map) => HashMap.remove(map, id))
    )
  })

  return {
    request: Effect.fn("Protocol.request")((query: string) => permits.withPermit(send(query)))
  }
})

export class ProtocolClient extends Context.Service<
  ProtocolClient, Effect.Success<typeof make>
>()("app/ProtocolClient") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}
```

`Stream.runIntoQueue` ends `inbound` at stdout EOF. The dispatcher drains
already queued replies before it closes outbound admission and fails any
remaining requests. A late caller gets a rejected offer rather than waiting
forever. Shut down **outbound** to discard unsendable work; never discard
buffered **inbound** replies on normal EOF. Surface a broken writer to the
same dispatcher. Give the protocol a deadline for a live but silent worker.

`Deferred.succeed` returns false for an already-settled waiter. No lock or
check-then-set is needed. When a terminal notification separately completes
an active turn, use `Deferred.poll` after the drain to ask whether that turn
already settled. Do not maintain a parallel `TurnState` boolean:

```ts
import { Deferred, Effect, Option } from "effect"

export const finishTurn = Effect.fn("Protocol.finishTurn")(function* finishTurn(
  turn: Deferred.Deferred<string, "PrematureEOF">
) {
  if (Option.isNone(yield* Deferred.poll(turn))) {
    yield* Deferred.fail(turn, "PrematureEOF")
  }

  return yield* Deferred.await(turn)
})
```

Test a repeated ID followed by a valid second reply, a terminal notification
buffered just before EOF, cancellation while waiting, and a request after EOF.

## Rules

- Consume `handle.stdout` once. A second reader steals chunks or lines and
  breaks request correlation. Drain `handle.stderr` concurrently or configure
  it as inherited/ignored so a full pipe cannot stall the child.
- Register the one-shot `Deferred` before writing the request, and remove it on
  every exit path with `Effect.acquireUseRelease`. Bound in-flight work with a
  `Semaphore` around the request, never inside reply dispatch.
- Treat unknown and duplicate reply ids as terminal protocol noise:
  ignore them or report them, but never await, acquire, or release a permit for
  them.
- End inbound queues with `Queue.end` (or fail them with `Queue.fail`) after
  the producer stops, and drain with `Stream.fromQueue` before failing pending
  callers or closing the supervisor.
- Producer completion does not imply consumer completion. A closed pipe, child
  exit, or ended stream only closes the source; buffered values and consumer
  fibers still need to finish or be interrupted by their owning Scope.
- Own the handle, queues, reader, writer, and dispatcher with the service's
  Layer/Scope. `Layer.effect` supplies the Scope for `forkScoped`; do not
  create a nested `Effect.scoped` that closes the child while the service is
  still live.
