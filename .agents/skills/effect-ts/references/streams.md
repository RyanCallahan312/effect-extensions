# Streams

Read this whenever implementation uses `Stream`. A `Stream<A, E, R>` is lazy and
pull-based: a `run*` destructor starts acquisition, demand, and finalization.
Keep data streaming until the consumer boundary; do not collect just to use array
helpers. Use [scheduling](./scheduling.md) for a repeated effect with no emitted
values.

## Sources and transforms

| Need | API |
|---|---|
| Effect, iterable, async iterable | `fromEffect`, `fromIterable`, `fromAsyncIterable` |
| Polling or ticks | `fromEffectSchedule`, `fromSchedule` |
| Paginated pull API | `paginate` |
| Callback/event boundary | `callback` |
| Queue or PubSub | `fromQueue`, `fromPubSub` |

Map foreign failures to domain errors at the source and keep reader/socket opening
lazy. `paginate` fetches only on downstream demand; terminate with
`Option.none()` and reject non-advancing cursors that could loop forever.

- `map` / `filter`: pure work.
- `mapEffect`: one effectful result per input.
- `flatMap`: zero or more streamed outputs per input.
- `decodeText`, `splitLines`, and `pipeThroughChannel`: incremental body parsing.
- `mapError`, `catchTag`, and `catch`: typed stream error handling.

Finite `concurrency` is opt-in. `mapEffect` preserves input order unless
`unordered: true`. Concurrent `flatMap` merges inner outputs as they arrive,
potentially interleaving values even from inner streams that never complete.
Do not use `"unbounded"` for remote calls or user-controlled input.

## Backpressure, fan-out, and lifecycle

Natural pull demand is backpressure. `Stream.buffer` decouples producer and
consumer rates and can improve throughput by overlapping asynchronous producer
and consumer work, though it cannot eliminate a sustained bottleneck.
Choose finite capacity and default `"suspend"`
for lossless work; use `"dropping"` or `"sliding"` only when loss is product
semantics. Unbounded buffers risk memory exhaustion.

Keep subscriptions within their owning Scope. Choose fan-out by when consumers join:

- For a fixed group that needs every element from the start, use
  `Stream.broadcastN(source, { n: 2, capacity: 16, strategy: "suspend" })`.
  It registers all `n` subscriptions before starting upstream. Consume the
  returned streams concurrently so a full buffer cannot stall the group.
- Use `Stream.broadcast` for scoped multicast when subscribers may join later.
  `capacity` and `strategy` control buffering for active subscribers. Late
  subscribers miss earlier emissions unless you set `replay` to retain a tail.
- `Stream.share` starts upstream on the first subscription and shares it across
  overlapping subscriptions. After the last subscriber exits, a later subscriber
  can restart upstream unless it returns within `idleTimeToLive`.

Callback producers must register and unregister in `Effect.acquireRelease` and
choose a bounded `bufferSize`. Wrapping a push source does not make it safely
pull-based. Long-lived consumers belong in their owning Layer and run with
`Effect.forkScoped`.

Producer completion does not imply consumer completion. A source end, process
exit, or `Queue.end` only closes the producer; buffered values and consumer
fibers still need to drain or be interrupted by their owning Scope. End inbound
queues gracefully and drain `Stream.fromQueue` before failing pending callers or declaring
work complete. See [subprocess protocols](./subprocess-protocols.md).

## Consume at the boundary

| Goal | Destructor |
|---|---|
| Per-value effects | `runForEach` |
| Drain | `runDrain` |
| Reduce | `runFold` / `runFoldEffect` |
| Known small finite result | `runCollect` |
| Reusable consumer protocol | `run` with `Sink` |

Use `Stream.take` before `Stream.runCollect` for a hard element limit. For an
overall deadline, apply `Effect.timeout` to the consumption effect.
`Stream.timeout` only ends the stream after inactivity: a continuously emitting
infinite stream can still accumulate indefinitely in `runCollect`.
Handle typed failures before exposing native `ReadableStream` / async-iterable
boundaries, where `E` becomes rejected reads or thrown iteration errors.

For a useful stream tracing boundary, attach definition-site `Stream.withSpan`
covering its full lazy pipeline. Do not use `Effect.withSpan`
as a substitute or defer the Stream span to the caller.

`catchCauseIf` is for an explicit stream-supervision boundary only. Item-level
expected failures use typed recovery; defects and interruption remain visible to
the owner unless its supervision policy says otherwise.

Read installed `effect/ai-docs/src/03_stream/` for source and consumer examples.
