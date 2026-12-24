# Collections, Order, and Time

Use this for deterministic sorting, tie-breaks, validation of collections,
indexed lookup, time cutoffs, and pseudo-random selection.

Contents: [Deterministic orders and tie-breaks](#deterministic-orders-and-tie-breaks) · [DateTime.Order and exact cutoffs](#datetimeorder-and-exact-point-in-time-cutoffs) · [Unique arrays and indexed lookups](#unique-arrays-and-indexed-lookups) · [Bounded randomness](#bounded-randomness)

## Deterministic orders and tie-breaks

Compose orders from the most significant key to the least, and end with a unique
key when the result must be deterministic across inputs. `Order.combineAll`
returns the first non-zero comparison; without a unique final key, distinct
items with equal keys compare equal and their relative order depends on the
input or sort implementation.

```ts
import { Array as Arr, Order, Schema } from "effect"

export const TaskSchema = Schema.Struct({
  id: Schema.NonEmptyString,
  priority: Schema.Int,
  sequence: Schema.Int
})

export type Task = typeof TaskSchema.Type

const byPriority = Order.mapInput(Order.Number, (task: Task) => task.priority)
const bySequence = Order.mapInput(Order.Number, (task: Task) => task.sequence)
const byId = Order.mapInput(Order.String, (task: Task) => task.id)

export const taskOrder: Order.Order<Task> = Order.combineAll([
  byPriority,
  bySequence,
  byId
])

export const sortTasks = (tasks: readonly Task[]): Task[] =>
  Arr.sort(tasks, taskOrder)
```

`Order.combine` composes two orders; `Order.combineAll` composes a list.
`Order.mapInput` adapts a scalar order to a field, `Order.Struct` and
`Order.Tuple` compose keyed/tuple orders, and `Order.flip` reverses one key.
Use the same explicit tie-breaker in every sort path that must agree.

## DateTime.Order and exact point-in-time cutoffs

`DateTime.Order` compares absolute instants at epoch-millisecond resolution.
Use it for `DateTime` values, but remember that `DateTime` stores
`epochMilliseconds`; fractions finer than a millisecond are truncated when
parsed. For exact fractional-second cutoffs, validate a canonical fixed-width UTC
representation and compare it lexically, or convert it to exact integer
nanoseconds. Lexical comparison matches chronological order only for canonical,
zero-padded, same-width UTC strings; variable-width fractions such as `.5Z`
versus `.51Z` can reverse order (`Z` sorts after `1`). Normalize offsets too.

```ts test
import { it } from "@effect/vitest"
import { DateTime, Effect, Option, Order, Schema } from "effect"
import { expect } from "vitest"

const ExactInstant = Schema.String.check(
  Schema.isPattern(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{9}Z$/u),
  Schema.makeFilter((text: string) => {
    const whole = `${text.slice(0, 19)}.000Z`

    return Option.exists(DateTime.make(whole), (date) => DateTime.formatIso(date) === whole)
  })
).pipe(Schema.brand("ExactInstant"))

const parse = Schema.decodeUnknownEffect(ExactInstant)
const before = Order.isLessThan(Order.String)

it.effect("excludes the cutoff and later events in the same millisecond", () =>
  Effect.gen(function* checkCutoff() {
    const earlier = yield* parse("2026-03-01T10:00:00.123400000Z")
    const cutoff = yield* parse("2026-03-01T10:00:00.123500000Z")
    const later = yield* parse("2026-03-01T10:00:00.123999000Z")
    expect(DateTime.Order(DateTime.makeUnsafe(earlier), DateTime.makeUnsafe(later))).toBe(0)
    expect([later, cutoff, earlier].filter((value) => before(value, cutoff))).toEqual([earlier])
    expect(Schema.is(ExactInstant)("2026-02-30T10:00:00.123999000Z")).toBe(false)
  }))
```

The brand fixes nine fractional digits and `Z`; round-trip the whole second
to reject impossible dates. Sort **only** canonical values this way. For
arithmetic, add `BigInt(text.slice(20, 29))` to the whole second's epoch
milliseconds multiplied by `1_000_000n`. Never round through floating epoch
seconds first.

## Unique arrays and indexed lookups

`Schema.UniqueArray(item)` validates uniqueness using
Effect equality. It is appropriate when the item itself is the key
or when duplicates of the complete item are invalid. For a keyed index, uniqueness
of a derived key is separate: use `Schema.isUniqueKey` on key-value tuples, or a
keyed schema, before building a `HashMap`; otherwise two different items with
the same key would silently overwrite each other.

```ts
import { Effect, HashMap, Schema } from "effect"

const TagSchema = Schema.NonEmptyString.pipe(Schema.brand("Tag"))

export type Tag = typeof TagSchema.Type

export const TagListSchema = Schema.UniqueArray(TagSchema)

export type TagList = typeof TagListSchema.Type

export const decodeTags = Schema.decodeUnknownEffect(TagListSchema)

const EntryIdSchema = Schema.NonEmptyString.pipe(Schema.brand("EntryId"))

export type EntryId = typeof EntryIdSchema.Type

export class Entry extends Schema.Class<Entry, {
  readonly brand: unique symbol
}>("app/Entry")({
  label: Schema.NonEmptyString
}) {}

export const EntryRowsSchema = Schema.Array(
  Schema.Tuple([EntryIdSchema, Entry])
).check(Schema.isUniqueKey<EntryId, Entry>())

export type EntryRows = typeof EntryRowsSchema.Type

export const buildIndex = (input: Schema.Json) =>
  Schema.decodeUnknownEffect(EntryRowsSchema)(input).pipe(
    Effect.map((rows) => HashMap.fromIterable(rows))
  )
```

Build the `HashMap` once from validated entries and query it with `HashMap.get`
rather than scanning the array for each lookup. Decode the array or rows schema at
ingress; by the time the index is built, duplicate keys have already been rejected.
`HashMap.get` returns `Option`, so a missing key is explicit rather than a
thrown lookup failure.

## Bounded randomness

The installed Effect 4.2.2 API is `Random.nextIntBetween` (there is no
`intBetween` export in this version). Integer bounds are
rounded inward (`Math.ceil` for the lower bound, `Math.floor` for the upper
bound), the range is inclusive by default, and `{ halfOpen: true }` excludes the
upper bound. `Random` is a service, so `Random.withSeed` makes draws
reproducible in tests. It is pseudo-random and not for security-sensitive values;
use `SecureRandom` for tokens, keys, and identifiers that must be unpredictable.

```ts
import { Effect, Random } from "effect"

export const drawOnce = Effect.fn("Random.drawOnce")(function* drawOnce() {
  const roll = yield* Random.nextIntBetween(1, 6)
  const slot = yield* Random.nextIntBetween(0, 3, { halfOpen: true })

  return { roll, slot }
})

export const seededDraw = drawOnce().pipe(Random.withSeed("example"))

export const shuffled = Random.shuffle(["a", "b", "c"]).pipe(
  Random.withSeed("example")
)
```
