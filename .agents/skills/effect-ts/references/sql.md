# Effect SQL and Drizzle

Contents: [Choose](#choose) · [Rules](#rules) · [Do not](#do-not) · [Encode and decode JSON rows](#encode-and-decode-json-rows)

Read this only for `effect/sql`, `@effect/sql-pg`, or Effect-native
Drizzle. For SQLite persistence under Bun and Node, see [SQLite](./sqlite.md).
Inspect installed source before using an unfamiliar API. No SQL driver
or Drizzle package is currently installed in this repository.

## Choose

- Put driver and pool wiring behind an application-owned service, not inside
  reusable domain libraries.
- For SQLite, verify driver imports, PRAGMAs, WAL transactions, backup
  rehearsal, and cross-repository units of work in [SQLite](./sqlite.md).
- Use yieldable Effect-native Drizzle builders only if a compatible integration
  is installed; do not assume ordinary Drizzle builders are Effect-native.
- Use `SqlClient.SqlClient` for driver-agnostic raw SQL. Tagged-template values
  are parameters; use `sql("identifier")` only for an escaped identifier.
- Use `SqlSchema.findAll`, `findOne`, or `findOneOption` when raw driver rows
  need runtime Schema decoding. A SQL result generic is not runtime validation.
- Use `sql.withTransaction` for one domain operation spanning statements, after
  confirming its driver support and retry semantics.

## Rules

- Map `SqlError` and Effect Drizzle errors to typed domain errors at the
  repository boundary; retain the original cause only as safe diagnostics.
- Retry only classified, retryable failures where the whole transaction is safe
  to repeat. Design external writes and messages for idempotency instead.
- Let the Layer own client and pool acquisition and teardown: retain one
  client per `Layer.effect` service scope, reuse it for the layer's lifetime,
  never acquire a client per query or per call, and close it with the layer's
  Scope. In v4 this replaces the old Layer.scoped constructor. Keep connection URLs and passwords `Redacted` / `Config.Redacted`.
- Use parameterization by default. `sql.unsafe` and `sql.literal` require
  trusted, non-user-controlled SQL text.

## Do not

- Do not wrap Effect-native Drizzle builders in `Promise`, `tryPromise`, or an
  ambient database client.
- Do not assume driver or Drizzle Layer constructors without checking their
  own installed version and public exports.
- Do not treat compile-time row types as a trust boundary.

## Encode and decode JSON rows

Pass JSON-backed columns through `Schema.fromJsonString` in both the request
and result schemas so the request encoder binds JSON text and the result decoder
parses unknown driver rows at runtime. Validate decoded rows at the repository
boundary instead of treating a SQL result generic as validation.

```ts test
import { it } from "@effect/vitest"
import { Effect, Schema } from "effect"
import { SqlSchema } from "effect/sql"
import { expect } from "vitest"

export const LabelsSchema = Schema.Struct({
  labels: Schema.Array(Schema.NonEmptyString)
})

export const NoteSchema = Schema.Struct({
  id: Schema.String,
  labels: Schema.fromJsonString(LabelsSchema)
})

export const roundTripJson = (
  captured: { readonly id: string; readonly labels: string }[]
) =>
  SqlSchema.findAll({
    Request: NoteSchema,
    Result: NoteSchema,
    execute: (request) => {
      captured.push(request)

      return Effect.succeed([request])
    }
  })

it.effect("encodes JSON request text and decodes stored JSON rows", () =>
  Effect.gen(function* checkJsonRoundTrip() {
    const captured: { readonly id: string; readonly labels: string }[] = []
    const findAll = roundTripJson(captured)

    const rows = yield* findAll({
      id: "note-1",
      labels: { labels: ["alpha", "beta"] }
    })

    expect(captured[0]?.labels).toBe('{"labels":["alpha","beta"]}')
    expect(rows[0]?.labels).toEqual({ labels: ["alpha", "beta"] })
  }))
```

The test stubs `execute` so it runs without a driver while still sending the
request through `SqlSchema` encoding and the returned row through result
decoding; a real query binds the encoded JSON text and returns SQLite `TEXT`
columns.

Pinned starting points:

- `node_modules/effect/src/sql/SqlClient.ts`
- `node_modules/effect/src/sql/SqlSchema.ts`
- `node_modules/effect/src/sql/SqlError.ts`
- The installed driver package's `src/` and `package.json`, when added.
