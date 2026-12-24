# Data boundaries

Contents: [Atomic file publication](#publish-a-file-atomically) · [Filesystem + SQL](#filesystem--sql-compensation) · [Storage and public schemas](#derive-database-and-public-schemas) · [Shared configuration](#share-validated-configuration) · [HTTP errors](#give-a-repeated-failure-one-http-representation)

## Publish a file atomically

Use this when concurrent readers must see a complete file, or when concurrent
creators must agree which one won. Put staging on the destination filesystem.
For create-only writes, reject code that checks existence before writing or
falls back to overwriting after a link error. For replacement, check whether
the caller permits the last writer to win. A rename cannot enforce a version
precondition. Use a lock or a version-checked store if losing an update is
unacceptable.

```ts test
import * as BunServices from "@effect/platform-bun/BunServices"
import { it } from "@effect/vitest"
import { Effect, FileSystem, Path, Schema } from "effect"
import { expect } from "vitest"

const PublishMode = Schema.Literals(["create", "replace"])
const isCreate = Schema.is(Schema.Literal("create"))

export const publishText = Effect.fn("Files.publishText")(function* publishText(
  target: string,
  contents: string,
  mode: typeof PublishMode.Type
) {
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path

  const staged = yield* fs.makeTempFileScoped({
    directory: path.dirname(target),
    prefix: ".publish-"
  })

  yield* fs.writeFileString(staged, contents)

  if (isCreate(mode)) {
    yield* fs.link(staged, target)

    return
  }

  const previous = yield* fs.stat(target)
  yield* fs.chmod(staged, previous.mode)
  yield* fs.rename(staged, target)
}, Effect.scoped)

it.effect("publishes exactly one creator's bytes and clears staging", () =>
  Effect.gen(function* checkPublication() {
    const fs = yield* FileSystem.FileSystem
    const path = yield* Path.Path
    const dir = yield* fs.makeTempDirectoryScoped()
    const target = path.join(dir, "result.txt")

    const winners = yield* Effect.forEach(["first", "second"], (body) =>
      publishText(target, body, "create").pipe(
        Effect.as(body),
        Effect.catchReason("PlatformError", "AlreadyExists", () => Effect.succeed(null))
      ), { concurrency: 2 })

    expect(winners.filter((winner) => winner !== null)).toEqual([yield* fs.readFileString(target)])
    yield* publishText(target, "replacement", "replace")
    expect(yield* fs.readFileString(target)).toBe("replacement")
    expect(yield* fs.readDirectory(dir)).toEqual(["result.txt"])
  }).pipe(Effect.provide(BunServices.layer)))
```

Hard linking publishes under a new name and fails with `AlreadyExists` when
another writer wins. Preserve that distinction for callers. The replacement
branch assumes an existing target and preserves its mode bits. Verify that the
target filesystem supports hard links or atomic replacement as appropriate.
The scope removes staging on success, failure or interruption. Power-loss
durability needs separate synchronization guarantees.
For cancellation-sensitive writers, gate the operation before publication,
interrupt it, and assert that the previous contents survive and staging is gone.

### Own the directory and commit point

For a multi-file artifact, acquire a **new** private directory exclusively
(non-recursive creation or `makeTempDirectory` under a trusted parent).
Never adopt an existing directory on collision. Only the acquiring writer
may clean it up. Write and close the payload first; readers recognize the
directory only once its metadata has been renamed into place.

```ts
import { Effect, FileSystem, Path } from "effect"

export const publishArtifact = Effect.fn("Artifacts.publish")(function* publishArtifact(
  parent: string, body: string
) {
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path
  let committed = false

  return yield* Effect.acquireUseRelease(
    fs.makeTempDirectory({ directory: parent }),
    (dir) => Effect.gen(function* publish() {
      const staged = path.join(dir, ".pending")
      yield* fs.writeFileString(path.join(dir, "body.txt"), body)
      yield* fs.writeFileString(staged, "body.txt")
      yield* Effect.uninterruptible(
        fs.rename(staged, path.join(dir, "manifest")).pipe(
          Effect.tap(() => Effect.sync(() => {
            committed = true
          }))
        )
      )

      return dir
    }),
    (dir) => committed ? Effect.void : fs.remove(dir, { recursive: true })
  )
})
```

Rename and the in-memory `committed` transition are one uninterruptible step.
Never infer commit from a post-publish `exists` or `stat` probe: a transient
read failure could otherwise delete a published artifact. Gate cancellation
on both sides of the rename; only pre-commit interruption may remove bytes.

## Filesystem + SQL compensation

If a database row publishes the file, SQL rollback cannot undo a file write.
Stage under an exclusive directory outside the write lock. The following
outermost operation assumes a private parent and a table
`artifacts(id TEXT PRIMARY KEY, location TEXT NOT NULL)`; use a client with
Effect's transaction support.

```ts
import { Effect, Exit, FileSystem, Option, Path, Schema } from "effect"
import { SqlClient } from "effect/sql"

class NestedWrite extends Schema.TaggedError<NestedWrite, {
  readonly brand: unique symbol
}>()("NestedWrite", {}) {}

export const stagedTransaction = Effect.fn("Artifacts.stagedTransaction")(function* stagedTransaction(
  parent: string, id: string, body: string
) {
  const sql = yield* SqlClient.SqlClient
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path

  if (Option.isSome(yield* Effect.serviceOption(sql.transactionService))) {
    return yield* new NestedWrite()
  }

  let mayCommit = false

  return yield* Effect.acquireUseRelease(
    fs.makeTempDirectory({ directory: parent }),
    (dir) => Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* stage() {
        const file = path.join(dir, "body.txt")
        yield* restore(fs.writeFileString(file, body))
        yield* sql.withTransaction(Effect.gen(function* insert() {
          yield* restore(sql`INSERT INTO artifacts (id, location) VALUES (${id}, ${file})`)
          mayCommit = true
        }))

        return file
      })
    ),
    (dir, exit) => {
      if (Exit.isSuccess(exit) || mayCommit) {
        return Effect.void
      }

      return fs.remove(dir, { recursive: true })
    }
  )
})
```

Keep writes interruptible; mask the handoff to commit. A failure during
staging or insertion removes only this attempt's directory. Once the body
returns, a lost commit acknowledgement is ambiguous: retain those bytes for
reconciliation. A savepoint is not a final commit, hence the nesting guard.
Use `sql.afterCommit` for short in-process notifications, not durable work.
For replacement, record superseded paths in a cleanup table in the same
transaction and delete only after commit and a reference check. Never let a
failed cleanup trigger a blind replay of a committed mutation.

This is compensation, not crash atomicity. On restart reconcile stale private
directories against authoritative rows and the cleanup table, excluding
active writers. Exercise a duplicate ID, interruption during staging, and a
lost acknowledgement; verify the previously referenced bytes always survive.

## Derive database and public schemas

Use field variants when several representations of one record share validation
but have different field visibility. Keep private fields on an explicit list of
allowed variants so a new public variant cannot include them by default. These
schemas describe storage and wire shapes; keep the branded domain model in its
owning slice.

```ts test
import { it } from "@effect/vitest"
import { Effect, Schema } from "effect"
import { VariantSchema } from "effect/schema"
import { expect } from "vitest"

const views = VariantSchema.make({
  variants: ["row", "insert", "public"],
  defaultVariant: "row"
})

const user = views.Struct({
  id: Schema.String.pipe(views.FieldOnly(["row", "public"])),
  name: Schema.NonEmptyString,
  passwordHash: Schema.String.pipe(views.FieldOnly(["row", "insert"]))
})

export const UserRow = views.extract(user, "row")
export const UserInsert = views.extract(user, "insert")
export const PublicUser = views.extract(user, "public")

export const toPublicPayload = (row: typeof UserRow.Type) =>
  Schema.encodeEffect(PublicUser)(row)

it.effect("publishes only public fields from an actual stored row", () =>
  Effect.gen(function* checkPayload() {
    const row = { id: "u1", name: "Ada", passwordHash: "private-fixture" }
    const payload = yield* toPublicPayload(row)
    expect(payload).toEqual({ id: "u1", name: "Ada" })
  }))
```

Send the encoded result. A TypeScript annotation on the original row leaves its
password hash present at runtime. Check the serialized keys, including absence
of private fields. A public schema that is never used by the response writer
cannot protect that response. A new private field needs an explicit set of
allowed variants. For an insert contract that rejects server-generated IDs,
set `onExcessProperty` to `"error"` when decoding the input. Effect 4.2.2
marks `VariantSchema` unstable. Verify its API on upgrades.

## Share validated configuration

Use a common recipe when packages, deployment scripts and runtime code agree
on some settings while each package owns its own credentials.

```ts test
import { it } from "@effect/vitest"
import { Config, ConfigProvider, Context, Effect, Layer, Redacted, Schema } from "effect"
import { expect } from "vitest"

const invalidSetting = (key: string) =>
  Config.orElse(() =>
    Config.fail(new ConfigProvider.SourceError({ message: `Invalid configuration: ${key}` }))
  )

const shared = {
  stage: Config.Literals(["dev", "production"], "STAGE").pipe(invalidSetting("STAGE")),
  telemetryEndpoint: Config.URL("OTEL_ENDPOINT").pipe(invalidSetting("OTEL_ENDPOINT"))
}

export const sharedSettings = Config.all(shared)

const make = Config.all({
  ...shared,
  apiKey: Config.schema(Schema.Redacted(Schema.NonEmptyString), "PAYMENT_API_KEY").pipe(
    invalidSetting("PAYMENT_API_KEY")
  )
})

export class PaymentSettings extends Context.Service<PaymentSettings, Effect.Success<typeof make>>()(
  "app/payments/PaymentSettings"
) {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}

const using = (values: Record<string, string>) => Effect.provideService(
  ConfigProvider.ConfigProvider, ConfigProvider.fromUnknown(values)
)

it.effect("validates service-specific configuration before startup", () =>
  Effect.gen(function* checkSettings() {
    const env = { STAGE: "dev", OTEL_ENDPOINT: "https://telemetry.example.test" }

    const boot = Effect.provide(PaymentSettings, PaymentSettings.layer)
    expect((yield* sharedSettings.pipe(using(env))).stage).toBe("dev")
    const configured = { ...env, PAYMENT_API_KEY: "private-fixture" }

    for (const [key, invalid] of [
      ["PAYMENT_API_KEY", env],
      ["STAGE", { ...configured, STAGE: "private-stage" }],
      ["OTEL_ENDPOINT", { ...configured, OTEL_ENDPOINT: "private-url" }],
      ["PAYMENT_API_KEY", { ...configured, PAYMENT_API_KEY: "" }]
    ] as const) {
      const failure = yield* Effect.flip(boot.pipe(using(invalid)))
      expect(String(failure)).toContain(key)
      expect(String(failure)).not.toContain("private-")
      expect(JSON.stringify(failure)).not.toContain("private-")
    }

    const settings = yield* boot.pipe(using(configured))
    expect(Redacted.isRedacted(settings.apiKey)).toBe(true)
    expect(JSON.stringify(settings)).not.toContain(configured.PAYMENT_API_KEY)
  }))
```

Resolve the package recipe at startup or against a deployment-specific
`ConfigProvider`. Unrelated services can consume the shared recipe without
requesting the payment key. An invalid stage, URL or required credential must
fail startup for its owner. A broad fallback can conceal malformed values.
Keep credentials redacted until the adapter uses them. See [configuration
masking](./config.md#secret-injection-and-error-masking) for provider errors.

## Give a repeated failure one HTTP representation

Use this when a typed failure has one stable HTTP meaning across routes.
For a raw router, implement the response protocol on an HTTP-facing error.
For a schema-declared API, specify the endpoint error and its status so
typed clients and the generated API specification use the same contract. The
HTTP API and response protocol shown here are marked unstable in Effect 4.2.2.

```ts test
import { it } from "@effect/vitest"
import { Effect, Redacted, Schema } from "effect"
import type { HttpBody } from "effect/http"
import { HttpServerRespondable, HttpServerResponse } from "effect/http"
import { HttpApi, HttpApiEndpoint, HttpApiGroup, OpenApi } from "effect/http-api"
import { expect } from "vitest"

class InvalidResponse extends Schema.TaggedError<InvalidResponse, {
  readonly brand: unique symbol
}>()("InvalidResponse", { cause: Schema.Redacted(Schema.Unknown) }) {}

const missingStatus = 404

export class InvoiceMissing extends Schema.TaggedError<InvoiceMissing, {
  readonly brand: unique symbol
}>()(
  "InvoiceMissing", { id: Schema.String }, { httpApiStatus: missingStatus }
) implements HttpServerRespondable.Respondable {
  [HttpServerRespondable.symbol](): Effect.Effect<
    HttpServerResponse.HttpServerResponse, HttpBody.HttpBodyError
  > {
    return HttpServerResponse.schemaJson(InvoiceMissing)(this, { status: missingStatus })
  }
}

export const getInvoice = HttpApiEndpoint.get("getInvoice", "/invoices/:id", {
  params: { id: Schema.String },
  success: Schema.Struct({ id: Schema.String }),
  error: InvoiceMissing
})

it.effect("serves and documents the missing-invoice response", () =>
  Effect.gen(function* checkResponse() {
    const failure = new InvoiceMissing({ id: "i1" })
    const response = yield* HttpServerRespondable.toResponse(failure)
    const wire = HttpServerResponse.toWeb(response)
    expect(wire.status).toBe(404)

    const body = yield* Effect.tryPromise({
      try: wire.json.bind(wire),
      catch: (cause) => InvalidResponse.make({ cause: Redacted.make(cause) })
    })

    expect(body).toEqual(yield* Schema.encodeEffect(InvoiceMissing)(failure))
    const api = HttpApi.make("test").add(HttpApiGroup.make("invoices").add(getInvoice))
    const operation = OpenApi.fromApi(api).paths["/invoices/{id}"]?.get
    expect(operation?.responses[wire.status]).toBeDefined()
  }))
```

Let handlers propagate the typed failure. If a domain error needs different
representations in different transports, map it at the HTTP boundary.
Reject a catch-all that turns database outages or defects into this 404.
Reporting is a separate policy. Reserve `ErrorReporter.ignore` for expected
failures that every reporter should suppress.
