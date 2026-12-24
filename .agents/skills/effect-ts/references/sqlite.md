# SQLite

Contents: [Runtime and imports](#runtime-and-imports) · [Client lifetime and initialization](#client-lifetime-and-initialization) · [Schema-backed JSON repository](#schema-backed-json-repository) · [Transactions and units of work](#transactions-and-units-of-work) · [Backup and restore rehearsal](#backup-and-restore-rehearsal)

Use this reference for SQLite persistence under both Bun and Node, alongside
[Effect SQL](./sql.md). No SQLite driver package is installed in this
repository; the driver names below are optional integrations. Verify the
installed driver package's public exports and source before calling its
constructors or layers.

## Runtime and imports

Select the driver once in the owning package manifest with a conditional
`#sqlite` package import. The runtime condition chooses the Bun driver for Bun
processes and the Node driver otherwise:

```json
{
  "imports": {
    "#sqlite": {
      "bun": "@effect/sql-sqlite-bun/SqliteClient",
      "node": "@effect/sql-sqlite-node/SqliteClient",
      "default": "@effect/sql-sqlite-node/SqliteClient"
    }
  }
}
```

Declare both drivers in the adapter workspace when running the app on Bun
and Vitest on Node. Keep the `bun` condition first.
Do not import either driver directly from
shared domain code; put the runtime-selected import and client layer in an
application-owned adapter service. Both drivers expose the Effect SQL
`SqlClient.SqlClient` service contract, so repositories and unit-of-work code
depend only on `effect/sql` and stay portable across runtimes. Check the
installed driver's exports before wiring its layer, and keep database filenames
or URLs in validated configuration rather than hard-coded paths.

## Client lifetime and initialization

Create one SQLite client per `Layer.effect` service lifetime and reuse it for
all queries. The driver layer owns the connection and its teardown; a
repository layer that depends on `SqlClient.SqlClient` yields the shared
client in its `make` factory. Never acquire a client per query or per method
call. `Layer.effect` already supplies the Scope; Layer.scoped is obsolete
in v4. Keep short-lived clients for isolated checks and restore rehearsals.

Effect SQLite drivers share one connection through a semaphore: every
acquisition or borrow holds that semaphore, and a transaction holds it until
the transaction scope closes. Per-query client creation adds teardown overhead
and lock contention. Direct-connection work such as an export must use the
driver's scoped connection lease for that operation only; it does not justify a
new client per query.

Run connection initialization and pending migrations once after the client
layer is built and before the repository layer serves requests. Execute the
PRAGMAs before `Migrator.make` starts a transaction: foreign key enforcement
and journal mode cannot be changed inside an open transaction.

```ts
import { Effect } from "effect"
import { Migrator, SqlClient } from "effect/sql"

const migrations = Migrator.fromRecord({
  "0001_create_items": Effect.gen(function* createItems() {
    const sql = yield* SqlClient.SqlClient
    yield* sql`
      CREATE TABLE items (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        tags TEXT NOT NULL
      )
    `
  })
})

export const initializeSqlite = Effect.fn("Sqlite.initialize")(function* initializeSqlite() {
  const sql = yield* SqlClient.SqlClient
  yield* sql`PRAGMA foreign_keys = ON`
  yield* sql`PRAGMA busy_timeout = 5000`
  yield* sql`PRAGMA journal_mode = WAL`
  yield* sql`PRAGMA synchronous = NORMAL`
  yield* Migrator.make({})({ loader: migrations })
})
```

- `PRAGMA foreign_keys = ON` is per connection; don't rely on the driver's default. Enable it on
  every opened connection before migrations or requests so references,
  cascades, and delete actions are enforced; setting it inside a transaction
  has no effect on that transaction.
- `PRAGMA busy_timeout = 5000` is per connection and waits up to the given
  milliseconds for a conflicting lock instead of failing immediately with
  `SQLITE_BUSY`. Size it below request and transaction deadlines and expect
  contention from other processes or a separate reader connection; it does not
  make operations on the single shared Effect client concurrent.
- `PRAGMA journal_mode = WAL` is persistent for the database file. WAL lets
  separate connections read a committed snapshot while one writer works and
  usually improves write throughput, but it creates `-wal` and `-shm` sidecar
  files, requires a local filesystem with working shared memory, and depends on
  checkpointing. Long-lived read transactions hold a snapshot and can make the
  WAL grow; keep transactions short. In-memory databases do not use WAL. Check
  that the statement result reports `wal` before relying on WAL behavior.
- `PRAGMA synchronous = NORMAL` is per connection. With WAL it avoids an fsync
  on every commit while keeping the database consistent after an application
  crash; after an operating-system crash or power loss the most recent
  committed transactions can be lost. Use `FULL` when a committed write must
  survive power loss, and set the level on every connection.

`Migrator.make` records applied migrations in `effect_sql_migrations`, makes
migration ids unique, and runs pending migrations in a transaction. Treat
migration files as immutable once applied, run migrations before serving
requests, and avoid running `PRAGMA foreign_keys` from inside a migration.

## Schema-backed JSON repository

Use `SqlSchema` to encode typed requests and decode driver rows at runtime; a
compile-time SQL result generic is not validation. Store JSON columns as SQLite
`TEXT` and use `Schema.fromJsonString` on that field so the request encoder
writes JSON text and row decoding parses and validates it. Keep the repository
as a `Layer.effect` service over the shared `SqlClient.SqlClient`, map SQL and
schema failures to a redacted typed repository error at the boundary, and
return typed not-found errors instead of leaking driver rows.

```ts
import { Context, Effect, Layer, Redacted, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"

export const ItemIdSchema = Schema.String.pipe(Schema.brand("ItemId"))

export type ItemId = typeof ItemIdSchema.Type

export class ItemTags extends Schema.Class<
  ItemTags,
  { readonly brand: unique symbol }
>("app/ItemTags")({
  labels: Schema.Array(Schema.NonEmptyString)
}) {}

export class Item extends Schema.Class<
  Item,
  { readonly brand: unique symbol }
>("app/Item")({
  id: ItemIdSchema,
  title: Schema.NonEmptyString,
  tags: Schema.fromJsonString(ItemTags)
}) {}

export class ItemNotFound extends Schema.TaggedError<
  ItemNotFound,
  { readonly brand: unique symbol }
>()("ItemNotFound", { id: ItemIdSchema }) {}

export class ItemStorageFailed extends Schema.TaggedError<
  ItemStorageFailed,
  { readonly brand: unique symbol }
>()("ItemStorageFailed", {
  cause: Schema.Redacted(Schema.Unknown)
}) {}

const make = Effect.gen(function* makeItemRepository() {
  const sql = yield* SqlClient.SqlClient

  const addItem = SqlSchema.void({
    Request: Item,
    execute: (request) => sql`
      INSERT INTO items (id, title, tags)
      VALUES (${request.id}, ${request.title}, ${request.tags})
    `
  })

  const findItem = SqlSchema.findOneOption({
    Request: ItemIdSchema,
    Result: Item,
    execute: (id) => sql`
      SELECT id, title, tags FROM items WHERE id = ${id}
    `
  })

  const listItems = SqlSchema.findAll({
    Request: Schema.Void,
    Result: Item,
    execute: () => sql`
      SELECT id, title, tags FROM items ORDER BY id
    `
  })

  const removeItem = SqlSchema.void({
    Request: ItemIdSchema,
    execute: (id) => sql`
      DELETE FROM items WHERE id = ${id}
    `
  })

  return {
    add: Effect.fn("ItemRepository.add")(function* add(item: Item) {
      yield* addItem(item).pipe(
        Effect.mapError((cause) => ItemStorageFailed.make({ cause: Redacted.make(cause) }))
      )
    }),
    findById: Effect.fn("ItemRepository.findById")(function* findById(id: ItemId) {
      const found = yield* findItem(id).pipe(
        Effect.mapError((cause) => ItemStorageFailed.make({ cause: Redacted.make(cause) }))
      )

      return yield* Effect.fromOption(found, () => ItemNotFound.make({ id }))
    }),
    list: Effect.fn("ItemRepository.list")(function* list() {
      return yield* listItems(undefined).pipe(
        Effect.mapError((cause) => ItemStorageFailed.make({ cause: Redacted.make(cause) }))
      )
    }),
    remove: Effect.fn("ItemRepository.remove")(function* remove(id: ItemId) {
      yield* removeItem(id).pipe(
        Effect.mapError((cause) => ItemStorageFailed.make({ cause: Redacted.make(cause) }))
      )
    })
  }
})

export class ItemRepository extends Context.Service<
  ItemRepository,
  Effect.Success<typeof make>
>()("app/ItemRepository") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}
```

`Item` is the decoded model and the request and result schema: its `tags`
field is an `ItemTags` value in the domain and JSON text on the wire and in
SQLite. The repository yields the shared client in `make`, builds `SqlSchema`
operations once per service lifetime, and runs every statement through the
active `SqlClient` from context, so wrapping a call in `withTransaction` uses
the transaction connection automatically.

## Transactions and units of work

### Reads and write-locking transactions

Expose a direct `read` for ordinary queries and a `transaction` callback for
dependent mutations. On writable SQLite connections a transaction can take
the write lock **even for a SELECT**. WAL permits readers on other connections;
it does not let two callers use a single leased connection simultaneously.
A direct read on that same client waits its turn. For genuinely concurrent
snapshot reads, retain a separate read-only client with its own layer. Never
use that client for read-your-writes checks inside the transaction.

### Cross-repository UnitOfWork

Capture the same client in both repositories. The following example assumes
`entries(id, text)` and `audit_log(entry_id, action)`. Only the unit of work
can issue the write handles. Keep remote fetches outside the lock; publish
durable follow-up work by inserting an outbox row within the transaction.

```ts
import { Context, Effect, Layer, Option, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"

class Escaped extends Schema.TaggedError<Escaped, {
  readonly brand: unique symbol
}>()("Escaped", {}) {}

const Entry = Schema.Struct({ id: Schema.NonEmptyString, text: Schema.NonEmptyString })

const makeUnit = Effect.gen(function* makeUnit() {
  const sql = yield* SqlClient.SqlClient

  const makeWrites = Effect.gen(function* makeWrites() {
    const owner = yield* Effect.serviceOption(sql.transactionService)

    if (Option.isNone(owner)) {
      return yield* new Escaped()
    }

    const guard = Effect.gen(function* guard() {
      const current = yield* Effect.serviceOption(sql.transactionService)

      if (Option.isNone(current) || current.value !== owner.value) {
        return yield* new Escaped()
      }

      return yield* SqlClient.activeTransactionConnection(current.value).pipe(Effect.asVoid)
    })

    return {
      ledger: {
        append: Effect.fn("Ledger.append")((entry: typeof Entry.Type) =>
          guard.pipe(Effect.andThen(sql`INSERT INTO entries (id, text) VALUES (${entry.id}, ${entry.text})`))
        )
      },
      audit: {
        record: Effect.fn("Audit.record")((id: string) =>
          guard.pipe(Effect.andThen(sql`INSERT INTO audit_log (entry_id, action) VALUES (${id}, 'append')`))
        )
      }
    }
  })

  const find = SqlSchema.findOneOption({
    Request: Schema.String,
    Result: Entry,
    execute: (id) => sql`SELECT id, text FROM entries WHERE id = ${id}`
  })

  return {
    read: Effect.fn("UnitOfWork.read")((id: string) => find(id)),
    transaction: Effect.fn("UnitOfWork.transaction")(function* transaction<A, E>(
      use: (writes: Effect.Success<typeof makeWrites>) => Effect.Effect<A, E>
    ) {
      return yield* sql.withTransaction(makeWrites.pipe(Effect.flatMap(use)))
    })
  }
})

export class UnitOfWork extends Context.Service<
  UnitOfWork, Effect.Success<typeof makeUnit>
>()("app/UnitOfWork") {
  static readonly make = makeUnit
  static readonly layer = Layer.effect(this, this.make)
}

export const appendWithAudit = Effect.fn("Entries.appendWithAudit")(function* appendWithAudit(
  entry: typeof Entry.Type
) {
  const unit = yield* UnitOfWork
  yield* unit.transaction(({ ledger, audit }) =>
    ledger.append(entry).pipe(Effect.andThen(audit.record(entry.id)))
  )
})
```

### Transaction-escape guard

There are two escape paths. A fork can inherit an **ended** transaction;
Effect SQL checks its lifetime. A saved closure called later can instead
have **no** transaction or a different one, silently using autocommit or the
wrong unit of work. Check the originating client's transaction tuple **at
execution**, before each write. This strict identity check also rejects a
different savepoint; create fresh handles at that level. Join all children
before returning. `sql.afterCommit` runs short notifications after the
outermost commit, never after rollback; it is not durable delivery.

Force the audit insert to fail after ledger success, then repeat with
interruption. Assert neither row survives. Save an append effect and run it
after the callback and inside a second transaction: both must fail before
SQL executes. Count acquisitions across repeated reads and commits (one per
layer lifetime), and prove a separate WAL reader sees only committed data.
## Backup and restore rehearsal

A WAL database is not just the main file: committed pages can still be in the
`-wal` sidecar until a checkpoint, and the `-shm` file holds shared-memory
state. Copying only the main file, or copying files while connections are open,
can produce a backup that is missing committed transactions or is torn. Prefer
SQLite's online backup path: `VACUUM INTO` (SQLite 3.27 or newer; verify the
runtime's SQLite version) writes a transactionally consistent, compacted
single-file copy in a separate database, including committed WAL content. It
must run outside a transaction. SQLite accepts a missing or empty file;
use a new private directory instead of racing an existence check. If you use
the driver's online backup API or a checkpoint-plus-copy procedure instead,
verify the installed driver and runtime support and still verify the result;
`PRAGMA wal_checkpoint(TRUNCATE)` only succeeds cleanly when no writer or reader
prevents checkpointing.

Back up to a new path in the backup directory, then verify the backup by opening
it with a fresh connection, not by trusting that the copy command returned:

```ts
import { Effect, FileSystem, Path, Redacted, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"

export class BackupFailed extends Schema.TaggedError<
  BackupFailed,
  { readonly brand: unique symbol }
>()("BackupFailed", {
  operation: Schema.Literals(["prepare", "vacuum", "verify"]),
  cause: Schema.Redacted(Schema.Unknown)
}) {}

export const backupSqlite = Effect.fn("Sqlite.backup")(function* backupSqlite(parent: string) {
  const sql = yield* SqlClient.SqlClient
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path

  const dir = yield* fs.makeTempDirectory({ directory: parent }).pipe(
    Effect.mapError((cause) => BackupFailed.make({ operation: "prepare", cause: Redacted.make(cause) }))
  )

  const backupPath = path.join(dir, "snapshot.sqlite")
  yield* sql`VACUUM INTO ${backupPath}`.pipe(
    Effect.mapError((cause) => BackupFailed.make({ operation: "vacuum", cause: Redacted.make(cause) }))
  )

  return backupPath
})

export const verifySqlite = Effect.fn("Sqlite.verify")(function* verifySqlite() {
  const sql = yield* SqlClient.SqlClient

  const integrity = SqlSchema.findOne({
    Request: Schema.Void,
    Result: Schema.Struct({ integrity_check: Schema.Literal("ok") }),
    execute: () => sql`PRAGMA integrity_check`
  })

  const violations = SqlSchema.findAll({
    Request: Schema.Void,
    Result: Schema.Struct({ table: Schema.String }),
    execute: () => sql`PRAGMA foreign_key_check`
  })

  yield* integrity(undefined).pipe(
    Effect.mapError((cause) => BackupFailed.make({ operation: "verify", cause: Redacted.make(cause) }))
  )

  yield* violations(undefined).pipe(
    Effect.mapError((cause) => BackupFailed.make({ operation: "verify", cause: Redacted.make(cause) })),
    Effect.filterOrFail(
      (rows) => rows.length === 0,
      (rows) => BackupFailed.make({ operation: "verify", cause: Redacted.make(rows) })
    ),
    Effect.asVoid
  )
})
```

Keep this path private until verification. Reclaim incomplete staging directories
on failure or restart. `verifySqlite` must run
against the backup itself through a fresh `SqlClient` layer. The restore
rehearsal then proves the complete recovery path:

1. Run `verifySqlite` on the backup over a fresh connection. Require
   `PRAGMA integrity_check` to return exactly `ok` and `PRAGMA foreign_key_check`
   to return no rows; a non-`ok` result or any violation fails the backup.
2. Check the migration history table reaches the expected latest id and name,
   and run a representative read query against the restored snapshot.
3. Restore the backup into a fresh disposable temporary path, for example a
   scoped temporary directory from the platform `FileSystem` service, rather
   than over the live database. Use a fresh restored path so no stale `-wal` or
   `-shm` sidecars from an older file remain. Open the restored copy with a
   fresh runtime layer selected by `#sqlite`, run `verifySqlite`, run pending
   migrations or assert none are pending, and run the representative read and
   schema check. Remove the temporary directory with its scope when finished,
   including sidecar files.
4. Record the verification result and restore time. A backup is not verified
   merely because the file exists or has a plausible size.
