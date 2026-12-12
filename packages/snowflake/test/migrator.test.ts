import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Redacted,
  Tracer,
} from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";

import { layerWithHttpClient as sqlApiLayer } from "../src/client.ts";
import {
  audit,
  fromRecord,
  latestMigration,
  MigrationError,
  run,
} from "../src/migrator.ts";
import { poolLayerWithHttpClient } from "../src/session-sql.ts";
import type { SnowflakeResultCodecs } from "../src/values.ts";

const LAST = 'SELECT TO_VARCHAR("MIGRATION_ID")';
const READ_LOCK = 'SELECT TO_VARCHAR("ID")';
const ledgerColumns = ["MIGRATION_ID", "NAME", "CREATED_AT"];

const AUDIT =
  'SELECT TO_VARCHAR("MIGRATION_ID") AS "MIGRATION_ID", "NAME" FROM';

interface Query {
  readonly token: string;
  readonly sql: string;
}

const replay = (
  existing: [number, string][] = [],
  options: {
    readonly latestArrow?: string;
    readonly missingLedger?: boolean;
    readonly resultCodecs?: SnowflakeResultCodecs;
  } = {}
) => {
  const statements: Query[] = [];
  const ledger = [...existing];
  const objects = new Set<string>();
  const activeTransactions = new Set<string>();
  let createdLock = existing.length > 0;
  let owner: string | null = null;
  let logins = 0;
  let expiresAt = 0;
  let now = 0;

  // oxlint-disable-next-line eslint/complexity -- Explicit protocol replay for each statement.
  const fetch: typeof globalThis.fetch = async (input, init) => {
    const url = new URL(String(input));

    if (url.pathname === "/session/v1/login-request") {
      logins += 1;

      return Response.json({
        data: { token: `session-${logins}` },
        success: true,
      });
    }

    if (url.pathname === "/session") {
      return Response.json({ success: true });
    }

    assert.equal(url.pathname, "/queries/v1/query-request");
    const raw = await new Request(url, init).json();
    const sql: string = raw.sqlText;

    // SAFETY: The request encoder serializes bindings as indexed value records.
    const params: string[] = Object.values(
      (raw.bindings ?? {}) as Record<string, { readonly value: string }>
    ).map(({ value }) => value);

    const token = new Headers(init?.headers).get("authorization");
    assert.ok(token);
    statements.push({ sql, token });

    const result = (
      names: readonly string[],
      rows: readonly (readonly (string | null)[])[],
      columns: readonly {
        name: string;
        type: string;
        precision?: number;
        scale?: number;
      }[] = names.map((name) => ({ name, type: "text" }))
    ) =>
      Response.json({
        data: {
          queryId: `q-${statements.length}`,
          queryResultFormat: "json",
          rowset: rows,
          rowtype: columns,
          total: rows.length,
        },
        success: true,
      });

    if (sql === "BEGIN TRANSACTION") {
      assert.equal(activeTransactions.has(token), false);
      activeTransactions.add(token);
    } else if (sql === "COMMIT" || sql === "ROLLBACK") {
      assert.equal(activeTransactions.delete(token), true);
    } else if (
      sql.startsWith(
        'CREATE TABLE IF NOT EXISTS "BOOK"."MIGRATIONS_LOCK" AS SELECT'
      )
    ) {
      createdLock = true;
    } else if (
      sql.startsWith('CREATE TABLE IF NOT EXISTS "BOOK"."MIGRATIONS"')
    ) {
      assert.equal(activeTransactions.has(token), false);
    } else if (
      sql.startsWith('UPDATE "BOOK"."MIGRATIONS_LOCK" SET "OWNER" = ?')
    ) {
      assert.ok(createdLock && activeTransactions.has(token));

      if (owner === null || expiresAt <= now) {
        owner = params[0] ?? null;
        expiresAt = now + Number(params[1]);
      }
    } else if (
      sql.startsWith('UPDATE "BOOK"."MIGRATIONS_LOCK" SET "EXPIRES_AT"')
    ) {
      assert.ok(activeTransactions.has(token));

      if (owner === params[1] && expiresAt > now) {
        expiresAt = now + Number(params[0]);
      }
    } else if (
      sql.startsWith('UPDATE "BOOK"."MIGRATIONS_LOCK" SET "OWNER" = NULL')
    ) {
      assert.ok(activeTransactions.has(token));

      if (owner === params[0]) {
        owner = null;
      }
    } else if (sql.startsWith(READ_LOCK)) {
      assert.ok(activeTransactions.has(token));

      return result(["ID", "OWNER"], [["1", expiresAt > now ? owner : null]]);
    } else if (sql.startsWith(AUDIT)) {
      if (options.missingLedger === true) {
        return Response.json({
          code: "002003",
          data: { sqlState: "42S02" },
          message: "private Snowflake error",
          success: false,
        });
      }

      return result(
        ledgerColumns.slice(0, 2),
        ledger.map(([id, name]) => [String(id), name])
      );
    } else if (sql.startsWith(LAST)) {
      const latest = ledger.at(-1);

      if (options.latestArrow !== undefined) {
        return Response.json({
          data: {
            queryId: `q-${statements.length}`,
            queryResultFormat: "arrow",
            rowsetBase64: options.latestArrow,
            rowtype: ledgerColumns.map((name) => ({ name, type: "text" })),
            total: 1,
          },
          success: true,
        });
      }

      return result(
        ledgerColumns,
        latest === undefined
          ? []
          : [[String(latest[0]), latest[1], "1700000000000"]]
      );
    } else if (sql.startsWith('INSERT INTO "BOOK"."MIGRATIONS"')) {
      assert.ok(activeTransactions.has(token));
      assert.ok(owner !== null && expiresAt > now);
      assert.ok(params[1]);
      ledger.push([Number(params[0]), params[1]]);
    } else if (sql === "SELECT ID, AMOUNT FROM ORDERS WHERE ID = ?") {
      assert.deepEqual(params, ["9007199254740993"]);

      return result(
        [],
        [["9007199254740993", "9007199254740993.1250"]],
        [
          { name: "ID", precision: 38, scale: 0, type: "fixed" },
          { name: "AMOUNT", precision: 38, scale: 4, type: "fixed" },
        ]
      );
    } else if (sql === "SELECT 'body' AS VALUE") {
      return result(["VALUE"], [["body"]]);
    } else if (sql.startsWith("CREATE TABLE IF NOT EXISTS FIXTURE_")) {
      assert.equal(activeTransactions.has(token), false);
      objects.add(sql);
    } else {
      assert.fail(`Unexpected SQL: ${sql}`);
    }

    return result([], []);
  };

  const http = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch))
  );

  const layer = poolLayerWithHttpClient(
    {
      account: "fixture",
      ...(options.resultCodecs !== undefined && {
        resultCodecs: options.resultCodecs,
      }),
      token: Redacted.make("fixture"),
      transformQueryNames: (name) => name.toLowerCase(),
      transformResultNames: (name) => name.toLowerCase(),
      username: "fixture",
    },
    { maxConnections: 2 }
  ).pipe(Layer.provide(http));

  return {
    advance: (seconds: number) => {
      now += seconds;
    },
    layer,
    ledger,
    objects,
    statements,
  };
};

const create = (object: string) =>
  SqlClient.use((sql) =>
    sql
      .unsafe(`CREATE TABLE IF NOT EXISTS FIXTURE_${object} (ID INT)`)
      .pipe(Effect.asVoid)
  );

const table = "book.migrations";

test("applies custom loaders in numeric order and reads the existing tracking shape", async () => {
  const { layer, ledger, statements } = replay();
  const spans: Tracer.NativeSpan[] = [];

  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  const loader = Effect.succeed([
    [20, "late", Effect.succeed(create("LATE"))],
    [2, "early", Effect.succeed(create("EARLY"))],
  ] as const);

  await Effect.runPromise(
    Effect.gen(function* applyInOrder() {
      assert.deepEqual(yield* run({ loader, table }), [
        [2, "early"],
        [20, "late"],
      ]);
      assert.deepEqual(yield* run({ loader, table }), []);
      assert.deepEqual(Option.getOrThrow(yield* latestMigration({ table })), {
        createdAt: new Date(1_700_000_000_000),
        id: 20,
        name: "late",
      });
    }).pipe(Effect.provide(layer), Effect.withTracer(tracer))
  );

  assert.deepEqual(ledger, [
    [2, "early"],
    [20, "late"],
  ]);

  const migrationSpans = spans.filter(
    ({ name }) => name === "Snowflake.Migrator.apply"
  );

  assert.deepEqual(
    migrationSpans.map(({ attributes }) =>
      attributes.get("snowflake.migration.id")
    ),
    [2, 20]
  );
  assert.ok(
    migrationSpans.every(({ attributes }) =>
      [...attributes.values()].every(
        (value) => value !== "early" && value !== "late"
      )
    )
  );

  assert.deepEqual(
    statements
      .filter(({ sql }) =>
        sql.startsWith("CREATE TABLE IF NOT EXISTS FIXTURE_")
      )
      .map(({ sql }) => sql),
    [
      "CREATE TABLE IF NOT EXISTS FIXTURE_EARLY (ID INT)",
      "CREATE TABLE IF NOT EXISTS FIXTURE_LATE (ID INT)",
    ]
  );
});

test("application codecs apply to migration bodies but leave JSON bookkeeping unchanged", async () => {
  const selectors: string[] = [];

  const { layer, ledger } = replay([[7, "existing"]], {
    resultCodecs: ({ name }) => {
      selectors.push(name);

      return (value) => `codec:${String(value)}`;
    },
  });

  const migration = SqlClient.use((sql) =>
    sql`SELECT 'body' AS VALUE`.pipe(
      Effect.tap((rows) =>
        Effect.sync(() => assert.deepEqual(rows, [{ value: "codec:body" }]))
      ),
      Effect.asVoid
    )
  );

  await Effect.runPromise(
    Effect.gen(function* migrate() {
      const loader = fromRecord({ "8_body": migration });
      assert.deepEqual(yield* run({ loader, table }), [[8, "body"]]);
      assert.deepEqual(Option.getOrThrow(yield* latestMigration({ table })), {
        createdAt: new Date(1_700_000_000_000),
        id: 8,
        name: "body",
      });
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(ledger, [
    [7, "existing"],
    [8, "body"],
  ]);
  assert.deepEqual(selectors, ["VALUE"]);
});

test("Arrow ledger reads bypass application codecs", async () => {
  // A single IPC row with three UTF-8 columns matching the ledger projection.
  const latestArrow = readFileSync(
    new URL("../scripts/fixtures/migrator-ledger.arrow", import.meta.url),
    "base64"
  );

  const { layer } = replay([[7, "existing"]], {
    latestArrow,
    resultCodecs: () =>
      assert.fail("The ledger must bypass application codecs"),
  });

  const result = await Effect.runPromise(
    latestMigration({ table }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(Option.getOrThrow(result), {
    createdAt: new Date(1_700_000_000_000),
    id: 7,
    name: "existing",
  });
});

test("audits migration drift in one read without importing bodies or applying codecs", async () => {
  const { layer, statements, ledger } = replay(
    [
      [9, "z"],
      [3, "removed"],
      [10, "old"],
      [8, "same"],
      [9, "a"],
    ],
    {
      resultCodecs: () =>
        assert.fail("The ledger must bypass application codecs"),
    }
  );

  const unused = Effect.die("The audit must leave loader effects unevaluated");

  const loader = Effect.succeed([
    [14, "later", unused],
    [10, "renamed", unused],
    [20, "second_pending", unused],
    [8, "same", unused],
    [5, "backfill", unused],
    [9, "ambiguous_z", unused],
    [12, "first_pending", unused],
    [9, "ambiguous_a", unused],
    [14, "earlier", unused],
  ] as const);

  assert.deepEqual(
    await Effect.runPromise(
      audit({ loader, table }).pipe(Effect.provide(layer))
    ),
    {
      backfilled: [{ id: 5, name: "backfill" }],
      duplicates: [
        { id: 9, names: ["a", "z"], source: "ledger" },
        { id: 9, names: ["ambiguous_a", "ambiguous_z"], source: "loader" },
        { id: 14, names: ["earlier", "later"], source: "loader" },
      ],
      latestRecordedId: 10,
      missing: [{ id: 3, name: "removed" }],
      pending: [
        { id: 12, name: "first_pending" },
        { id: 20, name: "second_pending" },
      ],
      renamed: [{ id: 10, loadedName: "renamed", recordedName: "old" }],
    }
  );

  assert.deepEqual(
    statements.map(({ sql }) => sql),
    [`${AUDIT} "BOOK"."MIGRATIONS"`]
  );
  assert.equal(ledger.length, 5);
});

test("distinguishes empty, missing, and unreadable migration ledgers", async () => {
  const loader = fromRecord({ "1_first": Effect.void });

  const empty = await Effect.runPromise(
    audit({ loader, table }).pipe(Effect.provide(replay().layer))
  );

  assert.equal(empty.latestRecordedId, null);
  assert.deepEqual(empty.pending, [{ id: 1, name: "first" }]);

  const missing = await Effect.runPromise(
    audit({ loader, table }).pipe(
      Effect.provide(replay([], { missingLedger: true }).layer),
      Effect.flip
    )
  );

  assert.ok("reason" in missing);
  assert.equal(missing.reason.operation, "query");

  const unreadable = await Effect.runPromise(
    audit({ loader, table }).pipe(
      Effect.provide(replay([[Number.MAX_SAFE_INTEGER + 1, "unsafe"]]).layer),
      Effect.flip
    )
  );

  assert.ok(unreadable instanceof MigrationError);
  assert.equal(unreadable.kind, "BadState");
  assert.doesNotMatch(unreadable.message, /unsafe/u);
});

test("rejects duplicate IDs and inherited transactions before emitting migration SQL", async () => {
  const { layer, statements } = replay();

  await Effect.runPromise(
    Effect.gen(function* rejectBadRuns() {
      const sql = yield* SqlClient;

      const duplicate = yield* run({
        loader: fromRecord({ "1_a": create("A"), "1_b": create("B") }),
        table,
      }).pipe(Effect.flip);

      assert.ok("kind" in duplicate);
      assert.equal(duplicate.kind, "Duplicates");
      assert.deepEqual(statements, []);

      const nested = yield* sql
        .withTransaction(
          run({
            loader: fromRecord({ "1_a": create("A") }),
            table,
          })
        )
        .pipe(Effect.flip);

      assert.ok("kind" in nested);
      assert.equal(nested.kind, "BadState");
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(
    statements.map(({ sql }) => sql),
    ["BEGIN TRANSACTION", "ROLLBACK"]
  );
});

test("rejects a competing runner and releases an interrupted migration's lock", async () => {
  const { layer, ledger, objects, statements } = replay();

  await Effect.runPromise(
    Effect.gen(function* verifyContenders() {
      const entered = yield* Deferred.make<boolean>();

      const first = run({
        loader: fromRecord({
          "1_create": create("SHARED").pipe(
            Effect.andThen(Deferred.succeed(entered, true)),
            Effect.andThen(Effect.never)
          ),
        }),
        table,
      });

      const retry = run({
        loader: fromRecord({ "1_create": create("SHARED") }),
        table,
      });

      const running = yield* Effect.forkChild(first);

      yield* Deferred.await(entered);

      const locked = yield* retry.pipe(
        Effect.provide(Layer.fresh(layer)),
        Effect.flip
      );

      assert.ok("kind" in locked);
      assert.equal(locked.kind, "Locked");
      assert.deepEqual(ledger, []);

      const claims = statements.filter(({ sql }) =>
        sql.includes('SET "OWNER" = ?')
      );

      assert.equal(claims.length, 2);
      assert.notEqual(claims[0]?.token, claims[1]?.token);

      yield* Fiber.interrupt(running);
      const exit = yield* Fiber.await(running);
      assert.ok(Exit.isFailure(exit) && Cause.hasInterrupts(exit.cause));
      assert.deepEqual(yield* retry, [[1, "create"]]);
      assert.deepEqual(yield* retry, []);
    }).pipe(Effect.provide(layer))
  );

  assert.equal(objects.size, 1);
  assert.deepEqual(ledger, [[1, "create"]]);
});

test("preserves prior records and reruns a repaired migration after partial DDL", async () => {
  const { layer, ledger, objects } = replay();
  const first = create("FIRST");
  const partial = create("PARTIAL");
  const failure = new Error("second step failed");

  await Effect.runPromise(
    Effect.gen(function* retryPartialDdl() {
      const bad = yield* run({
        loader: fromRecord({
          "1_first": first,
          "2_second": partial.pipe(Effect.andThen(Effect.fail(failure))),
        }),
        table,
      }).pipe(Effect.flip);

      assert.ok("kind" in bad);
      assert.equal(bad.kind, "Failed");
      assert.equal(bad.cause, failure);
      assert.deepEqual(ledger, [[1, "first"]]);
      assert.equal(objects.size, 2);

      assert.deepEqual(
        yield* run({
          loader: fromRecord({
            "1_first": first,
            "2_second": partial.pipe(Effect.andThen(create("RECOVERED"))),
          }),
          table,
        }),
        [[2, "second"]]
      );
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(ledger, [
    [1, "first"],
    [2, "second"],
  ]);
  assert.equal(objects.size, 3);
});

test("an expired runner cannot record after a contender takes over", async () => {
  const { advance, layer, ledger } = replay();

  await Effect.runPromise(
    Effect.gen(function* fenceExpiredRunner() {
      const entered = yield* Deferred.make<boolean>();
      const resume = yield* Deferred.make<boolean>();

      const first = run({
        loader: fromRecord({
          "1_create": create("EXPIRED").pipe(
            Effect.andThen(Deferred.succeed(entered, true)),
            Effect.andThen(Deferred.await(resume))
          ),
        }),
        table,
      });

      const running = yield* Effect.forkChild(first.pipe(Effect.flip));

      yield* Deferred.await(entered);
      yield* Effect.sync(() => advance(301));
      assert.deepEqual(
        yield* run({
          loader: fromRecord({ "1_create": create("EXPIRED") }),
          table,
        }),
        [[1, "create"]]
      );
      yield* Deferred.succeed(resume, true);

      const failure = yield* Fiber.join(running);
      assert.ok("kind" in failure);
      assert.equal(failure.kind, "Locked");
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(ledger, [[1, "create"]]);
});

const rejectFetch: typeof globalThis.fetch = () => {
  assert.fail("The SQL API cannot reserve a session for migrations");
};

test("rejects the SQL API client before sending bookkeeping SQL", async () => {
  const transport = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, rejectFetch))
  );

  const layer = sqlApiLayer({
    account: "fixture",
    token: Redacted.make("fixture"),
  }).pipe(Layer.provide(transport));

  const rejected = await Effect.runPromise(
    run({ loader: fromRecord({ "1_a": create("A") }), table }).pipe(
      Effect.provide(layer),
      Effect.flip
    )
  );

  assert.ok("reason" in rejected);
  assert.equal(rejected.reason.operation, "session.reserve");
});

const ledgerFetch: typeof globalThis.fetch = () =>
  Promise.resolve(
    Response.json({
      data: [["7", "existing", "1700000000000"]],
      resultSetMetaData: {
        partitionInfo: [{ rowCount: 1 }],
        rowType: ledgerColumns.map((name) => ({ name, type: "text" })),
      },
      statementHandle: "ledger",
    })
  );

test("the SQL API can read the ledger without running application codecs", async () => {
  const http = FetchHttpClient.layer.pipe(
    Layer.provide(Layer.succeed(FetchHttpClient.Fetch, ledgerFetch))
  );

  const layer = sqlApiLayer({
    account: "fixture",
    resultCodecs: () =>
      assert.fail("The ledger must bypass application codecs"),
    token: Redacted.make("fixture"),
  }).pipe(Layer.provide(http));

  const result = await Effect.runPromise(
    latestMigration({ table }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(Option.getOrThrow(result), {
    createdAt: new Date(1_700_000_000_000),
    id: 7,
    name: "existing",
  });
});

const lookup = (id: bigint) =>
  SqlClient.use((sql) => sql`SELECT ID, AMOUNT FROM ORDERS WHERE ID = ${id}`);

test("upgrades an ADBC ledger and keeps exact values through generic application SQL", async () => {
  const { layer, ledger } = replay([[3, "legacy"]]);

  await Effect.runPromise(
    Effect.gen(function* upgrade() {
      const changed = yield* run({
        loader: fromRecord({
          "3_legacy": Effect.die(
            "Previously recorded migration must be skipped"
          ),
          "4_connector": create("CONNECTOR"),
        }),
        table,
      });

      assert.deepEqual(changed, [[4, "connector"]]);
      assert.deepEqual(yield* lookup(9_007_199_254_740_993n), [
        { amount: "9007199254740993.1250", id: 9_007_199_254_740_993n },
      ]);
    }).pipe(Effect.provide(layer))
  );

  assert.deepEqual(ledger, [
    [3, "legacy"],
    [4, "connector"],
  ]);
});
