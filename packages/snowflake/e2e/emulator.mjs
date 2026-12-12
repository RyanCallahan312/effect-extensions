import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { SqlSyntaxError } from "effect/sql/SqlError";

import { layer, SnowflakeClient } from "../dist/client.js";
import { createClient, SnowflakeError } from "../dist/js.js";
import { openPool, openSession } from "../dist/session-js.js";
import {
  layer as connectorSqlLayer,
  poolLayer as connectorPoolLayer,
} from "../dist/session-sql.js";
import {
  ConnectorSession,
  insertRows,
  layer as connectorLayer,
} from "../dist/session.js";
import {
  firstEffectQuery,
  firstJavaScriptQuery,
} from "../examples/first-query.mjs";
import { verifyEmulatedAdapter } from "../scripts/fixtures/adapter-consumer.mjs";
import { boundIpcSql, verifyBoundIpc } from "./ipc-consumer.mjs";

const bulkTarget = {
  columns: ["row id", 'NOTE "value', "Amount", "Bytes"],
  table: ["DRIVER_TEST", "PUBLIC", 'Write "Batch'],
};

const usePoolFixture = (context, observeQuery) => {
  const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
  const nativeFetch = globalThis.fetch;

  return context.mock.method(globalThis, "fetch", async (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    const response = await nativeFetch(
      new URL(source.pathname + source.search, target),
      init
    );

    if (
      observeQuery !== undefined &&
      source.pathname === "/queries/v1/query-request"
    ) {
      const result = await response.clone().json();
      observeQuery(result.data?.finalSchemaName);
    }

    return response;
  });
};

const pooledConfig = {
  account: "emulator",
  database: "DRIVER_TEST",
  schema: "PUBLIC",
  token: "local-test",
  username: "fixture",
};

test("first query through Effect SQL and JavaScript", async (context) => {
  usePoolFixture(context);

  const config = {
    account: "emulator",
    token: "local-test",
    tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
  };

  const value = 9_007_199_254_740_993n;
  const expected = [{ ANSWER: value }];
  assert.deepEqual(
    await Effect.runPromise(firstEffectQuery(config, value)),
    expected
  );
  assert.deepEqual(await firstJavaScriptQuery(config, value), expected);
  context.diagnostic(`Both clients returned ANSWER = ${value}n`);
});

test("external Promise adapter against Fakesnow", async (context) => {
  usePoolFixture(context);

  await verifyEmulatedAdapter({
    ...pooledConfig,
    database: undefined,
    resultFormat: "json",
    schema: undefined,
  });
});

test("round-trips bound values through native UUID columns projected as VARCHAR", async (context) => {
  usePoolFixture(context);
  const uuid = "550e8400-e29b-41d4-a716-446655440000";
  const nil = "00000000-0000-0000-0000-000000000000";

  const textRows =
    "SELECT N, CAST(VALUE AS VARCHAR) AS VALUE FROM UUID_ROWS ORDER BY N";

  const effectConfig = {
    ...pooledConfig,
    token: Redacted.make(pooledConfig.token),
  };

  await Effect.runPromise(
    Effect.gen(function* verifyUuid() {
      const sql = yield* SqlClient;
      assert.deepEqual(yield* sql.unsafe(textRows), [
        { N: 1n, VALUE: uuid },
        { N: 2n, VALUE: nil },
        { N: 3n, VALUE: null },
      ]);
      assert.deepEqual(
        yield* sql`SELECT CAST(CAST(${uuid.toUpperCase()} AS UUID) AS VARCHAR) AS VALUE`,
        [{ VALUE: uuid }]
      );
      yield* sql`INSERT INTO UUID_ROWS VALUES (${4n}, CAST(${uuid} AS UUID))`;
    }).pipe(Effect.provide(connectorSqlLayer(effectConfig)))
  );

  const js = await openSession(pooledConfig);
  const api = createClient(pooledConfig);
  context.after(js.close);
  context.after(api.close);

  const inserted = await js.execute(
    "INSERT INTO UUID_ROWS VALUES (?, CAST(? AS UUID)), (?, CAST(? AS UUID))",
    [5n, nil, 6n, null]
  );

  assert.equal(inserted.rowsAffected, 2n);

  const expected = [
    [1n, uuid],
    [2n, nil],
    [3n, null],
    [4n, uuid],
    [5n, nil],
    [6n, null],
  ];

  assert.deepEqual(await Array.fromAsync(js.streamValues(textRows)), expected);
  const [ipc] = await Array.fromAsync(js.streamArrowIpc(textRows));
  assert.equal(ipc?.rowCount, expected.length);
  assert.equal(ipc?.columns[1]?.name, "VALUE");
  assert.equal(ipc?.columns[1]?.type, "text");

  const lookup =
    "SELECT CAST(VALUE AS VARCHAR) AS VALUE FROM UUID_ROWS WHERE N = ?";

  assert.deepEqual(await api.queryValues(lookup, [5n]), [[nil]]);
  const [raw] = await Array.fromAsync(api.streamRawBatches(lookup, [6n]));
  assert.deepEqual(raw?.rows, [[null]]);
  assert.equal(raw?.columns[0]?.name, "VALUE");
  assert.equal(raw?.columns[0]?.type, "text");
});

const twoClients = () => {
  let participants = 0;
  const arrived = Promise.withResolvers();

  return () => {
    participants += 1;

    if (participants === 2) {
      arrived.resolve();
    }

    return arrived.promise;
  };
};

test("an Arrow JS consumer reads bound text, binary and SQL NULL from the pooled IPC stream", async (context) => {
  usePoolFixture(context);
  const pool = await openPool(pooledConfig, { maxConnections: 1 });
  context.after(pool.close);
  await pool.withSession(
    (connection, signal) => verifyBoundIpc(connection, signal),
    { signal: context.signal }
  );
});

test("reads retained Arrow columns through Effect and JS after releasing their sessions", async (context) => {
  usePoolFixture(context);
  const pool = await openPool(pooledConfig, { maxConnections: 1 });
  context.after(pool.close);

  const ownedBatches = await pool.withSession((connection, signal) =>
    Array.fromAsync(
      connection.streamArrowBatches(boundIpcSql, ["雪 😀"], { signal })
    )
  );

  await pool.close();
  assert.equal(ownedBatches.length, 1);
  const [owned] = ownedBatches;
  assert.equal(owned.numRows, 1);
  assert.deepEqual(owned.getColumn(0), ["雪 😀"]);
  assert.deepEqual(owned.getColumn(2), [null]);
  assert.throws(() => owned.getColumn(3), RangeError);
  const [firstRead] = owned.getColumn(1);
  assert.deepEqual(firstRead, Uint8Array.of(0, 255));
  firstRead[0] = 100;
  assert.deepEqual(owned.getColumn(1), [Uint8Array.of(0, 255)]);

  const viewBatches = await Effect.runPromise(
    ConnectorSession.use((session) =>
      Stream.runCollect(session.streamArrowBatches(boundIpcSql, ["雪 😀"]))
    ).pipe(
      Effect.provide(
        connectorLayer({
          ...pooledConfig,
          binaryMode: "view",
          token: Redacted.make(pooledConfig.token),
        })
      )
    )
  );

  assert.equal(viewBatches.length, 1);
  const [view] = viewBatches;
  assert.equal(view.numRows, 1);
  assert.deepEqual(view.getColumn(0), ["雪 😀"]);
  assert.deepEqual(view.getColumn(2), [null]);
  const [borrowed] = view.getColumn(1);
  assert.deepEqual(borrowed, Uint8Array.of(0, 255));
  assert.equal(borrowed.buffer, view.get(0, 1).buffer);
  assert.ok(borrowed.byteOffset > 0);
});

test(
  "pooled Effect and JS transactions isolate concurrent writers and roll back independently",
  { timeout: 15_000 },
  async (context) => {
    usePoolFixture(context);
    const poolOptions = { maxConnections: 2, minConnections: 2 };
    const marker = new Error("intentional pooled rollback");
    const effectWrites = twoClients();
    const effectReads = twoClients();

    await Effect.runPromise(
      Effect.gen(function* verifyPooledSql() {
        const sql = yield* SqlClient;
        yield* sql`CREATE TABLE POOL_WRITES (ID NUMBER(19,0), NOTE VARCHAR)`;

        const transaction = (id, hidden, note, fail = false) =>
          sql.withTransaction(
            Effect.gen(function* writeWithLease() {
              yield* sql`INSERT INTO POOL_WRITES VALUES (${id}, ${note})`;
              yield* Effect.promise(effectWrites);
              assert.deepEqual(
                yield* sql`SELECT ID FROM POOL_WRITES WHERE ID = ${hidden}`,
                []
              );
              yield* Effect.promise(effectReads);

              if (fail) {
                return yield* Effect.fail(marker);
              }
            })
          );

        const [, failure] = yield* Effect.all(
          [
            transaction(1n, 2n, "Effect commit"),
            Effect.flip(transaction(2n, 1n, "Effect rollback", true)),
          ],
          { concurrency: 2 }
        );

        assert.equal(failure, marker);
        assert.deepEqual(yield* sql`SELECT ID FROM POOL_WRITES ORDER BY ID`, [
          { ID: 1n },
        ]);
      }).pipe(
        Effect.provide(
          connectorPoolLayer(
            { ...pooledConfig, token: Redacted.make(pooledConfig.token) },
            poolOptions
          )
        ),
        Effect.timeout("8 seconds")
      )
    );

    const js = await openPool(pooledConfig, poolOptions);
    context.after(() => js.close());
    const jsWrites = twoClients();
    const jsReads = twoClients();

    const transaction = (id, hidden, note, fail = false) =>
      js.transaction(
        async (tx) => {
          await tx.query("INSERT INTO POOL_WRITES VALUES (?, ?)", [id, note]);
          await jsWrites();
          assert.deepEqual(
            await tx.query("SELECT ID FROM POOL_WRITES WHERE ID = ?", [hidden]),
            []
          );
          await jsReads();

          if (fail) {
            throw marker;
          }
        },
        { signal: AbortSignal.timeout(8000) }
      );

    await Promise.all([
      transaction(3n, 4n, "JS commit"),
      assert.rejects(
        transaction(4n, 3n, "JS rollback", true),
        (error) => error === marker
      ),
    ]);
    assert.deepEqual(await js.query("SELECT ID FROM POOL_WRITES ORDER BY ID"), [
      { ID: 1n },
      { ID: 3n },
    ]);
    await js.close();
  }
);

test("pooled SQL maps generated identifiers and Arrow results through a quoted Snowflake query", async (context) => {
  usePoolFixture(context);
  const resultLabels = [];

  const config = {
    ...pooledConfig,
    token: Redacted.make(pooledConfig.token),
    transformQueryNames: (name) => name.toUpperCase(),
    transformResultNames: (name) => {
      resultLabels.push(name);

      return name.toLowerCase();
    },
  };

  await Effect.runPromise(
    Effect.gen(function* readNamedRows() {
      const sql = yield* SqlClient;

      const select = sql`SELECT ${sql("Order ID")}, ${sql('Item "Label')} FROM
           (SELECT 12 AS "ORDER ID", 'mixed Case' AS "ITEM ""LABEL")`;

      yield* sql.withTransaction(
        Effect.gen(function* verifyNames() {
          assert.deepEqual(yield* select, [
            { 'item "label': "mixed Case", "order id": 12n },
          ]);
          const original = sql.withoutTransforms();
          assert.deepEqual(
            yield* original`SELECT ${original("MiXeD")} FROM (SELECT 7 AS "MiXeD")`,
            [{ MiXeD: 7n }]
          );
          assert.deepEqual(yield* select.values, [[12n, "mixed Case"]]);
        })
      );
    }).pipe(Effect.provide(connectorPoolLayer(config, { maxConnections: 1 })))
  );
  assert.deepEqual(resultLabels, ["ORDER ID", 'ITEM "LABEL']);
});

test("a pooled session changed with USE SCHEMA returns to the configured schema on next checkout", async (context) => {
  const serverSchemas = [];
  const fetch = usePoolFixture(context, (schema) => serverSchemas.push(schema));
  await Effect.runPromise(
    Effect.gen(function* verifySchemaRestore() {
      const sql = yield* SqlClient;
      yield* sql`USE SCHEMA POOL_OTHER`;
      assert.deepEqual(yield* sql`SELECT CURRENT_SCHEMA() AS "SCHEMA"`, [
        { SCHEMA: "PUBLIC" },
      ]);
    }).pipe(
      Effect.provide(
        connectorPoolLayer(
          { ...pooledConfig, token: Redacted.make(pooledConfig.token) },
          { maxConnections: 1, minConnections: 1 }
        )
      )
    )
  );
  assert.equal(
    fetch.mock.calls.filter(
      ({ arguments: [input] }) =>
        new URL(input).pathname === "/session/v1/login-request"
    ).length,
    2
  );
  assert.deepEqual(serverSchemas, ["POOL_OTHER", "PUBLIC"]);
});

test(
  "aborting before acknowledgement preserves the committed INSERT",
  { timeout: 10_000 },
  async (context) => {
    const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
    const nativeFetch = globalThis.fetch;
    const inserted = Promise.withResolvers();
    const acknowledgedCancel = Promise.withResolvers();
    const release = Promise.withResolvers();
    const sql = "INSERT INTO ABORTED_WRITE VALUES (?, ?)";
    const submissions = [];
    let cancels = 0;

    context.mock.method(globalThis, "fetch", async (input, init) => {
      const source = new URL(input);
      assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

      const forward = () =>
        nativeFetch(new URL(source.pathname + source.search, target), init);

      if (source.pathname === "/queries/v1/query-request") {
        const request = new Request(source, init);
        const submitted = await request.json();
        assert.equal(submitted.sqlText, sql);
        submissions.push({
          auth: request.headers.get("authorization"),
          requestId: source.searchParams.get("requestId"),
        });
        const response = await forward();
        const result = await response.clone().json();
        assert.equal(result.success, true);
        assert.ok(result.data.queryId);
        inserted.resolve();
        // The real autocommitted DML response exists but the driver has not seen it.
        await release.promise;

        return response;
      }

      if (source.pathname === "/queries/v1/abort-request") {
        const request = new Request(source, init);
        const [submission] = submissions;
        assert.ok(submission.auth && submission.requestId);
        assert.equal(request.headers.get("authorization"), submission.auth);
        assert.deepEqual(await request.json(), {
          requestId: submission.requestId,
        });
        cancels += 1;
        // Fakesnow's built-in endpoint acknowledges receipt without cancelling work.
        const response = await forward();
        assert.deepEqual(await response.clone().json(), { success: true });
        acknowledgedCancel.resolve();

        return response;
      }

      return forward();
    });

    const client = await openSession({
      ...pooledConfig,
      parameters: { AUTOCOMMIT: true },
    });

    const abort = new AbortController();
    const reason = new Error("caller stopped waiting for its INSERT");

    const rejection = (async () => {
      try {
        await client.query(
          sql,
          [9_007_199_254_740_993n, "committed before abort"],
          {
            signal: abort.signal,
          }
        );
      } catch (error) {
        return error;
      }
    })();

    try {
      await inserted.promise;
      abort.abort(reason);
      assert.equal(await rejection, abort.signal.reason);
      await acknowledgedCancel.promise;
      assert.equal(submissions.length, 1);
      assert.equal(cancels, 1);
    } finally {
      release.resolve();
      await client.close();
    }
  }
);

const connectorBulkRows = (rows) => ({
  columns: ["ID", "NOTE", "BYTES"],
  rows,
  table: ["DRIVER_TEST", "PUBLIC", "Connector Bulk"],
});

test(
  "connector insertRows binds multirow writes and follows session and pool transactions",
  { timeout: 15_000 },
  async (context) => {
    const nativeFetch = globalThis.fetch;
    const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
    const submissions = [];
    context.mock.method(globalThis, "fetch", async (input, init) => {
      const source = new URL(input);
      assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

      if (source.pathname === "/queries/v1/query-request") {
        const request = new Request(source, init);
        const { bindings, sqlText } = await request.json();

        if (
          sqlText.startsWith("INSERT INTO") &&
          sqlText.includes('"Connector Bulk"')
        ) {
          submissions.push({ bindings, sqlText });
        }
      }

      return nativeFetch(
        new URL(source.pathname + source.search, target),
        init
      );
    });

    const twoInserted = [{ "number of rows inserted": 2n }];
    const lookup = 'SELECT ID FROM "Connector Bulk" WHERE ID = ?';
    const marker = new Error("rollback bulk transaction");
    const arrayBinding = { bindingMode: "array" };
    const session = await openSession(pooledConfig);
    const pool = await openPool(pooledConfig, { maxConnections: 2 });
    context.after(session.close);
    context.after(pool.close);

    assert.deepEqual(
      await session.insertRows(
        connectorBulkRows([
          [-9_007_199_254_740_993n, "JS: O'Reilly ?", new Uint8Array([0, 255])],
          [2n, null, null],
        ]),
        arrayBinding
      ),
      twoInserted
    );
    assert.deepEqual(
      await pool.insertRows(
        connectorBulkRows([
          [3n, "JS pool 雪", new Uint8Array([128, 1])],
          [4n, "", new Uint8Array()],
        ]),
        arrayBinding
      ),
      twoInserted
    );

    await assert.rejects(
      pool.transaction(async (transaction) => {
        assert.deepEqual(
          await transaction.insertRows(
            connectorBulkRows([
              [5n, "JS rollback", null],
              [6n, "JS rollback", null],
            ]),
            arrayBinding
          ),
          twoInserted
        );
        assert.deepEqual(await transaction.queryValues(lookup, [5n]), [[5n]]);
        assert.deepEqual(await session.queryValues(lookup, [5n]), []);
        throw marker;
      }),
      { message: marker.message }
    );

    await Effect.runPromise(
      Effect.gen(function* insertWithEffect() {
        const sql = yield* SqlClient;
        assert.deepEqual(
          yield* insertRows(
            connectorBulkRows([
              [7n, "Effect direct", new Uint8Array([7])],
              [8n, null, new Uint8Array()],
            ]),
            arrayBinding
          ),
          twoInserted
        );

        yield* sql.withTransaction(
          Effect.gen(function* commitBulk() {
            assert.deepEqual(
              yield* insertRows(
                connectorBulkRows([
                  [9n, "Effect commit", new Uint8Array([9])],
                  [10n, "", null],
                ])
              ),
              twoInserted
            );
            assert.deepEqual(yield* sql.unsafe(lookup, [9n]).values, [[9n]]);
            assert.deepEqual(
              yield* Effect.promise(() => session.queryValues(lookup, [9n])),
              []
            );
          })
        );
        assert.deepEqual(
          yield* Effect.promise(() => session.queryValues(lookup, [9n])),
          [[9n]]
        );

        const failed = yield* Effect.flip(
          sql.withTransaction(
            Effect.gen(function* rollBackBulk() {
              assert.deepEqual(
                yield* insertRows(
                  connectorBulkRows([
                    [11n, "Effect rollback", null],
                    [12n, "Effect rollback", null],
                  ])
                ),
                twoInserted
              );
              assert.deepEqual(yield* sql.unsafe(lookup, [11n]).values, [
                [11n],
              ]);
              assert.deepEqual(
                yield* Effect.promise(() => session.queryValues(lookup, [11n])),
                []
              );

              return yield* Effect.fail(marker);
            })
          )
        );

        assert.equal(failed, marker);
      }).pipe(
        Effect.provide(
          connectorPoolLayer(
            { ...pooledConfig, token: Redacted.make(pooledConfig.token) },
            { maxConnections: 2 }
          )
        )
      )
    );

    assert.equal(submissions.length, 6);

    const arrayValues = new Map([
      [
        0,
        [
          { type: "FIXED", value: ["-9007199254740993", "2"] },
          { type: "TEXT", value: ["JS: O'Reilly ?", null] },
          { type: "BINARY", value: ["00ff", null] },
        ],
      ],
      [
        1,
        [
          { type: "FIXED", value: ["3", "4"] },
          { type: "TEXT", value: ["JS pool 雪", ""] },
          { type: "BINARY", value: ["8001", ""] },
        ],
      ],
      [
        2,
        [
          { type: "FIXED", value: ["5", "6"] },
          { type: "TEXT", value: ["JS rollback", "JS rollback"] },
          { type: "TEXT", value: [null, null] },
        ],
      ],
      [
        3,
        [
          { type: "FIXED", value: ["7", "8"] },
          { type: "TEXT", value: ["Effect direct", null] },
          { type: "BINARY", value: ["07", ""] },
        ],
      ],
    ]);

    for (const [index, { bindings, sqlText }] of submissions.entries()) {
      const expected = arrayValues.get(index);

      if (expected) {
        assert.match(sqlText, /VALUES\s*\(\?,\s*\?,\s*\?\)$/u);
        assert.deepEqual(Object.keys(bindings), ["1", "2", "3"]);
        assert.deepEqual(Object.values(bindings), expected);
        continue;
      }

      assert.match(
        sqlText,
        /VALUES\s*\(\?,\s*\?,\s*\?\),\s*\(\?,\s*\?,\s*\?\)$/u
      );
      assert.deepEqual(Object.keys(bindings), ["1", "2", "3", "4", "5", "6"]);
    }
  }
);

test("connector writes persist through both public entry points and failed transactions roll back", async (context) => {
  const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
  const nativeFetch = globalThis.fetch;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    return nativeFetch(new URL(source.pathname + source.search, target), init);
  });

  const config = {
    account: "emulator",
    database: "DRIVER_TEST",
    schema: "PUBLIC",
    token: "local-test",
    username: "fixture",
  };

  const session = await openSession(config);
  context.after(() => session.close());

  const ddl = await session.query(
    "CREATE TABLE CONNECTOR_WRITES (ID NUMBER(38,0) PRIMARY KEY, NOTE VARCHAR)"
  );

  assert.equal(ddl.length, 1);
  assert.match(ddl[0].status, /created/iu);
  const exactId = 9_007_199_254_740_993n;

  const insert = await session.execute(
    "INSERT INTO CONNECTOR_WRITES VALUES (?, ?)",
    [exactId, "JS exact"]
  );

  assert.equal(insert.format, "json");
  assert.equal(insert.statementTypeId, 12_544);
  assert.equal(insert.rowsAffected, 1n);
  assert.deepEqual(insert.names, ["number of rows inserted"]);
  assert.equal(insert.batches[0].get(0, 0), 1n);

  await Effect.runPromise(
    Effect.gen(function* verifyConnectorWrites() {
      const sql = yield* SqlClient;
      assert.deepEqual(
        yield* sql`UPDATE CONNECTOR_WRITES SET NOTE = ${"Effect updated"} WHERE ID = ${exactId}`,
        [
          {
            "number of multi-joined rows updated": 0n,
            "number of rows updated": 1n,
          },
        ]
      );

      yield* sql.withTransaction(
        Effect.gen(function* commitWrites() {
          yield* sql`INSERT INTO CONNECTOR_WRITES VALUES (${2n}, ${"Effect committed"})`;
          assert.deepEqual(
            yield* sql`SELECT ID FROM CONNECTOR_WRITES WHERE ID = ${2n}`,
            [{ ID: 2n }]
          );
          assert.deepEqual(
            yield* Effect.tryPromise(() =>
              session.query("SELECT ID FROM CONNECTOR_WRITES WHERE ID = ?", [
                2n,
              ])
            ),
            []
          );
        })
      );

      const failure = yield* Effect.flip(
        sql.withTransaction(
          Effect.gen(function* rollBackWrites() {
            yield* sql`INSERT INTO CONNECTOR_WRITES VALUES (${3n}, ${"Effect rolled back"})`;
            yield* sql`INSERT INTO MISSING_CONNECTOR_TABLE VALUES (${4n})`;
          })
        )
      );

      assert.ok(failure.reason instanceof SqlSyntaxError);
      assert.equal(failure.reason.cause.sqlState, "42S02");
      assert.deepEqual(
        yield* sql`SELECT ID FROM CONNECTOR_WRITES ORDER BY ID`,
        [{ ID: 2n }, { ID: exactId }]
      );
      assert.deepEqual(
        yield* sql`DELETE FROM CONNECTOR_WRITES WHERE ID = ${3n}`.values,
        [[0n]]
      );
    }).pipe(
      Effect.provide(
        connectorSqlLayer({ ...config, token: Redacted.make(config.token) })
      )
    )
  );

  const committed = await session.transaction(async (tx) => {
    assert.deepEqual(
      await tx.query("INSERT INTO CONNECTOR_WRITES VALUES (?, ?)", [
        4n,
        "JS committed",
      ]),
      [{ "number of rows inserted": 1n }]
    );
    assert.deepEqual(
      await tx.queryValues("SELECT NOTE FROM CONNECTOR_WRITES WHERE ID = ?", [
        4n,
      ]),
      [["JS committed"]]
    );

    return "committed";
  });

  assert.equal(committed, "committed");

  const marker = new Error("intentional JavaScript rollback");
  await assert.rejects(
    session.transaction(async (tx) => {
      await tx.query("INSERT INTO CONNECTOR_WRITES VALUES (?, ?)", [
        5n,
        "JS rolled back",
      ]);

      const result = await tx.execute(
        "SELECT ID FROM CONNECTOR_WRITES WHERE ID = ?",
        [5n]
      );

      assert.equal(result.batches[0].get(0, 0), 5n);
      throw marker;
    }),
    (error) => error === marker
  );
  assert.deepEqual(
    await session.query("SELECT ID, NOTE FROM CONNECTOR_WRITES ORDER BY ID"),
    [
      { ID: 2n, NOTE: "Effect committed" },
      { ID: 4n, NOTE: "JS committed" },
      { ID: exactId, NOTE: "Effect updated" },
    ]
  );
  await session.close();
});

test("Fakesnow emits UTC offsets and microsecond-based temporal Arrow", async (context) => {
  const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
  const nativeFetch = globalThis.fetch;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    return nativeFetch(new URL(source.pathname + source.search, target), init);
  });

  const session = await openSession({
    account: "emulator",
    database: "DRIVER_TEST",
    schema: "PUBLIC",
    token: "local-test",
    username: "fixture",
  });

  context.after(() => session.close());

  const result = await session.queryValues(`SELECT
    '1969-12-31'::DATE AS D,
    '00:00:01.123456789'::TIME AS T,
    '1969-12-31 23:59:59.123456789'::TIMESTAMP_NTZ AS NTZ,
    '1970-01-01 05:30:01.123456789 +05:30'::TIMESTAMP_TZ AS TZ,
    '1970-01-01 00:00:01.123456789 +00:00'::TIMESTAMP_LTZ AS LTZ`);

  assert.deepEqual(result, [
    [
      "-1",
      "1.123456000",
      "-0.876544000",
      "1.123456000 1440",
      "1.123456000 1440",
    ],
  ]);
});

test("scoped Arrow sessions preserve semi-structured UTF-8 and SQL NULL", async (context) => {
  const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
  const nativeFetch = globalThis.fetch;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    return nativeFetch(new URL(source.pathname + source.search, target), init);
  });

  const config = {
    account: "emulator",
    database: "DRIVER_TEST",
    schema: "PUBLIC",
    token: "local-test",
    username: "fixture",
  };

  const statement = `SELECT
    PARSE_JSON('{"x":9007199254740993}') AS V,
    PARSE_JSON('{"x":9007199254740993}')::OBJECT AS O,
    PARSE_JSON('[9007199254740993,"雪"]')::ARRAY AS A,
    PARSE_JSON('null') AS JSON_NULL,
    NULL::VARIANT AS SQL_NULL`;

  const expected = [
    {
      A: '[9007199254740993,"雪"]',
      JSON_NULL: "null",
      O: '{"x":9007199254740993}',
      SQL_NULL: null,
      V: '{"x":9007199254740993}',
    },
  ];

  await Effect.runPromise(
    Effect.gen(function* readSemiStructured() {
      const session = yield* ConnectorSession;
      const rows = yield* session.query(statement);
      assert.deepEqual(rows, expected);
    }).pipe(
      Effect.provide(
        connectorSqlLayer({ ...config, token: Redacted.make(config.token) })
      )
    )
  );

  const session = await openSession(config);
  context.after(session.close);
  assert.deepEqual(await Array.fromAsync(session.stream(statement)), expected);
});

test("scoped Arrow sessions preserve bound values through the SQL and JavaScript entry points", async (context) => {
  const target = new URL(
    `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`
  );

  const nativeFetch = globalThis.fetch;
  const paths = [];
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");
    paths.push(source.pathname);

    return nativeFetch(new URL(source.pathname + source.search, target), init);
  });

  const config = {
    account: "emulator",
    database: "DRIVER_TEST",
    schema: "PUBLIC",
    token: "local-test",
    username: "fixture",
  };

  const expected = [
    {
      AMOUNT: "1234567890123456789.1234",
      ID: 9_007_199_254_740_993n,
      NOTE: "from Python",
      OCTETS: Uint8Array.of(0, 255),
    },
  ];

  await Effect.runPromise(
    Effect.gen(function* readWithBothTags() {
      const sql = yield* SqlClient;

      const rows =
        yield* sql`SELECT ID, AMOUNT, TO_BINARY('00FF', 'HEX') AS OCTETS, NOTE FROM ORDERS WHERE NOTE = ${"from Python"}`;

      assert.deepEqual(rows, expected);
      const session = yield* ConnectorSession;

      const result = yield* session.execute(
        "SELECT NOTE FROM ORDERS WHERE ID = ?",
        [9_007_199_254_740_993n]
      );

      assert.equal(result.numRows, 1);
      assert.equal(result.batches[0].get(0, 0), "from Python");

      const raw =
        yield* sql`SELECT ID FROM ORDERS WHERE NOTE = ${"from Python"}`.raw;

      assert.equal(raw.batches[0].get(0, 0), expected[0].ID);
    }).pipe(
      Effect.provide(
        connectorSqlLayer({ ...config, token: Redacted.make(config.token) })
      )
    )
  );
  const client = await openSession(config);

  try {
    const rows = await Array.fromAsync(
      client.stream(
        "SELECT ID, AMOUNT, TO_BINARY('00FF','HEX') AS OCTETS, NOTE FROM ORDERS WHERE NOTE = ?",
        ["from Python"]
      )
    );

    assert.deepEqual(rows, expected);
    const empty = await client.execute("SELECT NOTE FROM ORDERS WHERE 1 = 0");
    assert.equal(empty.numRows, 0);
    assert.deepEqual(empty.names, ["NOTE"]);

    const [special] = await client.query(
      'SELECT NOTE AS "__proto__", ID AS "constructor" FROM ORDERS WHERE NOTE = ?',
      ["from Python"]
    );

    assert.equal(Object.getPrototypeOf(special), Object.prototype);
    assert.deepEqual(Object.keys(special), ["__proto__", "constructor"]);
    assert.equal(
      Object.getOwnPropertyDescriptor(special, "__proto__").value,
      "from Python"
    );
    assert.equal(special.constructor, expected[0].ID);
  } finally {
    await client.close();
  }

  const perSession = [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ];

  assert.deepEqual(paths, [...perSession, ...perSession]);
});

const verifyBulkInsert = async (client, config, responses) => {
  const effectRequest = "873bac48-af6c-42e8-9714-bcdb1f027b19";
  const jsRequest = "6a813d2d-8071-46af-b124-94fe7aa7a57f";
  const expected = [{ "number of rows inserted": 2n }];

  const effectRows = {
    columns: bulkTarget.columns.map((name) => `_${name}`),
    rows: [
      [
        -9_007_199_254_740_993n,
        "Effect: O'Reilly ?",
        "123456789012345678901234567890.1234",
        new Uint8Array([0, 255]),
      ],
      [2n, null, null, null],
    ],
    table: bulkTarget.table.map((name) => `_${name}`),
  };

  const inserted = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((snowflake) =>
        snowflake.insertRows(effectRows, { requestId: effectRequest })
      ),
      Effect.provide(
        layer({
          ...config,
          token: Redacted.make(config.token),
          transformQueryNames: (name) => name.slice(1),
        })
      )
    )
  );

  assert.deepEqual(inserted, expected);

  const jsRows = {
    ...bulkTarget,
    rows: [
      [9_223_372_036_854_775_807n, "", "-0.1200", new Uint8Array()],
      [9_007_199_254_740_993n, "JS: 雪", null, new Uint8Array([128, 1])],
    ],
  };

  assert.deepEqual(
    await client.insertRows(jsRows, { submission: { requestId: jsRequest } }),
    expected
  );
  assert.deepEqual(
    await client.insertRows(jsRows, {
      submission: { requestId: jsRequest, retry: true },
    }),
    expected
  );

  const submissions = responses.filter(
    (response) =>
      response.requestId === effectRequest || response.requestId === jsRequest
  );

  assert.deepEqual(
    submissions.map(({ method, pathname, requestId, retry }) => ({
      method,
      pathname,
      requestId,
      retry,
    })),
    [
      {
        method: "POST",
        pathname: "/api/v2/statements",
        requestId: effectRequest,
        retry: null,
      },
      {
        method: "POST",
        pathname: "/api/v2/statements",
        requestId: jsRequest,
        retry: null,
      },
      {
        method: "POST",
        pathname: "/api/v2/statements",
        requestId: jsRequest,
        retry: "true",
      },
    ]
  );
};

test(
  "Effect SQL and plain JS interoperate with the emulator's independent server",
  { timeout: 60_000 },
  async (context) => {
    const port = Number(process.env.FAKESNOW_PORT);
    assert.ok(
      Number.isInteger(port) && port >= 1 && port <= 65_535,
      "Run this test through the fakesnow Python runner"
    );
    const target = `http://127.0.0.1:${port}`;
    const hostFetch = globalThis.fetch;
    const responses = [];
    // Only the test process changes the destination. Requests and responses
    // otherwise go through the production driver, HTTP stack and gzip decoder.
    context.mock.method(globalThis, "fetch", async (input, init) => {
      const source = new URL(input);
      assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

      const response = await hostFetch(
        new URL(source.pathname + source.search, target),
        init
      );

      responses.push({
        asyncFlag: source.searchParams.get("async"),
        encoding: response.headers.get("content-encoding"),
        method: init?.method,
        partition: source.searchParams.get("partition"),
        pathname: source.pathname,
        requestId: source.searchParams.get("requestId"),
        retry: source.searchParams.get("retry"),
        status: response.status,
      });

      return response;
    });

    const config = {
      account: "emulator",
      database: "DRIVER_TEST",
      schema: "PUBLIC",
      timeout: 15,
      token: "local-test",
    };

    const rows = await Effect.runPromise(
      Effect.gen(function* readFromPython() {
        const sql = yield* SqlClient;

        return yield* sql`SELECT ID, NOTE, AMOUNT FROM ORDERS WHERE NOTE = ${"from Python"}`;
      }).pipe(
        Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
      )
    );

    assert.deepEqual(rows, [
      {
        AMOUNT: "1234567890123456789.1234",
        ID: 9_007_199_254_740_993n,
        NOTE: "from Python",
      },
    ]);
    assert.deepEqual(
      responses.map(({ asyncFlag, method, status }) => ({
        asyncFlag,
        method,
        status,
      })),
      [{ asyncFlag: "false", method: "POST", status: 200 }]
    );

    const nameTransforms = {
      transformQueryNames: (name) => name.toUpperCase(),
      transformResultNames: (name) => name.toLowerCase(),
    };

    const transformedRows = await Effect.runPromise(
      Effect.gen(function* readWithTransformedNames() {
        const sql = yield* SqlClient;

        return yield* sql`SELECT ${sql("id")}, ${sql("note")}, ${sql("amount")} FROM ${sql("orders")} WHERE ${sql("note")} = ${"from Python"}`;
      }).pipe(
        Effect.provide(
          layer({
            ...config,
            ...nameTransforms,
            token: Redacted.make(config.token),
          })
        )
      )
    );

    const expectedTransformed = [
      {
        amount: "1234567890123456789.1234",
        id: 9_007_199_254_740_993n,
        note: "from Python",
      },
    ];

    assert.deepEqual(transformedRows, expectedTransformed);
    const transformedClient = createClient({ ...config, ...nameTransforms });
    context.after(() => transformedClient.close());
    assert.deepEqual(
      await transformedClient.query(
        "SELECT ID, NOTE, AMOUNT FROM ORDERS WHERE NOTE = ?",
        ["from Python"]
      ),
      expectedTransformed
    );

    const client = createClient(config);
    context.after(() => client.close());
    assert.deepEqual(
      await Array.fromAsync(
        client.streamValues(
          'SELECT ID AS "VALUE", NOTE AS "VALUE" FROM ORDERS WHERE NOTE = ?',
          ["from Python"]
        )
      ),
      [[9_007_199_254_740_993n, "from Python"]]
    );
    const submitter = createClient({ ...config, asyncExecution: false });

    const beforeSubmit = responses.length;

    const handle = await submitter
      .submitStatement("SELECT ID, NOTE, AMOUNT FROM ORDERS WHERE NOTE = ?", [
        "from Python",
      ])
      .finally(() => submitter.close());

    const afterSubmit = responses.slice(beforeSubmit);
    assert.equal(afterSubmit.length, 1);
    assert.equal(afterSubmit[0].method, "POST");
    assert.equal(afterSubmit[0].status, 202);
    assert.equal(afterSubmit[0].asyncFlag, "true");
    assert.deepEqual(await client.getResult(handle), rows);
    const [raw] = await Array.fromAsync(client.streamRawResultBatches(handle));
    assert.equal(raw.statementHandle, handle);
    assert.deepEqual(
      raw.columns.map((column) => column.name),
      ["ID", "NOTE", "AMOUNT"]
    );
    assert.equal(raw.columns[2].scale, 4);
    assert.equal(raw.columns[2].precision, 30);
    assert.deepEqual(raw.rows, [
      ["9007199254740993", "from Python", "1234567890123456789.1234"],
    ]);

    const values = await Effect.runPromise(
      SnowflakeClient.pipe(
        Effect.flatMap((snowflake) => snowflake.getResultValues(handle)),
        Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
      )
    );

    assert.deepEqual(values, [
      [9_007_199_254_740_993n, "from Python", "1234567890123456789.1234"],
    ]);
    assert.deepEqual(
      await Array.fromAsync(transformedClient.streamResultValues(handle)),
      values
    );
    assert.ok(
      responses
        .slice(beforeSubmit + 1)
        .every(
          (response) =>
            response.method === "GET" &&
            response.pathname === `/api/v2/statements/${handle}`
        )
    );

    // Many recursive steps keep the read pending, with a one-row result
    // and the normal 15-second server-side timeout as an upper bound.
    const cancelHandle = await client.submitStatement(
      "WITH RECURSIVE counter(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM counter WHERE n < 1000000) SELECT MAX(n) AS n FROM counter"
    );

    await client.cancelStatement(cancelHandle);
    await assert.rejects(
      client.getResult(cancelHandle),
      (error) =>
        error instanceof SnowflakeError &&
        error.status === 422 &&
        error.code === "000604" &&
        error.sqlState === "57014" &&
        error.queryId === cancelHandle
    );
    const requestId = "442bb83c-f68b-46f6-a4fd-6c402af705b7";
    const insert = "INSERT INTO ORDERS VALUES (?, ?, ?)";
    const binds = [42n, "from JS", null];
    await client.query(insert, binds, { submission: { requestId } });
    await client.query(insert, binds, {
      submission: { requestId, retry: true },
    });
    await verifyBulkInsert(client, config, responses);

    let count = 0;

    const exportHandle = await client.submitStatement(
      "SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) AS N FROM TABLE(GENERATOR(ROWCOUNT => 10001)) ORDER BY N"
    );

    for await (const batch of client.streamResultBatches(exportHandle)) {
      for (const row of batch) {
        count += 1;
        assert.equal(row.N, BigInt(count));
      }
    }

    assert.equal(count, 10_001);
    let positionalCount = 0;
    const sizes = [];

    for await (const batch of client.streamResultValueBatches(exportHandle)) {
      sizes.push(batch.length);

      for (const row of batch) {
        positionalCount += 1;
        assert.deepEqual(row, [BigInt(positionalCount)]);
      }
    }

    assert.equal(positionalCount, count);
    assert.ok(sizes.length >= 2);
    assert.ok(
      responses.some(
        (response) => response.partition === "1" && response.encoding === "gzip"
      )
    );
    const invalid = "SELECT ABSENT_COLUMN FROM ORDERS";
    const failedRequestId = "cc338799-a6e7-410e-a102-4b0c6e160b24";
    let original;
    await assert.rejects(
      client.query(invalid, [], { submission: { requestId: failedRequestId } }),
      (error) => {
        original = error;

        return error instanceof SnowflakeError && error.status === 422;
      }
    );
    await assert.rejects(
      client.submitStatement(invalid, [], {
        submission: { requestId: failedRequestId, retry: true },
      }),
      (error) =>
        error instanceof SnowflakeError &&
        error.status === 200 &&
        error.sqlState === original.sqlState &&
        error.code === original.code &&
        error.queryId === original.queryId &&
        error.requestId === failedRequestId
    );
  }
);
