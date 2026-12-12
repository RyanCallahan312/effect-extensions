import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Stream } from "effect";

import { SessionNaming } from "../src/internal/session-reservation.ts";
import { openPool, openSession, SessionError } from "../src/session-js.ts";
import { ConnectorSession, insertRows } from "../src/session.ts";

const input = {
  columns: ["id", 'payload"quoted'],
  rows: [
    [9_007_199_254_740_993n, "payload ' stays bound"],
    [0n, null],
  ],
  table: ["my.schema", "target"],
} as const;

const transformedSql =
  'INSERT INTO "MY.SCHEMA"."TARGET" ("ID", "PAYLOAD""QUOTED") VALUES (?, ?), (?, ?)';

const plainSql =
  'INSERT INTO "my.schema"."target" ("id", "payload""quoted") VALUES (?, ?), (?, ?)';

const wireBindings = {
  1: { type: "FIXED", value: "9007199254740993" },
  2: { type: "TEXT", value: "payload ' stays bound" },
  3: { type: "FIXED", value: "0" },
  4: { type: "TEXT", value: null },
};

test("binds structured inserts through JS direct, reserved and pooled transaction sessions", async (context) => {
  const control: { sqlText: string; token: string | null }[] = [];
  const inserts: typeof control = [];
  let logins = 0;
  context.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    if (url.pathname === "/session/v1/login-request") {
      logins += 1;

      return Promise.resolve(
        Response.json({ data: { token: `session-${logins}` }, success: true })
      );
    }

    if (url.pathname === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    const { bindings, sqlText } = JSON.parse(String(init.body));
    const token = new Headers(init.headers).get("authorization");
    const insert = sqlText === plainSql || sqlText === transformedSql;

    if (insert) {
      assert.deepEqual(bindings, wireBindings);
      inserts.push({ sqlText, token });
    } else {
      control.push({ sqlText, token });
    }

    return Promise.resolve(
      Response.json({
        data: {
          queryId: "result",
          queryResultFormat: "json",
          rowset: insert ? [["2"]] : [],
          rowtype: insert ? [{ name: "COUNT", scale: 0, type: "fixed" }] : [],
          statementTypeId: insert ? 12_544 : 20_480,
        },
        success: true,
      })
    );
  });

  const config = {
    account: "fixture",
    token: "local",
    transformQueryNames: (name: string) => name.toUpperCase(),
    transformResultNames: (name: string) => name.toLowerCase(),
    username: "fixture",
  };

  const direct = await openSession(config);
  context.after(direct.close);
  assert.deepEqual(await direct.insertRows(input), [{ count: 2n }]);
  assert.deepEqual(
    await direct.withSession((session) =>
      session.insertRows(input, { withoutTransforms: true })
    ),
    [{ COUNT: 2n }]
  );
  const submitsBeforeInvalidInsert = inserts.length + control.length;
  await assert.rejects(
    direct.insertRows({
      ...input,
      rows: [
        [1n, "private-bind-value"],
        [2n, Number.NaN],
      ],
      table: ["private-table-name"],
    }),
    (error) => {
      assert.ok(error instanceof SessionError);
      assert.equal(error.kind, "configuration");
      assert.equal(error.operation, "bind");
      assert.equal(error.rowIndex, 1);
      assert.equal(error.columnIndex, 1);
      assert.equal(error.parameterIndex, 3);
      assert.doesNotMatch(
        `${error.message} ${JSON.stringify(error)}`,
        /private-|INSERT INTO|NaN/u
      );

      return true;
    }
  );
  assert.equal(inserts.length + control.length, submitsBeforeInvalidInsert);

  const pool = await openPool(config, { maxConnections: 1 });
  context.after(pool.close);
  assert.deepEqual(
    await pool.transaction((transaction) => transaction.insertRows(input)),
    [{ count: 2n }]
  );
  assert.deepEqual(inserts, [
    { sqlText: transformedSql, token: 'Snowflake Token="session-1"' },
    { sqlText: plainSql, token: 'Snowflake Token="session-1"' },
    { sqlText: transformedSql, token: 'Snowflake Token="session-2"' },
  ]);
  assert.deepEqual(control, [
    { sqlText: "BEGIN TRANSACTION", token: 'Snowflake Token="session-2"' },
    { sqlText: "COMMIT", token: 'Snowflake Token="session-2"' },
  ]);
});

test("uses contextual INSERT with ordered explicit bindings on legacy services", async () => {
  const session = ConnectorSession.of({
    execute: () => Effect.die("unexpected execute"),
    query: (sql, binds) => {
      assert.equal(sql, transformedSql);
      assert.deepEqual(binds, Object.values(wireBindings));

      return Effect.succeed([{ inserted: 2n }]);
    },
    queryValues: () => Effect.die("unexpected queryValues"),
    [SessionNaming]: { transformQueryNames: (name) => name.toUpperCase() },
    stream: () => Stream.empty,
    streamArrowBatches: () => Stream.empty,
    streamValues: () => Stream.empty,
  });

  assert.deepEqual(
    await Effect.runPromise(
      insertRows(input).pipe(Effect.provideService(ConnectorSession, session))
    ),
    [{ inserted: 2n }]
  );
});
