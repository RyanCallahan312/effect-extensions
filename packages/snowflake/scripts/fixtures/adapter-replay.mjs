import assert from "node:assert/strict";
import process from "node:process";

import {
  adapterSql,
  id,
  note,
  privateBind,
  verifyAdapter,
} from "./adapter-consumer.mjs";

const { insert, invalid, remove, select, selectJoin, update } = adapterSql;
const useDrizzle = process.argv.includes("--drizzle");
const queryId = "a08459a8-330b-4976-b766-ef6923ea420e";
const credential = "private-fixture-token";
const login = "/session/v1/login-request";
const logout = "/session";
const number = (name) => ({ name, precision: 38, scale: 0, type: "fixed" });
const text = (name) => ({ name, type: "text" });
const columns = [number("ID"), text("NOTE")];

const result = (rowtype, rowset, statementTypeId = 4096) => ({
  data: {
    queryId,
    queryResultFormat: "json",
    rowset,
    rowtype,
    statementTypeId,
    total: rowset.length,
  },
  success: true,
});

const sessionStatus = result([text("status")], [["Done"]], 20_480);

const dml = (operation, type) =>
  result([number(`number of rows ${operation}`)], [["1"]], type);

const fixtureIntegers = new Set([id, id + 1n]);

const wireBindings = (values) =>
  Object.fromEntries(
    values.map((value, index) => [
      String(index + 1),
      {
        type: fixtureIntegers.has(value) ? "FIXED" : "TEXT",
        value: String(value),
      },
    ])
  );

const statements = [
  [
    selectJoin,
    "writer",
    [id, note],
    result([number("value"), text("value")], [[String(id), note]]),
  ],
  ["BEGIN TRANSACTION", "writer", [], sessionStatus],
  [insert, "writer", [id + 1n, note], dml("inserted", 12_544)],
  [update, "writer", [privateBind, id + 1n], dml("updated", 13_056)],
  [
    select,
    "writer",
    [id + 1n],
    result(columns, [[String(id + 1n), privateBind]]),
  ],
  [select, "reader", [id + 1n], result(columns, [])],
  [remove, "writer", [id], dml("deleted", 12_800)],
  [
    invalid,
    "writer",
    [privateBind],
    {
      code: "002003",
      data: { queryId, sqlState: "42000" },
      message: `Private provider message: ${credential}, ${privateBind}, ${invalid}`,
      success: false,
    },
  ],
  ["ROLLBACK", "writer", [], sessionStatus],
  [select, "reader", [id], result(columns, [[String(id), note]])],
  [select, "reader", [id + 1n], result(columns, [])],
];

const issuedSessions = [];
const closedSessions = [];

const replay = async (input, init) => {
  const request = new Request(input, init);
  const url = new URL(request.url);
  assert.equal(url.origin, "https://adapter-fixture.snowflakecomputing.com");

  if (url.pathname === login) {
    const token = ["reader", "writer", "replacement"][issuedSessions.length];
    assert.ok(token, "unexpected connector login");
    const { data } = await request.json();
    assert.equal(data.TOKEN, credential);
    issuedSessions.push(token);

    return Response.json({ data: { token }, success: true });
  }

  if (url.pathname === logout) {
    const authorization = request.headers.get("Authorization");

    const token = issuedSessions.find(
      (issued) => authorization === `Snowflake Token="${issued}"`
    );

    assert.ok(token);
    assert.ok(!closedSessions.includes(token));
    assert.equal(url.searchParams.get("delete"), "true");
    closedSessions.push(token);

    return Response.json({ success: true });
  }

  assert.equal(url.pathname, "/queries/v1/query-request");
  const next = statements.shift();
  assert.ok(next, "unexpected statement");
  const [operation, session, bindings, response] = next;
  assert.equal(
    request.headers.get("Authorization"),
    `Snowflake Token="${session}"`,
    `${url.pathname} while replaying ${operation}`
  );
  const body = await request.json();
  assert.equal(body.sqlText, operation);
  assert.deepEqual(body.bindings ?? {}, wireBindings(bindings));

  return Response.json(response);
};

const nativeFetch = globalThis.fetch;
const replayErrors = [];

globalThis.fetch = async (...args) => {
  try {
    return await replay(...args);
  } catch (error) {
    replayErrors.push(error);
    throw error;
  }
};

try {
  const drizzle = useDrizzle
    ? await import("./drizzle-adapter.mjs")
    : undefined;

  await verifyAdapter(
    {
      account: "adapter-fixture",
      resultFormat: "json",
      token: credential,
      username: "fixture",
    },
    drizzle?.compileDrizzleQuery
  );
  assert.deepEqual(statements, []);
  assert.deepEqual(new Set(closedSessions), new Set(issuedSessions));
} catch (error) {
  throw new AggregateError(
    [...replayErrors, error],
    "Packed adapter replay failed",
    { cause: error }
  );
} finally {
  globalThis.fetch = nativeFetch;
}
