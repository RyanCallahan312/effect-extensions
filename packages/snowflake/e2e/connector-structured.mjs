import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted } from "effect";

import { openSession } from "../dist/session-js.js";
import { ConnectorSession, describe, layer } from "../dist/session.js";

const sql = process.env.STRUCTURED_FIXTURE_SQL;
const arrowSql = process.env.STRUCTURED_FIXTURE_ARROW_SQL;
const nativeSql = process.env.STRUCTURED_FIXTURE_NATIVE_SQL;
const nativeMetadata = JSON.parse(process.env.STRUCTURED_FIXTURE_NATIVE_PYTHON);
const expected = JSON.parse(process.env.STRUCTURED_FIXTURE_PYTHON);
const rows = JSON.parse(process.env.STRUCTURED_FIXTURE_ROWS);

const normalize = ({ name, nullable, precision, scale, type, fields }) => ({
  fields: fields?.length ? fields.map(normalize) : null,
  name: name ?? null,
  nullable,
  precision: precision ?? null,
  scale: scale ?? null,
  type: type.toLowerCase(),
});

const verifyFields = (columns) => {
  assert.deepEqual(columns.map(normalize), expected);
  const [object, map, undeclared, empty, nullFields] = columns;
  assert.equal(object.fields[0].name, 'Quoted "Label"');
  assert.equal(Object.hasOwn(object.fields[0].fields[0], "name"), false);
  assert.equal(Object.hasOwn(map.fields[0], "name"), false);
  assert.equal(map.fields[1].name, null);
  assert.equal(Object.hasOwn(undeclared, "fields"), false);
  assert.deepEqual(empty.fields, []);
  assert.equal(Object.hasOwn(nullFields, "fields"), false);
};

const verifyRows = (result, format) => {
  assert.equal(result.format, format);
  assert.equal(result.numRows, rows.length);
  verifyFields(result.columns);

  const observed = result.batches.flatMap((batch) =>
    Array.from({ length: batch.numRows }, (_unused, row) =>
      expected.map((_column, index) => batch.get(row, index))
    )
  );

  assert.deepEqual(observed, rows);
};

const verifyNative = (result) => {
  assert.equal(result.format, "arrow");
  assert.deepEqual(result.names, ["ARRAY_VALUE", "OBJECT_VALUE", "MAP_VALUE"]);
  assert.deepEqual(result.columns.map(normalize), nativeMetadata);
  assert.equal(result.numRows, 3);
  assert.deepEqual(
    result.batches.map(({ numRows }) => numRows),
    [2, 1]
  );
  const [first, second] = result.batches;

  assert.deepEqual(first.get(0, 0), ["9007199254740993.1250", null, "-0.0010"]);
  assert.deepEqual(first.get(0, 1), {
    'Quoted "Label"': ["1.2500", null],
    SIGNED: -9_007_199_254_740_993n,
    ["__proto__"]: "safe data",
  });
  assert.equal(Object.getPrototypeOf(first.get(0, 1)), Object.prototype);
  assert.ok(Object.hasOwn(first.get(0, 1), "__proto__"));

  const map = first.get(0, 2);
  assert.ok(map instanceof Map);
  assert.deepEqual(
    [...map],
    [
      ["雪", 9_007_199_254_740_993n],
      ["__proto__", null],
      [" spaced ", -42n],
    ]
  );
  assert.notEqual(
    first.get(0, 2),
    map,
    "each physical MAP read returns its own Map"
  );
  assert.deepEqual(first.get(1, 0), []);
  assert.deepEqual(first.get(1, 1), {
    'Quoted "Label"': [],
    SIGNED: 0n,
    ["__proto__"]: null,
  });
  assert.deepEqual(first.get(1, 2), new Map());
  assert.deepEqual(
    [second.get(0, 0), second.get(0, 1), second.get(0, 2)],
    [null, null, null]
  );
};

test("describes and reads recursive metadata in JSON and native Arrow results", async (context) => {
  const native = globalThis.fetch;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(
      source.origin,
      "https://structured-fixture.snowflakecomputing.com"
    );

    return native(
      new URL(
        source.pathname + source.search,
        process.env.STRUCTURED_FIXTURE_ORIGIN
      ),
      init
    );
  });

  const config = {
    account: "structured-fixture",
    resultFormat: "json",
    token: "local-test",
    username: "fixture",
  };

  const session = await openSession(config);

  try {
    const description = await session.describe(sql);
    verifyFields(description.columns);
    verifyRows(await session.execute(sql), "json");
    verifyRows(await session.execute(arrowSql), "arrow");
    verifyNative(await session.execute(nativeSql));
  } finally {
    await session.close();
  }

  await Effect.runPromise(
    Effect.gen(function* verifyStructuredMetadata() {
      const service = yield* ConnectorSession;
      const description = yield* describe(sql);
      verifyFields(description.columns);
      verifyRows(yield* service.execute(sql), "json");
      verifyRows(yield* service.execute(arrowSql), "arrow");
      verifyNative(yield* service.execute(nativeSql));
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});
