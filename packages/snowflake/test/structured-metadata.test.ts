import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import type { Schema } from "effect";

import { createClient, SnowflakeError } from "../src/js.ts";
import { openSession, SessionError } from "../src/session-js.ts";
import type { SnowflakeColumn, SnowflakeField } from "../src/values.ts";

const config = { account: "fixture", token: "fixture", username: "fixture" };
const queryId = "structured-metadata";
const cell = '{"__proto__":"snow","items":[]}';

const expected = [
  {
    fields: [
      { byteLength: 16, name: "__proto__", nullable: false, type: "text" },
      {
        fields: [
          {
            fields: [
              { nullable: false, type: "text" },
              {
                fields: [
                  {
                    fields: [{ precision: 38, scale: 0, type: "REAL" }],
                    name: "VECTOR",
                    type: "VECTOR",
                    vectorDimension: 2,
                    vectorElementType: "FLOAT",
                  },
                ],
                name: "",
                type: "future_type",
              },
            ],
            name: null,
            type: "map",
          },
        ],
        name: "__proto__",
        nullable: true,
        type: "array",
      },
      { fields: [], name: "empty", type: "object" },
      { name: "untyped", type: "object" },
    ],
    name: "RESULT",
    type: "object",
  },
] satisfies readonly SnowflakeColumn[];

const rawFields = [
  {
    byteLength: 16,
    isNullable: true,
    name: "__proto__",
    nullable: false,
    type: "text",
  },
  {
    fields: [
      {
        fields: [
          { nullable: false, type: "text" },
          {
            fields: [
              {
                fields: [{ precision: 38, scale: 0, type: "REAL" }],
                name: "VECTOR",
                type: "VECTOR",
                vectorDimension: 2,
              },
            ],
            futureProperty: { accepted: true },
            name: "",
            type: "future_type",
          },
        ],
        name: null,
        type: "map",
      },
    ],
    name: "__proto__",
    nullable: true,
    type: "array",
  },
  { fields: [], name: "empty", type: "object" },
  { fields: null, name: "untyped", type: "object" },
];

const fixture = (
  context: TestContext,
  getFields: () => Schema.Json = () => rawFields
) => {
  const paths: string[] = [];

  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const { pathname } = new URL(input);
      paths.push(pathname);

      if (pathname === "/session/v1/login-request") {
        return Response.json({ data: { token: "session" }, success: true });
      }

      if (pathname === "/session") {
        return Response.json({ success: true });
      }

      const columns = [{ fields: getFields(), name: "RESULT", type: "object" }];

      if (pathname === "/api/v2/statements") {
        return Response.json({
          data: [[cell]],
          resultSetMetaData: { rowType: columns },
          statementHandle: queryId,
        });
      }

      assert.equal(pathname, "/queries/v1/query-request");

      const body = await new Request(input, init).json();

      return Response.json({
        data: {
          queryId,
          queryResultFormat: "json",
          rowset: body.describeOnly === true ? [] : [[cell]],
          rowtype: columns,
          statementTypeId: 4096,
        },
        success: true,
      });
    }
  );

  return paths;
};

const assertFrozen = (fields: readonly SnowflakeField[]) => {
  assert.ok(Object.isFrozen(fields));

  for (const field of fields) {
    assert.ok(Object.isFrozen(field));

    if (field.fields !== undefined) {
      assertFrozen(field.fields);
    }
  }
};

test("describe, indexed connector results and SQL API raw batches preserve frozen ordered fields", async (context) => {
  const paths = fixture(context);
  const session = await openSession(config);
  const client = createClient(config);

  context.after(session.close);
  context.after(() => client.close());

  const described = await session.describe("SELECT typed");
  const indexed = await session.execute("SELECT typed");

  const batches = client.streamRawBatches("SELECT typed");
  const reader = batches[Symbol.asyncIterator]();

  const raw = await reader.next();

  assert.deepEqual(described, { columns: expected, queryId });
  assert.deepEqual(indexed.columns, expected);
  assert.equal(indexed.batches[0]?.get(0, 0), cell);
  assert.equal(raw.done, false);
  assert.deepEqual(raw.value?.columns, expected);
  assert.deepEqual(raw.value?.rows, [[cell]]);
  assertFrozen(described.columns);
  assert.ok(indexed.columns);
  assertFrozen(indexed.columns);
  assert.ok(raw.value?.columns);
  assertFrozen(raw.value.columns);

  const end = await reader.next();

  assert.equal(end.done, true);
  assert.deepEqual(paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/api/v2/statements",
  ]);
});

test("describing deeply nested fields preserves metadata without a call-stack limit", async (context) => {
  let fields: Schema.Json = [{ nullable: false, type: "text" }];

  for (let depth = 0; depth < 256; depth += 1) {
    fields = [{ fields, type: "array" }];
  }

  fixture(context, () => fields);
  const session = await openSession(config);
  const client = createClient(config);
  context.after(session.close);
  context.after(() => client.close());

  const { columns } = await session.describe("SELECT deeply_nested");
  const batches = client.streamRawBatches("SELECT deeply_nested");
  const reader = batches[Symbol.asyncIterator]();
  const raw = await reader.next();

  assert.equal(raw.done, false);

  for (const result of [columns, raw.value?.columns]) {
    let nested = result?.[0]?.fields;

    for (let depth = 0; depth < 256; depth += 1) {
      assert.equal(nested?.length, 1);
      assert.equal(nested[0]?.type, "array");
      assert.ok(Object.isFrozen(nested[0]));
      nested = nested[0]?.fields;
    }

    assert.deepEqual(nested, [{ nullable: false, type: "text" }]);
  }

  const end = await reader.next();
  assert.equal(end.done, true);
});

test("SQL API and connector reject malformed or oversized descriptors without leaking metadata", async (context) => {
  let fields: Schema.Json = rawFields;
  fixture(context, () => fields);
  const client = createClient(config);

  context.after(() => client.close());

  for (const invalid of [
    [{ name: "private-field" }],
    [{ name: "private-field", precision: "private", type: "fixed" }],
    [{ fields: "private-fields", type: "map" }],
    [{ nullable: "private-type", type: "text" }],
    [{ fields: [{ type: "text" }], type: "vector" }],
    Array.from({ length: 16_385 }, () => ({ type: "text" })),
  ]) {
    fields = invalid;

    // oxlint-disable-next-line no-await-in-loop -- Exercise each invalid wire response.
    await assert.rejects(client.query("SELECT invalid"), {
      message: "Snowflake returned an unexpected response",
      name: SnowflakeError.name,
    });

    // oxlint-disable-next-line no-await-in-loop -- An invalid response may retire its physical session.
    const session = await openSession(config);

    try {
      // oxlint-disable-next-line no-await-in-loop -- Exercise each invalid wire response.
      await assert.rejects(session.describe("SELECT invalid"), {
        kind: "protocol",
        message: "Snowflake returned invalid connector description metadata",
        name: SessionError.name,
        operation: "describe",
      });
    } finally {
      // oxlint-disable-next-line no-await-in-loop -- Retire the individual fixture session.
      await session.close();
    }
  }
});
