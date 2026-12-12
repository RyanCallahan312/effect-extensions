import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect } from "effect";

import { createClient } from "../src/js.ts";
import { openSession } from "../src/session-js.ts";
import { decodeSnowflakeRows, encodeSnowflakeBindings } from "../src/values.ts";
import type { SnowflakeColumn } from "../src/values.ts";

const ints = "[-2147483648, 0, 2147483647]";
const floats = "[0.100000,-0,3.4028235e38]";

const columns = [
  {
    fields: [{ type: "fixed" }],
    name: "I",
    type: "vector",
    vectorDimension: 3,
  },
  { fields: [{ type: "real" }], name: "F", type: "vector", vectorDimension: 3 },
  { name: "A", type: "array" },
  { name: "N", scale: 0, type: "fixed" },
];

const raw = [
  [ints, floats, "[1.0000]", "9007199254740993"],
  [null, null, "[]", "0"],
];

const expected = [
  {
    A: "[1.0000]",
    F: [0.1, -0, 3.4028235e38],
    I: [-2_147_483_648, 0, 2_147_483_647],
    N: 9_007_199_254_740_993n,
  },
  { A: "[]", F: null, I: null, N: 0n },
];

const collect = async <A>(iterable: AsyncIterable<A>) => {
  const result: A[] = [];

  for await (const value of iterable) {
    result.push(value);
  }

  return result;
};

test("VECTOR cells produce exact JS arrays through both JSON clients while raw SQL API cells remain text", async (context) => {
  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const target = new URL(input);

      const hasStatement =
        target.pathname === "/api/v2/statements" ||
        target.pathname === "/queries/v1/query-request";

      const request = hasStatement
        ? await new Request(target, init).json()
        : {};

      const statement = request.statement ?? request.sqlText;

      const cells =
        statement === "SELECT bad vector"
          ? [["[1,2.5,3]", floats, "[]", "0"], ...raw.slice(1)]
          : raw;

      switch (target.pathname) {
        case "/session/v1/login-request": {
          return Response.json({ data: { token: "session" }, success: true });
        }

        case "/session": {
          return Response.json({ success: true });
        }

        case "/queries/v1/query-request": {
          return Response.json({
            data: {
              queryId: "fixture-vector",
              queryResultFormat: "json",
              rowset: cells,
              rowtype: columns,
              statementTypeId: 4096,
              total: 2,
            },
            success: true,
          });
        }

        case "/api/v2/statements": {
          return Response.json({
            data: cells,
            resultSetMetaData: {
              partitionInfo: [{ rowCount: 2 }],
              rowType: columns,
            },
            statementHandle: "fixture-vector",
          });
        }

        default: {
          throw new Error("Unexpected fixture URL");
        }
      }
    }
  );

  const config = { account: "fixture", token: "fixture" };

  const client = createClient({
    ...config,
    transformResultNames: (name) => name.toLowerCase(),
  });

  context.after(client.close);
  const session = await openSession({ ...config, username: "fixture" });
  context.after(session.close);

  assert.deepEqual(
    await client.query("SELECT vectors", undefined, {
      withoutTransforms: true,
    }),
    expected
  );
  assert.deepEqual(
    await client.query("SELECT vectors"),
    expected.map(({ A: a, F: f, I: i, N: n }) => ({ a, f, i, n }))
  );

  const [batch] = await collect(client.streamRawBatches("SELECT vectors"));
  assert.deepEqual(batch?.rows, raw);
  assert.deepEqual(batch?.columns.slice(0, 2), [
    { ...columns[0], vectorElementType: "INT" },
    { ...columns[1], vectorElementType: "FLOAT" },
  ]);
  assert.deepEqual(await session.query("SELECT vectors"), expected);
  assert.deepEqual(
    await collect(session.streamValues("SELECT vectors")),
    expected.map(({ I, F, A, N }) => [I, F, A, N])
  );

  await assert.rejects(client.query("SELECT bad vector"), {
    operation: "decode",
  });
  await assert.rejects(session.query("SELECT bad vector"), {
    operation: "decode",
  });
});

test("rejects malformed vector cells and enforces dimensions and known element types", async () => {
  const base = { name: "V", type: "VECTOR" } satisfies SnowflakeColumn;

  const cases: readonly (readonly [SnowflakeColumn, string])[] = [
    [base, "[]"],
    [base, '{"private":123}'],
    [base, "[null]"],
    [base, "[1,[2]]"],
    [base, '[1,"2"]'],
    [base, "[true]"],
    [base, "[1e309]"],
    [base, "[1,]"],
    [base, `[${"0,".repeat(4096)}0]`],
    [{ ...base, vectorDimension: 2 }, "[1]"],
    [{ ...base, vectorElementType: "INT" }, "[1.25]"],
    [{ ...base, vectorElementType: "INT" }, "[2147483648]"],
    [{ ...base, vectorElementType: "INT" }, "[-2147483649]"],
    [{ ...base, vectorElementType: "FLOAT" }, "[3.5e38]"],
  ];

  const failed = await Effect.runPromise(
    Effect.forEach(([metadata, wire]: readonly [SnowflakeColumn, string]) =>
      Effect.flip(decodeSnowflakeRows([metadata], [[wire]], "array"))
    )(cases)
  );

  for (const error of failed) {
    assert.equal(error.operation, "decode");
    assert.equal(error.columnIndex, 0);
    assert.equal(error.rowIndex, 0);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }

  const zeroes = Array.from({ length: 4096 }, () => 0);

  const result = await Effect.runPromise(
    decodeSnowflakeRows(
      [{ ...base, vectorDimension: 4096 }],
      [[JSON.stringify(zeroes)]],
      "array"
    )
  );

  assert.deepEqual(result, [[zeroes]]);

  const binding = await Effect.runPromise(
    Effect.flip(encodeSnowflakeBindings([[1, 2]]))
  );

  assert.equal(binding.operation, "bind");
});
