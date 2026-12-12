import assert from "node:assert/strict";

import { createClient } from "@rc312/snowflake/js";

globalThis.fetch = async (input, init) => {
  const request = new Request(input, init);
  assert.equal(
    request.url.split("?")[0],
    "https://promise-consumer.snowflakecomputing.com/api/v2/statements"
  );
  assert.equal(request.headers.get("Authorization"), "Bearer fixture-token");
  const { bindings, statement } = await request.json();
  assert.equal(statement, "SELECT ? AS ANSWER");
  assert.deepEqual(bindings, {
    1: { type: "FIXED", value: "9007199254740993" },
  });

  return Response.json({
    data: [["9007199254740993"]],
    resultSetMetaData: {
      partitionInfo: [{ rowCount: 1 }],
      rowType: [{ name: "ANSWER", precision: 38, scale: 0, type: "fixed" }],
    },
    statementHandle: "promise-query",
  });
};

const driver = createClient({
  account: "promise-consumer",
  token: "fixture-token",
});

try {
  assert.deepEqual(
    await driver.query("SELECT ? AS ANSWER", [9_007_199_254_740_993n]),
    [{ ANSWER: 9_007_199_254_740_993n }]
  );
} finally {
  await driver.close();
}
