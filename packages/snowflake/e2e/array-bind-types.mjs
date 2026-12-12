import assert from "node:assert/strict";

import { openSession } from "../dist/session-js.js";

const origin = process.env.ARRAY_BIND_TYPES_ORIGIN;

assert.ok(origin);

const fetchLocal = globalThis.fetch;

globalThis.fetch = (input, init) => {
  const url = new URL(input);
  assert.equal(url.origin, "https://array-bind-types.snowflakecomputing.com");

  return fetchLocal(new URL(url.pathname + url.search, origin), init);
};

const date = (iso) => ({
  type: "DATE",
  value: String(Date.parse(`${iso}T00:00:00.000Z`)),
});

const bind = (type, value) => ({ type, value });

const session = await openSession({
  account: "array-bind-types",
  database: "ARRAY_BIND_TYPES_DB",
  parameters: { TIMEZONE: "UTC" },
  schema: "PUBLIC",
  token: "fixture",
  username: "fixture",
});

try {
  await session.transaction(async (transaction) => {
    const inserted = await transaction.insertRows(
      {
        columns: [
          "ID",
          "AMOUNT",
          "FRACTION",
          "FLAG",
          "ON_DATE",
          "AT_TIME",
          "NTZ",
          "LTZ",
          "TZ",
        ],
        rows: [
          [
            4n,
            bind("FIXED", "9007199254740993.1250"),
            1.25,
            true,
            date("1970-01-02"),
            bind("TIME", "45296123456000"),
            new Date("1970-01-01T00:00:00.875Z"),
            bind("TIMESTAMP_LTZ", "250000000"),
            bind("TIMESTAMP_TZ", "250000000 1770"),
          ],
          [
            5n,
            bind("FIXED", "-0.0001"),
            -0.625,
            false,
            date("2000-02-29"),
            bind("TIME", "3723250000000"),
            new Date("2000-02-29T01:02:03.250Z"),
            bind("TIMESTAMP_LTZ", "1875000000"),
            bind("TIMESTAMP_TZ", "1875000000 1140"),
          ],
          [
            6n,
            ...[
              "FIXED",
              "REAL",
              "BOOLEAN",
              "DATE",
              "TIME",
              "TIMESTAMP_NTZ",
              "TIMESTAMP_LTZ",
              "TIMESTAMP_TZ",
            ].map((type) => bind(type, null)),
          ],
        ],
        table: ["ARRAY_TYPED_VALUES"],
      },
      { bindingMode: "array" }
    );

    assert.deepEqual(inserted, [{ "number of rows inserted": 3n }]);
  });
} finally {
  await session.close();
  globalThis.fetch = fetchLocal;
}
