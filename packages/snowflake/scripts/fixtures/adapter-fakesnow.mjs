import assert from "node:assert/strict";
import process from "node:process";

import { verifyEmulatedAdapter } from "./adapter-consumer.mjs";
import { compileDrizzleQuery } from "./drizzle-adapter.mjs";

const port = Number(process.env.SNOWFLAKE_PACKED_FAKESNOW_PORT);

assert.ok(Number.isInteger(port) && port > 0 && port <= 65_535);

const nativeFetch = globalThis.fetch;

globalThis.fetch = (input, init) => {
  const request = new Request(input, init);
  const source = new URL(request.url);
  assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

  const target = new URL(
    source.pathname + source.search,
    `http://127.0.0.1:${port}`
  );

  return nativeFetch(new Request(target, request));
};

try {
  await verifyEmulatedAdapter(
    {
      account: "emulator",
      resultFormat: "json",
      token: "local-test",
      username: "fixture",
    },
    compileDrizzleQuery
  );
} finally {
  globalThis.fetch = nativeFetch;
}
