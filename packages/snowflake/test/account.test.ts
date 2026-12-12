import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { generateKeyPairSync } from "node:crypto";
import { test } from "node:test";

import { createClient } from "../src/js.ts";

const emptyResult = {
  data: [],
  resultSetMetaData: { numRows: 0, rowType: [] },
  statementHandle: "query-id",
};

test("keeps a trusted host override separate from the key-pair identity", async (t) => {
  const { privateKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
    privateKeyEncoding: { format: "pem", type: "pkcs8" },
    publicKeyEncoding: { format: "der", type: "spki" },
  });

  const request = t.mock.method(
    globalThis,
    "fetch",
    (url: URL, init: RequestInit) => {
      assert.equal(
        url.origin,
        "https://myorg-routing.privatelink.snowflakecomputing.com:8443"
      );
      const headers = new Headers(init.headers);
      assert.equal(
        headers.get("x-snowflake-authorization-token-type"),
        "KEYPAIR_JWT"
      );

      const [, payload] = (headers.get("authorization") ?? "").split(".");
      assert.ok(payload);
      const claims = JSON.parse(Buffer.from(payload, "base64url").toString());
      assert.equal(claims.sub, "MYORG-MY_ACCOUNT.SERVICE_USER");

      return Promise.resolve(Response.json(emptyResult));
    }
  );

  const client = createClient({
    account: "myorg-my_account",
    host: "myorg-routing.privatelink.snowflakecomputing.com:8443",
    privateKey,
    username: "service_user",
  });

  t.after(() => client.close());

  assert.deepEqual(await client.query("select 1"), []);
  assert.equal(request.mock.callCount(), 1);
});

test("derives default HTTPS hosts for named, regional, PrivateLink and China accounts", async (t) => {
  const seen: string[] = [];
  t.mock.method(globalThis, "fetch", (url: URL) => {
    seen.push(url.origin);

    return Promise.resolve(Response.json(emptyResult));
  });

  const accounts = [
    "myorg-my_account",
    "xy12345.us-east-2.aws",
    "xy12345.us-east-2.privatelink",
    "xy12345.cn-northwest-1.aws",
  ];

  const clients = accounts.map((account) =>
    createClient({ account, token: "test-token" })
  );

  t.after(() => Promise.all(clients.map((client) => client.close())));

  await Promise.all(clients.map((client) => client.query("select 1")));
  assert.deepEqual(seen.toSorted(), [
    "https://myorg-my_account.snowflakecomputing.com",
    "https://xy12345.cn-northwest-1.aws.snowflakecomputing.cn",
    "https://xy12345.us-east-2.aws.snowflakecomputing.com",
    "https://xy12345.us-east-2.privatelink.snowflakecomputing.com",
  ]);
});

test("rejects malformed hosts before dispatching a request", async (t) => {
  const request = t.mock.method(globalThis, "fetch", () =>
    Promise.reject(new Error("Unexpected HTTP request"))
  );

  const hosts = [
    "https://example.test",
    "example.test/",
    "example.test?query",
    "example.test#fragment",
    "example.test\\wrong.test",
    "private@example.test",
    "example.test:0",
    "example.test:65536",
    "127.1",
    "0x7f000001",
    "example..test",
    "example.test\n",
    "K.example.test",
  ];

  const clients = hosts.map((host) =>
    createClient({ account: "myorg-my_account", host, token: "test-token" })
  );

  t.after(() => Promise.all(clients.map((client) => client.close())));

  await Promise.all(
    clients.map((client) =>
      assert.rejects(client.query("select 1"), /invalid snowflake host/iu)
    )
  );
  assert.equal(request.mock.callCount(), 0);
});
