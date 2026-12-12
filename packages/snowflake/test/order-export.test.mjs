import assert from "node:assert/strict";
import { test } from "node:test";

import { openPool } from "@rc312/snowflake/session-js";

import { createOrderExport } from "../examples/order-export.mjs";

const gateway = "https://app.example.test/api/orders.ndjson";
const tenantId = "authenticated-tenant";
const config = { account: "fixture", token: "fixture", username: "fixture" };
const authentication = () => Promise.resolve(tenantId);

const mockOrders = (context, chunk) => {
  const paths = [];
  context.mock.method(globalThis, "fetch", async (url, init) => {
    const { pathname } = new URL(url);
    paths.push(pathname);

    switch (pathname) {
      case "/session/v1/login-request": {
        return Response.json({ data: { token: "physical" }, success: true });
      }

      case "/queries/v1/query-request": {
        const { bindings, sqlText } = await new Request(url, init).json();
        const next = sqlText === "SELECT next";

        if (!next) {
          assert.equal(
            sqlText,
            "SELECT ID, AMOUNT, RECEIPT\nFROM ORDERS\nWHERE TENANT_ID = ? AND ID > ?\nORDER BY ID"
          );
          assert.deepEqual(bindings, {
            1: { type: "TEXT", value: tenantId },
            2: { type: "FIXED", value: "9007199254740992" },
          });
        }

        return Response.json({
          data: {
            chunks: next
              ? undefined
              : [{ rowCount: 1, url: "https://storage.example.test/chunk" }],
            queryId: "7806d0bb-7bec-485f-9c0e-ccb619b0cbe9",
            queryResultFormat: "json",
            rowset: [["9007199254740993", "100000000000000000.0001", "00ff"]],
            rowtype: [
              { name: "ID", scale: 0, type: "fixed" },
              { name: "AMOUNT", scale: 4, type: "fixed" },
              { name: "RECEIPT", type: "binary" },
            ],
            statementTypeId: 4096,
            total: next ? 1 : 2,
          },
          success: true,
        });
      }

      case "/chunk": {
        assert.ok(init.signal);

        return chunk(init.signal);
      }

      case "/session": {
        return Response.json({ success: true });
      }

      default: {
        throw new Error("Unexpected fixture request");
      }
    }
  });

  return paths;
};

test("the gateway accepts only the authenticated application operation", async () => {
  const pool = {
    streamValues: () =>
      assert.fail("Invalid requests must never reach Snowflake"),
  };

  const handle = createOrderExport(pool, authentication);

  const invalid = [
    "?sql=SELECT%201",
    "?after=1&after=2",
    "?tenantId=other",
    "?after=-1",
    "?after=01",
    "?after=1e8",
    `?after=${"9".repeat(39)}`,
  ];

  const errors = await Promise.all(
    invalid.map((query) => handle(new Request(gateway + query)))
  );

  assert.deepEqual(
    errors.map(({ status }) => status),
    invalid.map(() => 400)
  );
  const unsupported = await handle(new Request(gateway, { method: "POST" }));
  assert.equal(unsupported.status, 405);
  assert.equal(unsupported.headers.get("allow"), "GET");
  const unauthenticated = createOrderExport(pool, () => Promise.resolve());
  const unauthorized = await unauthenticated(new Request(gateway));
  assert.equal(unauthorized.status, 401);
});

test("gateway NDJSON encodes exact values and only pulls as the HTTP reader requests rows", async (context) => {
  const paths = mockOrders(context, () =>
    Promise.resolve(new Response('["9007199254740994",null,null]'))
  );

  const pool = await openPool(config, { maxConnections: 1 });
  context.after(pool.close);
  const handle = createOrderExport(pool, authentication);

  const response = await handle(
    new Request(`${gateway}?after=9007199254740992`)
  );

  assert.equal(response.status, 200);
  assert.equal(
    response.headers.get("content-type"),
    "application/x-ndjson; charset=utf-8"
  );
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.deepEqual(paths, []);

  const reader = response.body?.getReader();
  assert.ok(reader);
  const decode = new TextDecoder();
  const first = await reader.read();
  assert.equal(
    decode.decode(first.value),
    '{"amount":"100000000000000000.0001","id":"9007199254740993","receiptHex":"00ff"}\n'
  );
  assert.equal(paths.includes("/chunk"), false);
  const second = await reader.read();
  assert.equal(
    decode.decode(second.value),
    '{"amount":null,"id":"9007199254740994","receiptHex":null}\n'
  );
  const end = await reader.read();
  assert.equal(end.done, true);
  const idle = await pool.stats();
  assert.equal(idle.borrowed, 0);
});

for (const mode of ["request abort", "response cancel"]) {
  test(`gateway ${mode} aborts an in-flight chunk and returns its pool slot`, async (context) => {
    const entered = Promise.withResolvers();

    const paths = mockOrders(context, (signal) => {
      const reply = Promise.withResolvers();
      signal.addEventListener("abort", () => reply.reject(signal.reason), {
        once: true,
      });
      entered.resolve(signal);

      return reply.promise;
    });

    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);
    const handle = createOrderExport(pool, authentication);
    const controller = new AbortController();

    const response = await handle(
      new Request(`${gateway}?after=9007199254740992`, {
        signal: controller.signal,
      })
    );

    const reader = response.body?.getReader();
    assert.ok(reader);
    const first = await reader.read();
    assert.equal(first.done, false);
    const pending = reader.read();

    const signal = await entered.promise;

    if (mode === "request abort") {
      const stopped = assert.rejects(pending, /Order export terminated/u);
      controller.abort(new Error("Application disconnect"));
      await stopped;
    } else {
      await reader.cancel("Application disconnect");
      const end = await pending;
      assert.equal(end.done, true);
    }

    assert.equal(signal.aborted, true);
    const next = await pool.queryValues("SELECT next");
    assert.equal(next.length, 1);
    assert.equal(
      paths.filter((path) => path === "/session/v1/login-request").length,
      1
    );
  });
}
