import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { openPool, openSession, SessionError } from "../src/session-js.ts";

const config = { account: "fixture", token: "fixture", username: "fixture" };
const queryId = "41f63b2e-b99d-4eab-be23-86e7769874a0";

const arrow = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
);

const columns = [
  { name: "ID", precision: 38, scale: 0, type: "fixed" },
  { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
  { name: "B", type: "boolean" },
  { name: "OCTETS", type: "binary" },
  { name: "TXT", type: "text" },
];

const names = columns.map(({ name }) => name);

const verifyNameFailure = (message: RegExp) => (error: SessionError) => {
  assert.ok(error instanceof SessionError);
  assert.equal(error.operation, "decode");
  assert.equal(error.columnIndex, 1);
  assert.equal(error.queryId, queryId);
  assert.match(error.message, message);
  assert.doesNotMatch(JSON.stringify(error), /private mapper data/u);

  return true;
};

const setup = (context: TestContext) => {
  const downloads: string[] = [];

  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const { pathname } = new URL(input);

      if (pathname === "/session/v1/login-request") {
        return Response.json({
          data: { token: "local-session" },
          success: true,
        });
      }

      if (pathname === "/session") {
        return Response.json({ success: true });
      }

      if (pathname === "/chunk") {
        downloads.push(pathname);

        return new Response(Uint8Array.from(arrow));
      }

      assert.equal(pathname, "/queries/v1/query-request");

      const { sqlText }: { sqlText: string } = await new Request(
        new URL(input),
        init
      ).json();

      if (sqlText === "json") {
        return Response.json({
          data: {
            queryId,
            queryResultFormat: "json",
            rowset: [["1"]],
            rowtype: [{ name: "ID", scale: 0, type: "fixed" }],
            statementTypeId: 4096,
            total: 1,
          },
          success: true,
        });
      }

      const duplicate = sqlText === "empty duplicate";

      return Response.json({
        data: {
          chunks: duplicate
            ? []
            : [{ rowCount: 1, url: "https://storage.example.test/chunk" }],
          queryId,
          queryResultFormat: "arrow",
          rowsetBase64: duplicate ? "" : arrow.toString("base64"),
          rowtype: duplicate ? [columns[0], columns[0]] : columns,
          total: duplicate ? 0 : 2,
        },
        success: true,
      });
    }
  );

  return downloads;
};

const collect = async <A>(iterable: AsyncIterable<A>) => {
  const values: A[] = [];

  for await (const value of iterable) {
    values.push(value);
  }

  return values;
};

test("connector named rows prepare transforms once over all Arrow partitions", async (context) => {
  const downloads = setup(context);
  const callbacks: string[] = [];

  const session = await openSession({
    ...config,
    transformResultNames: (name) => {
      callbacks.push(name);

      return name === "ID" ? "__proto__" : name.toLowerCase();
    },
  });

  context.after(session.close);

  const cold = session.stream("arrow");
  assert.deepEqual(callbacks, []);
  const result = await collect(cold);
  assert.equal(result.length, 2);
  assert.deepEqual(callbacks, names);
  assert.deepEqual(downloads, ["/chunk"]);

  for (const row of result) {
    assert.equal(Object.getPrototypeOf(row), Object.prototype);
    assert.equal(Object.hasOwn(row, "__proto__"), true);
    assert.equal(
      Object.getOwnPropertyDescriptor(row, "__proto__")?.value,
      9_007_199_254_740_993n
    );
    assert.equal(row.amount, "-9876543210123456789.0123");
  }

  assert.deepEqual(await session.query("arrow"), result);
  assert.deepEqual(callbacks, [...names, ...names]);
  const detached = await session.execute("arrow");
  const batches = await collect(session.streamArrowBatches("arrow"));
  const positional = await session.queryValues("arrow");
  const positionalStream = await collect(session.streamValues("arrow"));
  assert.deepEqual(callbacks, [...names, ...names]);

  await session.close();
  assert.deepEqual(detached.names, names);
  assert.deepEqual(
    batches.map((batch) => batch.names),
    [names, names]
  );
  assert.equal(detached.batches[0]?.get(0, 0), 9_007_199_254_740_993n);
  assert.equal(positional[0]?.[0], 9_007_199_254_740_993n);
  assert.deepEqual(positionalStream, positional);
});

test("pooled connector calls can bypass mapping without changing later queries", async (context) => {
  setup(context);
  const calls: string[] = [];

  const pool = await openPool({
    ...config,
    transformResultNames: (name) => {
      calls.push(name);

      return name.toLowerCase();
    },
  });

  context.after(pool.close);

  assert.deepEqual(
    await pool.query("json", undefined, { withoutTransforms: true }),
    [{ ID: 1n }]
  );

  const plain = await collect(
    pool.stream("arrow", undefined, { withoutTransforms: true })
  );

  assert.deepEqual(Object.keys(plain[0] ?? {}), names);

  const [page] = await collect(
    pool.streamBatches("arrow", undefined, { withoutTransforms: true })
  );

  assert.deepEqual(page, plain.slice(0, 1));
  assert.deepEqual(calls, []);
  assert.deepEqual(await pool.query("json"), [{ id: 1n }]);
  assert.deepEqual(calls, ["ID"]);
});

test("connector rejects collisions and invalid callbacks before downloading external chunks", async (context) => {
  const downloads = setup(context);
  let mode: "collision" | "throw" | "return" = "collision";

  const session = await openSession({
    ...config,
    transformResultNames: (name): string => {
      if (mode === "throw" && name === "AMOUNT") {
        throw new Error("private mapper data");
      }

      if (mode === "return" && name === "AMOUNT") {
        // @ts-expect-error An untyped consumer can return a non-string value.
        return null;
      }

      return mode === "collision" ? "same" : name;
    },
  });

  context.after(session.close);

  await assert.rejects(
    session.query("arrow"),
    verifyNameFailure(/transform produced duplicate/u)
  );
  mode = "throw";
  await assert.rejects(
    collect(session.stream("arrow")),
    verifyNameFailure(/transform failed/u)
  );
  mode = "return";
  await assert.rejects(
    session.query("arrow"),
    verifyNameFailure(/must return a string/u)
  );
  await assert.rejects(
    session.query("empty duplicate", undefined, { withoutTransforms: true }),
    verifyNameFailure(/duplicate column names/u)
  );
  await assert.rejects(
    collect(
      session.streamBatches("empty duplicate", undefined, {
        withoutTransforms: true,
      })
    ),
    verifyNameFailure(/duplicate column names/u)
  );
  assert.deepEqual(
    await collect(session.streamValueBatches("empty duplicate")),
    []
  );
  assert.deepEqual(downloads, []);
});
