import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import process from "node:process";

import {
  dictionarySql,
  expectedDictionaryRows,
} from "./fixtures/dictionary.mjs";
import {
  expectedStructuredRows,
  structuredSql,
} from "./fixtures/structured.mjs";

// Reuse the workspace's browser test toolchain outside the packed consumer.
const require = createRequire(
  new URL("../../tss-effect-serverfn/package.json", import.meta.url)
);

const { chromium, firefox, webkit } = require("@playwright/test");
const engines = { chrome: chromium, chromium, firefox, webkit };
const bundle = await readFile("browser-bundle.mjs");
const ipc = await readFile("connector-result.arrow");
const rowsetBase64 = ipc.toString("base64");
const structuredResponse = await readFile("native-structured.json");
const dictionaryResponse = await readFile("dictionary.json");
const arrayInsert = 'INSERT INTO "ORDERS" ("ID", "B") VALUES (?, ?)';

const response = {
  data: {
    queryId: "00000000-0000-4000-8000-000000000001",
    queryResultFormat: "arrow",
    rowsetBase64,
    rowtype: [
      { name: "ID", precision: 38, scale: 0, type: "fixed" },
      { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
      { name: "B", type: "boolean" },
      { name: "OCTETS", type: "binary" },
      { name: "TXT", type: "text" },
    ],
    total: 1,
  },
  success: true,
};

const description = {
  data: {
    numberOfBinds: 1,
    queryId: "00000000-0000-4000-8000-000000000002",
    queryResultFormat: "arrow",
    returned: 0,
    rowsetBase64: "",
    rowtype: [
      {
        fields: [{ precision: 38, scale: 0, type: "fixed" }],
        name: "IDS",
        type: "array",
      },
    ],
    total: 0,
  },
  success: true,
};

const statusPath = `/monitoring/queries/${response.data.queryId}`;
const resultPath = `/queries/${response.data.queryId}/result`;

const check = async (name) => {
  assert.ok(Object.hasOwn(engines, name), `Unknown browser ${name}`);

  const browser = await engines[name].launch(
    name === "chrome" ? { channel: "chrome" } : undefined
  );

  const calls = [];

  const server = createServer(async (request, reply) => {
    const [path] = request.url.split("?");

    if (path === "/") {
      reply.writeHead(200, { "content-type": "text/html" });
      reply.end("<!doctype html><title>Snowflake</title>");

      return;
    }

    if (path === "/browser-bundle.mjs") {
      reply.writeHead(200, { "content-type": "text/javascript" });
      reply.end(bundle);

      return;
    }

    if (
      request.method !== "POST" &&
      !(request.method === "GET" && [statusPath, resultPath].includes(path))
    ) {
      reply.writeHead(404).end();

      return;
    }

    const chunks = [];

    for await (const chunk of request) {
      chunks.push(chunk);
    }

    const text = Buffer.concat(chunks).toString("utf-8");
    const body = text && JSON.parse(text);

    calls.push({
      authorization: request.headers.authorization,
      body,
      method: request.method,
      path,
    });
    reply.setHeader("content-type", "application/json");

    switch (path) {
      case "/session/v1/login-request": {
        reply.end(
          JSON.stringify({ data: { token: "browser-session" }, success: true })
        );
        break;
      }

      case statusPath: {
        reply.end(
          JSON.stringify({
            data: {
              queries: [{ id: response.data.queryId, status: "SUCCESS" }],
            },
            success: true,
          })
        );
        break;
      }

      case resultPath: {
        reply.end(JSON.stringify(response));
        break;
      }

      case "/queries/v1/query-request": {
        if (body.asyncExec === true) {
          reply.end(
            JSON.stringify({
              code: "333334",
              data: { queryId: response.data.queryId },
              success: true,
            })
          );
          break;
        }

        if (body.sqlText === arrayInsert) {
          reply.end(
            JSON.stringify({
              data: {
                queryId: "00000000-0000-4000-8000-000000000003",
                queryResultFormat: "json",
                rowset: [["2"]],
                rowtype: [
                  { name: "number of rows inserted", scale: 0, type: "fixed" },
                ],
                statementTypeId: 12_544,
                total: 1,
              },
              success: true,
            })
          );
          break;
        }

        if (body.sqlText === dictionarySql) {
          reply.end(dictionaryResponse);
          break;
        }

        if (body.sqlText === structuredSql) {
          reply.end(structuredResponse);
          break;
        }

        reply.end(
          JSON.stringify(body.describeOnly === true ? description : response)
        );
        break;
      }

      case "/session": {
        reply.end(JSON.stringify({ success: true }));
        break;
      }

      default: {
        reply.writeHead(404).end();
      }
    }
  });

  try {
    const page = await browser.newPage();
    const listening = once(server, "listening");
    server.listen(0, "127.0.0.1");
    await listening;
    await page.goto(`http://127.0.0.1:${server.address().port}`);

    const main = await page.evaluate(async () => {
      const { queryColumns } = await import("/browser-bundle.mjs");

      return queryColumns("copy");
    });

    const worker = await page.evaluate(async () => {
      const result = Promise.withResolvers();
      const instance = new Worker("/browser-bundle.mjs", { type: "module" });

      const timeout = setTimeout(
        () => result.reject(new Error("Browser worker timed out")),
        10_000
      );

      try {
        instance.addEventListener(
          "message",
          ({ data }) => {
            if (data.error) {
              result.reject(new Error(data.error));
            } else {
              result.resolve(data.result);
            }
          },
          { once: true }
        );
        instance.addEventListener(
          "error",
          (event) => result.reject(new Error(event.message)),
          { once: true }
        );
        instance.postMessage("query", []);

        return await result.promise;
      } finally {
        clearTimeout(timeout);
        instance.terminate();
      }
    });

    const values = {
      amount: "-9876543210123456789.0123",
      bytes: [0, 255],
      description: {
        columns: description.data.rowtype,
        numberOfBinds: description.data.numberOfBinds,
        queryId: description.data.queryId,
      },
      descriptionFrozen: true,
      dictionaryRows: expectedDictionaryRows,
      hasNodeBuffer: false,
      id: 9_007_199_254_740_993n,
      inserted: 2n,
      queryStatus: "SUCCESS",
      retrieved: {
        format: "arrow",
        names: response.data.rowtype.map((column) => column.name),
        numRows: 1,
        queryId: response.data.queryId,
        values: [
          9_007_199_254_740_993n,
          "-9876543210123456789.0123",
          true,
          [0, 255],
          "snow",
        ],
      },
      structuredRows: expectedStructuredRows,
    };

    assert.deepEqual(main, { ...values, shared: false });
    assert.deepEqual(worker, { ...values, shared: true });
    assert.equal(calls.length, 20);

    for (const start of [0, 10]) {
      const [
        login,
        describe,
        query,
        asyncSubmit,
        status,
        retrieved,
        structured,
        dictionary,
        insert,
        logout,
      ] = calls.slice(start, start + 10);

      assert.deepEqual(
        [
          login,
          describe,
          query,
          asyncSubmit,
          status,
          retrieved,
          structured,
          dictionary,
          insert,
          logout,
        ].map((call) => [call.method, call.path]),
        [
          ["POST", "/session/v1/login-request"],
          ["POST", "/queries/v1/query-request"],
          ["POST", "/queries/v1/query-request"],
          ["POST", "/queries/v1/query-request"],
          ["GET", statusPath],
          ["GET", resultPath],
          ["POST", "/queries/v1/query-request"],
          ["POST", "/queries/v1/query-request"],
          ["POST", "/queries/v1/query-request"],
          ["POST", "/session"],
        ]
      );
      assert.equal(login.body.data.TOKEN, "browser-fixture-token");
      assert.equal(
        query.body.sqlText,
        "SELECT * FROM browser_fixture WHERE ID = ?"
      );
      assert.equal(
        describe.body.sqlText,
        "SELECT ARRAY_CONSTRUCT(ID)::ARRAY(NUMBER(38,0)) AS IDS FROM browser_fixture WHERE ID = ?"
      );
      assert.equal(describe.body.describeOnly, true);
      assert.equal(structured.body.sqlText, structuredSql);
      assert.equal(dictionary.body.sqlText, dictionarySql);
      assert.equal(insert.body.sqlText, arrayInsert);
      assert.equal(insert.body.parameters.QUERY_TAG, "browser-insert");
      assert.deepEqual(insert.body.bindings, {
        1: { type: "FIXED", value: [null, "9007199254740993"] },
        2: { type: "BINARY", value: ["00ff", null] },
      });
      assert.equal(structured.body.parameters.QUERY_TAG, "browser-batches");
      assert.equal(Object.hasOwn(query.body, "describeOnly"), false);
      assert.deepEqual(describe.body.bindings, {
        1: { type: "FIXED", value: "9007199254740993" },
      });
      assert.deepEqual(query.body.bindings, describe.body.bindings);

      const tag = start === 0 ? "browser-copy" : "browser-view";

      assert.equal(query.body.parameters.QUERY_TAG, tag);
      assert.equal(query.body.asyncExec, false);
      assert.equal(asyncSubmit.body.asyncExec, true);
      assert.equal(asyncSubmit.body.sqlText, query.body.sqlText);
      assert.deepEqual(asyncSubmit.body.bindings, query.body.bindings);
      assert.equal(asyncSubmit.body.parameters.QUERY_TAG, "browser-async");
      assert.equal(describe.body.parameters.QUERY_TAG, `${tag}-describe`);
      assert.equal(query.authorization, 'Snowflake Token="browser-session"');
      assert.equal(asyncSubmit.authorization, query.authorization);
      assert.equal(describe.authorization, query.authorization);
      assert.equal(status.authorization, query.authorization);
      assert.equal(retrieved.authorization, query.authorization);
      assert.equal(retrieved.body, "");
      assert.equal(structured.authorization, query.authorization);
      assert.equal(dictionary.authorization, query.authorization);
      assert.equal(logout.authorization, query.authorization);
    }

    process.stdout.write(
      `Packed Snowflake passed in ${name} ${browser.version()} window and worker.\n`
    );
  } finally {
    try {
      await browser.close();
    } finally {
      if (server.listening) {
        const closed = once(server, "close");
        server.close();
        server.closeAllConnections();
        await closed;
      }
    }
  }
};

for (const name of process.argv.slice(2)) {
  // oxlint-disable-next-line no-await-in-loop -- Browser engines run one at a time.
  await check(name);
}
