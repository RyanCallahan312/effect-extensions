import assert from "node:assert/strict";
import { test } from "node:test";

import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { createClient } from "../src/js.ts";
import { openSession } from "../src/session-js.ts";

const queryId = "aa73218a-3aa4-480b-bd8e-5977e058dc0e";
const columns = [{ name: "V", type: "text" }];

for (const connector of [false, true]) {
  const mode = connector ? "connector" : "SQL API";

  test(`${mode} rejects invalid binding containers before dispatch and malformed UTF-8 before decoding`, async (context) => {
    let submitted = 0;

    const fetch: typeof globalThis.fetch = (input) => {
      const { pathname } = new URL(
        input instanceof Request ? input.url : input
      );

      if (pathname === "/session/v1/login-request") {
        return Promise.resolve(
          Response.json({ data: { token: "fixture" }, success: true })
        );
      }

      if (pathname === "/session") {
        return Promise.resolve(Response.json({ success: true }));
      }

      submitted += 1;
      const rows = [[submitted === 1 ? "\uFFFD" : "~"]];

      const body = connector
        ? {
            data: {
              queryId,
              queryResultFormat: "json",
              rowset: rows,
              rowtype: columns,
              total: 1,
            },
            success: true,
          }
        : {
            data: rows,
            resultSetMetaData: { rowType: columns },
            statementHandle: queryId,
          };

      const bytes = new TextEncoder().encode(JSON.stringify(body));

      if (submitted > 1) {
        bytes[bytes.indexOf(126)] = 255;
      }

      return Promise.resolve(new Response(bytes));
    };

    const settings = { account: "fixture", fetch, token: "fixture" };

    const client = connector
      ? await openSession({ ...settings, username: "fixture" })
      : createClient(settings);

    context.after(client.close);

    await Promise.all(
      [{}, "", "oops", null, { length: 0 }].map((bindings) =>
        assert.rejects(
          // @ts-expect-error JavaScript callers may pass invalid containers.
          client.queryValues("SELECT ?", bindings),
          (error: Error) => {
            assert.equal(getSnowflakeDiagnostics(error)?.operation, "bind");

            return true;
          }
        )
      )
    );
    assert.equal(submitted, 0);
    assert.deepEqual(await client.queryValues("SELECT fixture"), [["\uFFFD"]]);
    await assert.rejects(
      client.queryValues("SELECT fixture"),
      (error: Error) => {
        assert.equal(getSnowflakeDiagnostics(error)?.kind, "protocol");

        return true;
      }
    );
    assert.equal(submitted, 2);
  });
}
