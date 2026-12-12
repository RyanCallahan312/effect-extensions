import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

import { openPool } from "../dist/session-js.js";
import { poolLayer } from "../dist/session-sql.js";
import { CurrentQueryTag } from "../dist/session.js";

const tags = ["e2e:O'Reilly 雪", "e2e:second"];
const query = "SELECT 'tag probe' AS VALUE";
const expected = [{ VALUE: "tag probe" }];
const options = { maxConnections: 1, minConnections: 1 };

const config = {
  account: "emulator",
  database: "DRIVER_TEST",
  parameters: { QUERY_TAG: "e2e:session-default" },
  schema: "PUBLIC",
  token: "local-test",
  username: "fixture",
};

test("statement query tags stay isolated through pooled Effect and JavaScript calls", async (context) => {
  const origin = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
  const native = globalThis.fetch;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    return native(new URL(source.pathname + source.search, origin), init);
  });

  await Effect.runPromise(
    Effect.gen(function* taggedPooledEffectQueries() {
      const sql = yield* SqlClient;

      const rows = yield* Effect.all(
        tags.map((tag) =>
          sql.unsafe(query).pipe(Effect.provideService(CurrentQueryTag, tag))
        ),
        { concurrency: 2 }
      );

      assert.deepEqual(rows, [expected, expected]);
      assert.deepEqual(yield* sql.unsafe(query), expected);
    }).pipe(
      Effect.provide(
        poolLayer({ ...config, token: Redacted.make(config.token) }, options)
      )
    )
  );

  const pool = await openPool(config, options);

  try {
    const rows = await Promise.all(
      tags.map((queryTag) => pool.query(query, [], { queryTag }))
    );

    assert.deepEqual(rows, [expected, expected]);
    assert.deepEqual(await pool.query(query), expected);
  } finally {
    await pool.close();
  }
});
