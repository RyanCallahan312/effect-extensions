import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Redacted } from "effect";

import { openSession } from "../dist/session-js.js";
import { describe, layer } from "../dist/session.js";

const probe = JSON.parse(process.env.FAKESNOW_DESCRIBE_CASES);

const normalize = ({ name, nullable, precision, scale, type }) => ({
  name,
  nullable,
  precision: precision ?? null,
  scale: scale ?? null,
  type: type.toLowerCase(),
});

const verify = (result, expected) => {
  assert.match(result.queryId, /^[0-9a-f-]+$/iu);
  assert.equal(result.numberOfBinds, 2);
  assert.deepEqual(result.columns.map(normalize), expected.metadata);
};

test("connector describes bound SELECT and INSERT without executing either statement", async (context) => {
  const target = `http://127.0.0.1:${Number(process.env.FAKESNOW_PORT)}`;
  const native = globalThis.fetch;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    assert.equal(source.origin, "https://emulator.snowflakecomputing.com");

    return native(new URL(source.pathname + source.search, target), init);
  });

  const config = {
    account: "emulator",
    database: "DRIVER_TEST",
    schema: "PUBLIC",
    token: "local-test",
    username: "fixture",
  };

  const session = await openSession(config);
  context.after(session.close);
  const bindings = [probe.select.binds, [41n, probe.insert.binds[1]]];
  const cases = [probe.select, probe.insert];

  verify(await session.describe(probe.select.sql, bindings[0]), probe.select);
  verify(await session.describe(probe.insert.sql, bindings[1]), probe.insert);
  await session.close();

  await Effect.runPromise(
    Effect.gen(function* describeQueries() {
      const results = yield* Effect.all(
        cases.map(({ sql }, index) => describe(sql, bindings[index]))
      );

      for (const [index, result] of results.entries()) {
        verify(result, cases[index]);
      }
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});
