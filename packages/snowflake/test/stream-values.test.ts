import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { Effect, Redacted, Stream } from "effect";
import { SqlError } from "effect/sql/SqlError";

import { layer, SnowflakeClient } from "../src/client.ts";
import { SnowflakeValueError } from "../src/values.ts";
import type { SnowflakeCell } from "../src/values.ts";

const live = layer({
  account: "org-account",
  token: Redacted.make("test-token"),
  transformResultNames: () =>
    assert.fail("positional streams never map labels"),
});

const handle = "positional-result";
const path = "/api/v2/statements";
const resultPath = `${path}/${handle}`;

const firstRows = [
  ["9007199254740993", "123.4500", "00fF"],
  ["-2", null, ""],
] as const;

const second = [["0", "-0.0100", null]] as const;

const exact = [
  [9_007_199_254_740_993n, "123.4500", new Uint8Array([0, 255])],
  [-2n, null, new Uint8Array()],
];

const last = [[0n, "-0.0100", null]];

const fixture = (
  context: TestContext,
  finalRows: readonly (readonly SnowflakeCell[])[] = second
) => {
  const calls: string[] = [];

  const initial = () =>
    Response.json({
      data: firstRows,
      resultSetMetaData: {
        partitionInfo: [
          { rowCount: 2 },
          { rowCount: 0 },
          { rowCount: finalRows.length },
        ],
        rowType: [
          { name: "DUPLICATE", scale: 0, type: "fixed" },
          { name: "DUPLICATE", scale: 4, type: "fixed" },
          { name: "DUPLICATE", type: "binary" },
        ],
      },
      statementHandle: handle,
    });

  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    const url = new URL(input);
    const partition = url.searchParams.get("partition");
    calls.push(
      `${init.method} ${url.pathname}${partition === null ? "" : `?partition=${partition}`}`
    );

    if (init.method === "POST") {
      assert.equal(url.pathname, path);

      return Promise.resolve(initial());
    }

    assert.equal(init.method, "GET");
    assert.equal(url.pathname, resultPath);

    if (partition === null) {
      return Promise.resolve(initial());
    }

    assert.ok(partition === "1" || partition === "2");

    return Promise.resolve(
      Response.json({ data: partition === "1" ? [] : finalRows })
    );
  });

  return calls;
};

test("Effect positional streams preserve duplicate-label values and skip empty partitions", async (context) => {
  const calls = fixture(context);

  await Effect.runPromise(
    Effect.gen(function* readStreams() {
      const client = yield* SnowflakeClient;
      const rows = client.streamValues("SELECT VALUES");
      const batches = client.streamValueBatches("SELECT VALUES");

      assert.deepEqual(calls, []);
      assert.deepEqual(yield* Stream.runCollect(rows), [...exact, ...last]);
      assert.deepEqual(yield* Stream.runCollect(batches), [exact, last]);
    }).pipe(Effect.provide(live))
  );

  const execution = [
    `POST ${path}`,
    `GET ${resultPath}?partition=1`,
    `GET ${resultPath}?partition=2`,
  ];

  assert.deepEqual(calls, [...execution, ...execution]);
});

test("Effect detached positional streams stay lazy and never submit a new statement", async (context) => {
  const calls = fixture(context);

  await Effect.runPromise(
    Effect.gen(function* readDetached() {
      const client = yield* SnowflakeClient;
      const plain = client.withoutTransforms();
      const early = plain.streamResultValueBatches(handle);
      const all = client.streamResultValues(handle);

      assert.deepEqual(calls, []);
      assert.deepEqual(yield* early.pipe(Stream.take(1), Stream.runCollect), [
        exact,
      ]);
      assert.deepEqual(calls, [`GET ${resultPath}`]);
      assert.deepEqual(yield* Stream.runCollect(all), [...exact, ...last]);
    }).pipe(Effect.provide(live))
  );

  assert.deepEqual(calls, [
    `GET ${resultPath}`,
    `GET ${resultPath}`,
    `GET ${resultPath}?partition=1`,
    `GET ${resultPath}?partition=2`,
  ]);
});

test("Effect positional batches preserve earlier rows and fail on a malformed later cell", async (context) => {
  fixture(context, [["private malformed cell", "0.0000", null]]);

  const seen: unknown[] = [];

  const failure = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) =>
        client.streamValueBatches("SELECT VALUES").pipe(
          Stream.runForEach((batch) => Effect.sync(() => seen.push(batch))),
          Effect.flip
        )
      ),
      Effect.provide(live)
    )
  );

  assert.deepEqual(seen, [exact]);
  assert.ok(failure instanceof SqlError);
  assert.equal(failure.reason.operation, "decode");

  const { cause } = failure.reason;
  assert.ok(cause instanceof SnowflakeValueError);
  assert.equal(cause.columnIndex, 0);
  assert.equal(cause.rowIndex, 0);
  assert.doesNotMatch(cause.message, /private/u);
});
