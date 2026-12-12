import assert from "node:assert/strict";
import { test } from "node:test";

import { Config, Effect, Redacted, Stream } from "effect";

import { layerConfig, SnowflakeClient } from "../src/client.ts";

const live = layerConfig({
  account: Config.succeed("org-acct"),
  partitionConcurrency: Config.succeed(2),
  token: Config.succeed(Redacted.make("test-token")),
});

test("collection fetches independent partitions concurrently and returns server order", async (t) => {
  const firstPartition = Promise.withResolvers<Response>();
  const partitions: number[] = [];

  t.mock.method(globalThis, "fetch", (url: URL) => {
    const index = Number(new URL(url).searchParams.get("partition"));

    if (index === 0) {
      return Promise.resolve(
        Response.json({
          data: [["zero"]],
          resultSetMetaData: {
            partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }, { rowCount: 1 }],
            rowType: [{ name: "NAME", type: "TEXT" }],
          },
          statementHandle: "partitioned",
        })
      );
    }

    partitions.push(index);

    if (index === 1) {
      return firstPartition.promise;
    }

    firstPartition.resolve(Response.json({ data: [["one"]] }));

    return Promise.resolve(Response.json({ data: [["two"]] }));
  });

  const rows = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) => client.query("SELECT NAME")),
      Effect.timeout("3 seconds"),
      Effect.provide(live)
    )
  );

  assert.deepEqual(rows, [{ NAME: "zero" }, { NAME: "one" }, { NAME: "two" }]);
  assert.deepEqual(partitions.toSorted(), [1, 2]);
});

test("collecting rows and streaming rows or raw batches reject a foreign partition", async (t) => {
  const requested: number[] = [];
  t.mock.method(globalThis, "fetch", (url: URL) => {
    const partition = Number(new URL(url).searchParams.get("partition"));
    requested.push(partition);

    return Promise.resolve(
      Response.json(
        partition === 0
          ? {
              data: [["first"]],
              resultSetMetaData: {
                partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
                rowType: [{ name: "NAME", type: "TEXT" }],
              },
              statementHandle: "ours",
            }
          : { data: [["unexpected"]], statementHandle: "another" }
      )
    );
  });

  const errors = await Effect.runPromise(
    Effect.gen(function* rejectForeignPartition() {
      const client = yield* SnowflakeClient;
      const sql = "SELECT NAME";

      const collected = yield* Effect.flip(client.query(sql));

      const streamed = yield* Effect.flip(Stream.runDrain(client.stream(sql)));

      const raw = yield* Effect.flip(
        Stream.runDrain(client.streamRawBatches(sql))
      );

      return [collected, streamed, raw];
    }).pipe(Effect.provide(live))
  );

  for (const error of errors) {
    assert.match(error.reason.message ?? "", /different statement handle/u);
  }

  assert.deepEqual(requested, [0, 1, 0, 1, 0, 1]);
});

test("a transaction batch submits all DML once and returns its statement handles", async (t) => {
  const bodies: string[] = [];

  t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) => {
    bodies.push(String(init.body));

    return Promise.resolve(
      Response.json({
        statementHandles: ["begin", "first", "second", "commit"],
      })
    );
  });

  const statements = ["INSERT INTO T VALUES (1)", "DELETE FROM U"];

  const handles = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.flatMap((client) => client.transactionBatch(statements)),
      Effect.provide(live)
    )
  );

  assert.deepEqual(handles, ["first", "second"]);
  assert.equal(bodies.length, 1);

  const [encoded] = bodies;
  assert.ok(encoded);

  const body = JSON.parse(encoded);
  assert.equal(
    body.statement,
    ["BEGIN TRANSACTION", ...statements, "COMMIT"].join("\n;\n")
  );
  assert.equal(body.parameters.MULTI_STATEMENT_COUNT, "4");
});
