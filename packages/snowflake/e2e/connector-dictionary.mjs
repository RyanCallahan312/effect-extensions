import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { Effect, Redacted, Stream } from "effect";

import { openSession } from "../dist/session-js.js";
import { ConnectorSession, layer, streamArrowIpc } from "../dist/session.js";

const sql = "SELECT D, N, B, L FROM FIXTURE_DICTIONARY";

const fixture = JSON.parse(
  readFileSync(new URL("fixtures/dictionary.json", import.meta.url), "utf-8")
).data;

const expected = [
  "雪",
  null,
  null,
  "replacement",
  null,
  "replacement",
  "delta",
  "replacement",
  null,
];

const chunked = `${sql} /* chunk */`;
const malformed = `${sql} /* malformed */`;
const sliced = `${sql} /* sliced */`;
const compressed = `${sql} /* compressed */`;

const verifyForwarding = async (session, query, digest) => {
  const chunks = await Array.fromAsync(session.streamArrowIpc(query));
  assert.equal(chunks.length, 1);
  assert.equal(chunks[0].rowCount, 7);
  assert.equal(
    createHash("sha256").update(chunks[0].bytes).digest("hex"),
    digest
  );
};

const verify = (rows, expectedText = expected) => {
  assert.deepEqual(
    rows.map(([text]) => text),
    expectedText
  );

  for (const [i, row] of rows.entries()) {
    const index = i % 3;
    assert.deepEqual(row.slice(1), [
      [9_007_199_254_740_993n, -9_007_199_254_740_993n, null][index],
      index === 2 ? null : Uint8Array.of(0, 255),
      [["nested", null, null], [], null][index],
    ]);
  }
};

test("reads typed dictionary snapshots, nested values and chunk-local tables", async (context) => {
  const native = globalThis.fetch;
  let storageGets = 0;
  context.mock.method(globalThis, "fetch", (input, init) => {
    const url = new URL(input);

    if (url.origin === "https://dictionary-storage.example.test") {
      storageGets += 1;
      assert.equal(url.pathname, "/tail");
      assert.equal(new Headers(init?.headers).get("Authorization"), null);
    } else {
      assert.equal(
        url.origin,
        "https://dictionary-fixture.snowflakecomputing.com"
      );
    }

    return native(
      new URL(url.pathname + url.search, process.env.DICTIONARY_FIXTURE_ORIGIN),
      init
    );
  });

  const config = {
    account: "dictionary-fixture",
    token: "local-test",
    username: "fixture",
  };

  const session = await openSession(config);

  try {
    const rows = await session.queryValues(sql);
    verify(rows);
    assert.deepEqual(await session.queryValues(sliced), rows.slice(1, 8));
    await verifyForwarding(session, sliced, process.env.DICTIONARY_SLICE_HASH);
    await verifyForwarding(
      session,
      compressed,
      process.env.DICTIONARY_COMPRESSED_HASH
    );
    await assert.rejects(
      () => session.queryValues(compressed),
      (error) => error.operation === "decode" && error.kind === "protocol"
    );
    rows[0][2][0] = 42;
    assert.deepEqual(rows[1][2], Uint8Array.of(0, 255));
    const streamed = [];

    for await (const batch of session.streamArrowBatches(chunked)) {
      streamed.push(batch);
    }

    assert.deepEqual(
      streamed.map(({ numRows }) => numRows),
      [3, 3, 3, 3]
    );
    assert.deepEqual(
      streamed.flatMap((batch) => batch.getColumn(0)),
      [...expected, "chunk-reset", null, "chunk-reset"]
    );
    assert.equal(streamed[0].get(0, 0), "雪");
    assert.equal(streamed[1].get(0, 0), "replacement");
    assert.deepEqual(streamed[0].getColumn(3), [
      ["nested", null, null],
      [],
      null,
    ]);

    await assert.rejects(
      () => session.queryValues(malformed),
      (error) => error.operation === "decode" && error.kind === "protocol"
    );
  } finally {
    await session.close();
  }

  const view = await openSession({ ...config, binaryMode: "view" });

  try {
    const result = await view.execute(sql);
    const [first] = result.batches;
    const [a, b] = first.getColumn(2);
    assert.equal(a.buffer, b.buffer);
    assert.equal(a.byteOffset, b.byteOffset);
    assert.deepEqual(a, Uint8Array.of(0, 255));
  } finally {
    await view.close();
  }

  await Effect.runPromise(
    Effect.gen(function* readDictionaryFixture() {
      const service = yield* ConnectorSession;
      const rows = yield* service.queryValues(sql);
      verify(rows);
      const raw = yield* Stream.runCollect(streamArrowIpc(sql));
      assert.equal(raw.length, 1);
      assert.equal(raw[0].rowCount, expected.length);
      assert.equal(
        Buffer.from(raw[0].bytes).toString("base64"),
        fixture.rowsetBase64
      );
      const chunkRows = yield* Stream.runCollect(service.streamValues(chunked));
      verify(chunkRows, [...expected, "chunk-reset", null, "chunk-reset"]);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
  assert.equal(storageGets, 2);
});
