import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { addAbortListener } from "node:events";
import { writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { test } from "node:test";

import { Effect, Exit, Redacted, Stream } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

import { openSession } from "../dist/session-js.js";
import { layer } from "../dist/session-sql.js";
import {
  ConnectorSession,
  getResultsFromQueryId,
  streamArrowIpc,
} from "../dist/session.js";

const requireArrow = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

const { DataType, tableFromIPC } = requireArrow("apache-arrow");

const emptyInline = "SELECT EMPTY_INLINE";
const omittedInline = "SELECT OMITTED_INLINE";
const names = ["ID", "AMOUNT", "NOTE", "BYTES"];

const positional = [
  [
    9_007_199_254_740_993n,
    "-123456789012345678901.1200",
    "雪",
    Uint8Array.of(0, 255),
  ],
  [9_007_199_254_740_994n, null, null, null],
  [9_007_199_254_740_995n, "0.0001", "", Uint8Array.of()],
  [9_007_199_254_740_996n, "12.3400", "last", Uint8Array.of(128)],
];

const named = positional.map(([ID, AMOUNT, NOTE, BYTES]) => ({
  AMOUNT,
  BYTES,
  ID,
  NOTE,
}));

const mapped = positional.map(([id, amount, note, bytes]) => ({
  amount,
  bytes,
  id,
  note,
}));

test("reads PyArrow-produced chunks via Node Fetch and stops before a later download", async (context) => {
  const nativeFetch = globalThis.fetch;
  const requests = [];

  const origins = new Map([
    [
      "https://chunk-fixture.snowflakecomputing.com",
      process.env.CHUNKS_SNOWFLAKE_ORIGIN,
    ],
    ["https://chunks.example.test", process.env.CHUNKS_STORAGE_ORIGIN],
  ]);

  context.mock.method(globalThis, "fetch", (input, init) => {
    const url = new URL(input);
    const target = origins.get(url.origin);
    assert.ok(target, "request must target a fixture host");

    if (target === process.env.CHUNKS_STORAGE_ORIGIN) {
      assert.equal(init?.credentials, "omit");
    }

    requests.push([init?.method, url.pathname]);

    return nativeFetch(new URL(url.pathname + url.search, target), init);
  });

  const mappedNames = [];

  const config = {
    account: "chunk-fixture",
    chunkConcurrency: 1,
    streamChunkConcurrency: 1,
    token: "fixture-oauth-token",
    transformResultNames: (name) => {
      mappedNames.push(name);

      return name.toLowerCase();
    },
    username: "fixture-user",
  };

  const js = await openSession(config);
  context.after(() => js.close());

  assert.deepEqual(await js.query(omittedInline), mapped);
  assert.deepEqual(mappedNames, names);
  const values = [];

  for await (const row of js.streamValues(emptyInline)) {
    values.push(row);
  }

  assert.deepEqual(values, positional);

  const batches = [];

  for await (const batch of js.streamArrowBatches(omittedInline)) {
    assert.deepEqual(batch.names, names);
    assert.equal(batch.queryId, "chunked-fixture");
    assert.equal(batch.numRows, 1);
    batches.push(names.map((_name, column) => batch.get(0, column)));
  }

  assert.deepEqual(batches, positional);
  assert.deepEqual(mappedNames, names);
  await js.close();

  const chunks = await Effect.runPromise(
    Effect.gen(function* verifyEffectChunkReads() {
      const sql = yield* SqlClient;
      const session = yield* ConnectorSession;
      assert.deepEqual(
        yield* Stream.runCollect(sql.unsafe(emptyInline).stream),
        mapped
      );
      assert.deepEqual(yield* session.queryValues(omittedInline), positional);

      return yield* Stream.runCollect(streamArrowIpc(omittedInline));
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );

  assert.deepEqual(
    chunks.map(({ bytes }) => createHash("sha256").update(bytes).digest("hex")),
    JSON.parse(process.env.CHUNKS_SHA256)
  );
  assert.deepEqual(
    chunks.map(({ rowCount }) => rowCount),
    [2, 2]
  );
  await Promise.all(
    chunks.map(({ bytes }, index) =>
      writeFile(
        path.join(process.env.CHUNKS_OUTPUT, `part-${index}.arrow`),
        bytes
      )
    )
  );

  const ids = chunks.flatMap((chunk) => {
    assert.equal(chunk.queryId, "chunked-fixture");
    assert.deepEqual(
      chunk.columns.map(({ name }) => name),
      names
    );
    const table = tableFromIPC(chunk.bytes);
    assert.equal(table.batches.length, 2);

    return [...table.getChild("ID")];
  });

  assert.deepEqual(
    ids,
    positional.map(([id]) => id)
  );
  assert.deepEqual(mappedNames, [...names, ...names]);

  const early = await openSession(config);
  context.after(() => early.close());
  const before = requests.length;

  const originalRows = early.stream(omittedInline, undefined, {
    withoutTransforms: true,
  });

  const iterator = originalRows[Symbol.asyncIterator]();
  assert.deepEqual(await iterator.next(), { done: false, value: named[0] });
  await iterator.return();
  assert.deepEqual(mappedNames, [...names, ...names]);

  assert.deepEqual(requests.slice(before), [
    ["POST", "/queries/v1/query-request"],
    ["GET", "/chunk/0"],
  ]);

  const [rich] = await Array.fromAsync(
    early.streamArrowIpc("SELECT ANALYTICS_TYPES")
  );

  await early.close();
  assert.equal(rich.rowCount, 4);
  assert.equal(rich.queryId, "analytics-types");
  const table = tableFromIPC(rich.bytes);
  assert.ok(DataType.isDictionary(table.schema.fields[0].type));
  assert.ok(DataType.isList(table.schema.fields[1].type));
  assert.deepEqual([...table.getChild("CATEGORY")], ["雪", "blue", "雪", null]);
  assert.deepEqual(
    Array.from(table.getChild("READINGS"), (items) =>
      items === null ? null : [...items]
    ),
    [[1, null, 3], [], null, [-1]]
  );
  assert.deepEqual(mappedNames, [...names, ...names]);
});

test(
  "collects concurrent Arrow chunks in order and releases sibling downloads",
  { timeout: 15_000 },
  async (context) => {
    const nativeFetch = globalThis.fetch;
    let queryCount = 0;
    let loginCount = 0;
    let gate;
    context.mock.method(globalThis, "fetch", async (input, init) => {
      const url = new URL(input);

      if (url.origin === "https://chunk-fixture.snowflakecomputing.com") {
        if (url.pathname === "/queries/v1/query-request") {
          queryCount += 1;
        }

        if (url.pathname === "/session/v1/login-request") {
          loginCount += 1;
        }

        return nativeFetch(
          new URL(
            url.pathname + url.search,
            process.env.CHUNKS_SNOWFLAKE_ORIGIN
          ),
          init
        );
      }

      assert.equal(url.origin, "https://chunks.example.test");

      const target = new URL(
        url.pathname + url.search,
        process.env.CHUNKS_STORAGE_ORIGIN
      );

      const active = gate;

      if (!active) {
        return nativeFetch(target, init);
      }

      assert.ok(init.signal);
      active.requests.push(url.pathname);

      if (url.pathname === "/chunk/1") {
        if (active.failure) {
          await active.firstReceived.promise;
          target.pathname = "/missing";
        }

        const response = await nativeFetch(target, init);
        active.secondReceived.resolve();

        return response;
      }

      assert.equal(url.pathname, "/chunk/0");
      const response = await nativeFetch(target, init);
      active.firstReceived.resolve();

      const subscription = addAbortListener(
        init.signal,
        active.cancelled.resolve
      );

      try {
        await Promise.race([active.release.promise, active.cancelled.promise]);
        init.signal.throwIfAborted();

        return response;
      } finally {
        subscription[Symbol.dispose]();
      }
    });

    const config = {
      account: "chunk-fixture",
      chunkConcurrency: 2,
      token: "fixture-oauth-token",
      username: "fixture-user",
    };

    const js = await openSession(config);
    context.after(() => js.close());

    const withGate = async (check, failure = false) => {
      gate = {
        cancelled: Promise.withResolvers(),
        failure,
        firstReceived: Promise.withResolvers(),
        release: Promise.withResolvers(),
        requests: [],
        secondReceived: Promise.withResolvers(),
      };
      const active = gate;

      try {
        await check(active);
        assert.deepEqual(active.requests.toSorted(), ["/chunk/0", "/chunk/1"]);
      } finally {
        active.release.resolve();
        gate = undefined;
      }
    };

    await withGate(async (active) => {
      const rows = js.query(omittedInline);
      await active.secondReceived.promise;
      active.release.resolve();
      assert.deepEqual(await rows, named);
    });

    const abort = new AbortController();
    const reason = new Error("stop collecting external Arrow chunks");
    await withGate(async (active) => {
      const rows = assert.rejects(
        js.queryValues(omittedInline, undefined, { signal: abort.signal }),
        (error) => error === reason
      );

      await Promise.all([
        active.firstReceived.promise,
        active.secondReceived.promise,
      ]);
      abort.abort(reason);
      await Promise.all([rows, active.cancelled.promise]);
    });
    assert.deepEqual(await js.queryValues(omittedInline), positional);

    await Effect.runPromise(
      Effect.gen(function* verifyEffectChunkRecovery() {
        const session = yield* ConnectorSession;
        yield* Effect.promise(() =>
          withGate(async (active) => {
            const rows = Effect.runPromise(session.queryValues(omittedInline));
            await active.secondReceived.promise;
            active.release.resolve();
            assert.deepEqual(await rows, positional);
          })
        );
        yield* Effect.promise(() =>
          withGate(async (active) => {
            const controller = new AbortController();

            const exit = Effect.runPromiseExit(session.query(omittedInline), {
              signal: controller.signal,
            });

            await Promise.all([
              active.firstReceived.promise,
              active.secondReceived.promise,
            ]);
            controller.abort();

            const [interrupted] = await Promise.all([
              exit,
              active.cancelled.promise,
            ]);

            assert.ok(Exit.hasInterrupts(interrupted));
          })
        );
        yield* Effect.promise(() =>
          withGate(async (active) => {
            const rows = assert.rejects(
              Effect.runPromise(session.query(omittedInline)),
              { name: "SessionError", operation: "chunk", status: 404 }
            );

            await Promise.all([rows, active.cancelled.promise]);
          }, true)
        );
        assert.deepEqual(yield* session.query(omittedInline), named);
      }).pipe(
        Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
      )
    );

    assert.equal(queryCount, 7);
    assert.equal(loginCount, 2);
  }
);

const assertRestored = (result, id) => {
  assert.equal(result.queryId, id);
  assert.deepEqual(result.names, names);
  assert.equal(result.numRows, positional.length);
  assert.deepEqual(
    result.batches.flatMap((batch) =>
      Array.from({ length: batch.numRows }, (_unused, row) =>
        names.map((_name, column) => batch.get(row, column))
      )
    ),
    positional
  );
};

test(
  "restores signed Arrow chunks and interrupts a borrowed query without cancelling it",
  { timeout: 15_000 },
  async (context) => {
    const nativeFetch = globalThis.fetch;

    const ids = [1, 2, 3, 4].map(
      (index) => `00000000-0000-4000-8000-00000000000${index}`
    );

    const [jsResultId, effectResultId, jsInterruptedId, effectInterruptedId] =
      ids;

    const requests = [];
    const counts = new Map();

    const gates = new Map(
      [jsInterruptedId, effectInterruptedId].map((id) => [
        id,
        { reached: Promise.withResolvers(), released: Promise.withResolvers() },
      ])
    );

    context.mock.method(globalThis, "fetch", async (input, init) => {
      const url = new URL(input);
      const storage = url.hostname === "chunks.example.test";
      assert.ok(
        storage || url.hostname === "chunk-fixture.snowflakecomputing.com"
      );

      const origin = storage
        ? process.env.CHUNKS_STORAGE_ORIGIN
        : process.env.CHUNKS_SNOWFLAKE_ORIGIN;

      requests.push([init.method, url.pathname]);

      const response = await nativeFetch(
        origin + url.pathname + url.search,
        init
      );

      const id = /^\/queries\/(?<queryId>[^/]+)\/result$/u.exec(url.pathname)
        ?.groups.queryId;

      if (id) {
        const count = (counts.get(id) ?? 0) + 1;
        counts.set(id, count);
        const gate = gates.get(id);

        if (count === 2 && gate) {
          const subscription = addAbortListener(
            init.signal,
            gate.released.resolve
          );

          gate.reached.resolve();

          try {
            await gate.released.promise;
            init.signal.throwIfAborted();
          } finally {
            subscription[Symbol.dispose]();
          }
        }
      }

      return response;
    });

    const config = {
      account: "chunk-fixture",
      token: "fixture-oauth-token",
      username: "fixture-user",
    };

    const js = await openSession(config);
    context.after(() => js.close());
    const controller = new AbortController();
    const reason = new Error("stop waiting as a borrowing client");

    const interrupted = Promise.allSettled([
      js.getResultsFromQueryId(jsInterruptedId, { signal: controller.signal }),
    ]);

    await gates.get(jsInterruptedId).reached.promise;
    controller.abort(reason);
    const [outcome] = await interrupted;
    assert.equal(outcome.status, "rejected");
    assert.equal(outcome.reason, reason);
    assertRestored(await js.getResultsFromQueryId(jsResultId), jsResultId);

    await Effect.runPromise(
      Effect.gen(function* restoreWithoutOwningQuery() {
        const session = yield* ConnectorSession;
        yield* Effect.promise(async () => {
          const abort = new AbortController();

          const exit = Effect.runPromiseExit(
            getResultsFromQueryId(effectInterruptedId).pipe(
              Effect.provideService(ConnectorSession, session)
            ),
            { signal: abort.signal }
          );

          await gates.get(effectInterruptedId).reached.promise;
          abort.abort();
          assert.ok(Exit.hasInterrupts(await exit));
        });
        assertRestored(
          yield* getResultsFromQueryId(effectResultId),
          effectResultId
        );
      }).pipe(
        Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
      )
    );

    assert.deepEqual(
      [...counts.entries()].toSorted(),
      ids.map((id) => [id, 2])
    );
    assert.equal(
      requests.filter(
        ([method, route]) => method === "GET" && route.startsWith("/chunk/")
      ).length,
      4
    );
    assert.deepEqual(
      requests.filter(
        ([method, route]) => method === "POST" && route.startsWith("/queries/")
      ),
      []
    );
  }
);
