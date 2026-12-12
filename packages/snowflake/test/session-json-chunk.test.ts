import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";
import { gzipSync } from "node:zlib";

import { Effect, Predicate, Redacted, Stream } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

import { openPool, openSession, SessionError } from "../src/session-js.ts";
import { layer as sqlLayer } from "../src/session-sql.ts";
import { ConnectorSession, layer as sessionLayer } from "../src/session.ts";
import type { SnowflakeCell, SnowflakeColumn } from "../src/values.ts";

const queryId = "json-chunk-query";
const config = { account: "fixture", token: "fixture", username: "fixture" };
const deadline = { timeout: 5000 };

const columns = [
  { name: "ID", scale: 0, type: "fixed" },
  { name: "OBJ", type: "object" },
];

interface Part {
  readonly rowCount: number;
  readonly reply: (init: RequestInit) => Promise<Response>;
}

const fixture = (
  context: TestContext,
  inline: readonly (readonly SnowflakeCell[])[] | undefined,
  parts: readonly Part[],
  rowtype: readonly SnowflakeColumn[] = columns
) => {
  const downloads: string[] = [];
  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const { pathname } = new URL(input);

      if (pathname.startsWith("/chunk/")) {
        downloads.push(pathname);
        const part = parts[Number(pathname.slice(7))];
        assert.ok(part);

        return part.reply(init);
      }

      if (pathname === "/session/v1/login-request") {
        return Response.json({ data: { token: "fixture" }, success: true });
      }

      if (pathname === "/session") {
        return Response.json({ success: true });
      }

      assert.equal(pathname, "/queries/v1/query-request");

      const { sqlText }: { sqlText: string } = await new Request(
        input,
        init
      ).json();

      if (["BEGIN TRANSACTION", "COMMIT", "ROLLBACK"].includes(sqlText)) {
        return Response.json({
          data: {
            queryId,
            queryResultFormat: "json",
            statementTypeId: 20_480,
            total: 0,
          },
          success: true,
        });
      }

      return Response.json({
        data: {
          chunks: parts.map(({ rowCount }, index) => ({
            rowCount,
            url: `https://storage.example.test/chunk/${index}`,
          })),
          queryId,
          queryResultFormat: "json",
          rowset: inline,
          rowtype,
          statementTypeId: 4096,
          total: parts.reduce(
            (sum, part) => sum + part.rowCount,
            inline?.length ?? 0
          ),
        },
        success: true,
      });
    }
  );

  return downloads;
};

const collect = async <A>(stream: AsyncIterable<A>) => {
  const rows: A[] = [];

  for await (const row of stream) {
    rows.push(row);
  }

  return rows;
};

const plain = (body: BodyInit, rowCount = 1): Part => ({
  reply: () => Promise.resolve(new Response(body)),
  rowCount,
});

const effectConfig = () => ({ ...config, token: Redacted.make(config.token) });

test(
  "connector query, positional stream and indexed execution read inline and external JSON in order",
  deadline,
  async (context) => {
    const object = '{"decimal":9007199254740993.123400,"text":"雪"}';

    const downloads = fixture(
      context,
      [["1", null]],
      [
        plain(
          Uint8Array.from(
            gzipSync(JSON.stringify(["9007199254740993", object]))
          )
        ),
        plain('["3",null], ["4","{}"]', 2),
      ]
    );

    const session = await openSession({
      ...config,
      transformResultNames: (name) => name.toLowerCase(),
    });

    context.after(session.close);

    const expected = [
      [1n, null],
      [9_007_199_254_740_993n, object],
      [3n, null],
      [4n, "{}"],
    ];

    const cold = session.streamValues("SELECT fixture")[Symbol.asyncIterator]();
    const first = await cold.next();
    assert.deepEqual(first.value, expected[0]);
    assert.deepEqual(downloads, []);
    await cold.return?.();
    assert.deepEqual(downloads, []);

    const pages = await collect(session.streamValueBatches("SELECT fixture"));
    assert.deepEqual(pages, [[expected[0]], [expected[1]], expected.slice(2)]);
    const namedPages = await collect(session.streamBatches("SELECT fixture"));
    assert.deepEqual(
      namedPages,
      pages.map((page) => page.map(([id, obj]) => ({ id, obj })))
    );
    assert.deepEqual(
      await collect(session.streamValues("SELECT fixture")),
      expected
    );
    assert.deepEqual(
      await session.query("SELECT fixture"),
      expected.map(([id, obj]) => ({ id, obj }))
    );
    const detached = await session.execute("SELECT fixture");
    await session.close();
    assert.equal(detached.format, "json");
    assert.equal(detached.numRows, 4);
    const [batch] = detached.batches;
    assert.ok(batch);
    assert.throws(() => batch.get(0, -1), RangeError);
    assert.throws(() => batch.get(0.5, 0), RangeError);
    // @ts-expect-error JavaScript callers can supply array property names.
    assert.throws(() => batch.get(0, "constructor"), RangeError);
    // @ts-expect-error Invalid column access must not return the array length.
    assert.throws(() => batch.get(0, "length"), RangeError);
    assert.deepEqual(detached.names, ["ID", "OBJ"]);
    assert.deepEqual(detached.columns, columns);
    assert.ok(Object.isFrozen(detached.columns));
    assert.ok(detached.columns?.every((column) => Object.isFrozen(column)));
    assert.equal(detached.batches[1]?.get(0, 0), 9_007_199_254_740_993n);
    assert.equal(detached.batches[1]?.get(0, 1), object);
  }
);

test("empty connector JSON results yield zero decoded batches", async (context) => {
  fixture(context, [], []);
  const session = await openSession(config);
  context.after(session.close);
  assert.deepEqual(await collect(session.streamBatches("SELECT fixture")), []);
  assert.deepEqual(
    await collect(session.streamValueBatches("SELECT fixture")),
    []
  );
});

test("JSON fallback yields owned binary cells in a pool configured for Arrow views", async (context) => {
  fixture(
    context,
    [["abcd"], ["abcd"], [null]],
    [],
    [{ name: "BYTES", type: "binary" }]
  );
  const pool = await openPool({ ...config, binaryMode: "view" });
  context.after(pool.close);
  const rows = await pool.query("SELECT fixture");
  const first = rows[0]?.["BYTES"];
  const second = rows[1]?.["BYTES"];
  assert.ok(first instanceof Uint8Array && second instanceof Uint8Array);
  assert.deepEqual(first, Uint8Array.of(0xab, 0xcd));
  assert.deepEqual(second, first);
  assert.notEqual(first.buffer, second.buffer);
  assert.equal(rows[2]?.["BYTES"], null);
});

test(
  "chunk-only JSON is visible to tagged and pooled row paths, but never to Arrow streams",
  deadline,
  async (context) => {
    const downloads = fixture(context, undefined, [plain('["1",null]')]);
    const pool = await openPool(config, { maxConnections: 1 });
    context.after(pool.close);

    const unsupported = { kind: "unsupported", operation: "decode", queryId };
    await assert.rejects(
      collect(pool.streamArrowBatches("SELECT fixture")),
      unsupported
    );
    await assert.rejects(
      collect(pool.streamArrowIpc("SELECT fixture")),
      unsupported
    );

    assert.deepEqual(downloads, []);

    const result = await pool.withSession((connection) =>
      connection.queryValues("SELECT fixture")
    );

    assert.deepEqual(result, [[1n, null]]);
    assert.deepEqual(
      await pool.transaction((tx) => tx.queryValues("SELECT fixture")),
      result
    );
    assert.deepEqual(downloads, ["/chunk/0", "/chunk/0"]);
    await pool.close();

    await Effect.runPromise(
      Effect.gen(function* checkSql() {
        const sql = yield* SqlClient;
        const rows = yield* sql`SELECT fixture`;
        assert.deepEqual(rows, [{ ID: 1n, OBJ: null }]);
        const raw = yield* sql`SELECT fixture`.raw;
        assert.ok(
          Predicate.isObject(raw) &&
            "batches" in raw &&
            Array.isArray(raw.batches)
        );
        assert.equal(raw.batches[0]?.get(0, 0), 1n);
      }).pipe(
        Effect.provide(
          sqlLayer({ ...config, token: Redacted.make(config.token) })
        )
      )
    );
  }
);

test(
  "JSON named rows map columns once per query and safely expose an own __proto__ property",
  deadline,
  async (context) => {
    const downloads = fixture(context, [["1", null]], [plain('["2","{}"]')]);
    const calls: string[] = [];

    const transformResultNames = (name: string) => {
      calls.push(name);

      return name === "ID" ? "__proto__" : name.toLowerCase();
    };

    await Effect.runPromise(
      Effect.gen(function* checkNamedStreams() {
        const session = yield* ConnectorSession;
        const source = session.stream("SELECT fixture");
        assert.deepEqual(calls, []);
        const first = yield* source.pipe(Stream.take(1), Stream.runCollect);
        assert.deepEqual(downloads, []);
        assert.deepEqual(first.map(Object.keys), [["__proto__", "obj"]]);
        assert.deepEqual(calls, ["ID", "OBJ"]);

        const rows = yield* Stream.runCollect(source);
        assert.deepEqual(
          rows.map((row) => [
            Object.getPrototypeOf(row) === Object.prototype,
            Object.getOwnPropertyDescriptor(row, "__proto__")?.value,
            row["obj"],
          ]),
          [
            [true, 1n, null],
            [true, 2n, "{}"],
          ]
        );
        assert.deepEqual(calls, ["ID", "OBJ", "ID", "OBJ"]);

        const original = yield* session.query("SELECT fixture", undefined, {
          withoutTransforms: true,
        });

        assert.deepEqual(original, [
          { ID: 1n, OBJ: null },
          { ID: 2n, OBJ: "{}" },
        ]);
        assert.deepEqual(calls, ["ID", "OBJ", "ID", "OBJ"]);
      }).pipe(
        Effect.provide(
          sessionLayer({ ...effectConfig(), transformResultNames })
        )
      )
    );

    assert.deepEqual(downloads, ["/chunk/0", "/chunk/0"]);
  }
);

test(
  "JSON mapper collisions and failed callbacks leave positional and indexed reads usable",
  deadline,
  async (context) => {
    const downloads = fixture(context, [["1", null]], [plain('["2","{}"]')]);
    let mode: "collision" | "throw" = "collision";

    const session = await openSession({
      ...config,
      transformResultNames: (name) => {
        if (mode === "throw" && name === "OBJ") {
          throw new Error("private mapper");
        }

        return "duplicate";
      },
    });

    context.after(session.close);

    const diagnostic = {
      columnIndex: 1,
      kind: "protocol",
      operation: "decode",
      queryId,
    };

    await assert.rejects(session.query("SELECT fixture"), diagnostic);
    mode = "throw";
    await assert.rejects(collect(session.stream("SELECT fixture")), (error) => {
      assert.ok(error instanceof SessionError);
      assert.equal(error.columnIndex, diagnostic.columnIndex);
      assert.equal(error.queryId, diagnostic.queryId);
      assert.equal(error.operation, diagnostic.operation);
      assert.equal(error.kind, diagnostic.kind);
      assert.doesNotMatch(JSON.stringify(error), /private mapper/u);

      return true;
    });
    assert.deepEqual(downloads, []);
    assert.deepEqual(await session.queryValues("SELECT fixture"), [
      [1n, null],
      [2n, "{}"],
    ]);
    const executed = await session.execute("SELECT fixture");
    assert.deepEqual(executed.names, ["ID", "OBJ"]);
    assert.equal(executed.batches[1]?.get(0, 0), 2n);
  }
);

test(
  "duplicate physical JSON labels fail only named reads before storage access",
  deadline,
  async (context) => {
    const downloads = fixture(
      context,
      [["1", null]],
      [plain('["2","{}"]')],
      [...columns.slice(0, 1), { ...columns[1], name: "ID", type: "object" }]
    );

    await Effect.runPromise(
      Effect.gen(function* checkDuplicates() {
        const session = yield* ConnectorSession;
        const error = yield* Effect.flip(session.query("SELECT duplicate"));
        assert.equal(error.columnIndex, 1);
        assert.equal(error.queryId, queryId);
        assert.match(error.message, /duplicate column names/u);
        assert.deepEqual(downloads, []);

        assert.deepEqual(yield* session.queryValues("SELECT duplicate"), [
          [1n, null],
          [2n, "{}"],
        ]);
        const indexed = yield* session.execute("SELECT duplicate");
        assert.deepEqual(indexed.names, ["ID", "ID"]);
        assert.deepEqual(indexed.columns, [
          columns[0],
          { name: "ID", type: "object" },
        ]);
        assert.equal(indexed.batches[1]?.get(0, 1), "{}");
      }).pipe(Effect.provide(sessionLayer(effectConfig())))
    );
    assert.deepEqual(downloads, ["/chunk/0", "/chunk/0"]);
  }
);

test(
  "malformed inline JSON cells retain diagnostic metadata without opening storage",
  deadline,
  async (context) => {
    const downloads = fixture(
      context,
      [["private-cell", null]],
      [plain('["2",null]')]
    );

    const session = await openSession(config);
    context.after(session.close);

    const diagnostic = {
      columnIndex: 0,
      kind: "protocol",
      operation: "decode",
      queryId,
    };

    await assert.rejects(session.query("SELECT malformed"), diagnostic);
    await assert.rejects(session.queryValues("SELECT malformed"), diagnostic);
    await assert.rejects(session.execute("SELECT malformed"), diagnostic);
    assert.deepEqual(downloads, []);
  }
);

test(
  "zero-row JSON without an inline rowset avoids storage and still rejects Arrow-only reads",
  deadline,
  async (context) => {
    const downloads = fixture(context, undefined, []);
    const session = await openSession(config);
    context.after(session.close);

    assert.deepEqual(await session.query("SELECT empty"), []);
    const raw = await session.execute("SELECT empty");
    assert.equal(raw.numRows, 0);
    assert.deepEqual(raw.batches, []);
    assert.deepEqual(raw.columns, columns);
    await assert.rejects(collect(session.streamArrowBatches("SELECT empty")), {
      kind: "unsupported",
      queryId,
    });
    await assert.rejects(collect(session.streamArrowIpc("SELECT empty")), {
      kind: "unsupported",
      queryId,
    });
    assert.deepEqual(downloads, []);
  }
);

test(
  "rejects malformed JSON chunks without exposing object URLs or cell contents",
  deadline,
  async (context) => {
    const bodies = [
      { body: Uint8Array.of(91, 34, 0xff, 34, 93) },
      { body: '["hidden-wire-content",null' },
      { body: '["1",null],["2",null]' },
      { body: '["1"]' },
      { body: '["hidden-wire-content",null]', columnIndex: 0 },
      { body: '["1",{"secret":"hidden-wire-content"}]', columnIndex: 1 },
    ];

    let index = 0;

    const downloads = fixture(context, undefined, [
      {
        reply: () => {
          const body = bodies[index]?.body;
          index += 1;

          return Promise.resolve(new Response(body));
        },
        rowCount: 1,
      },
    ]);

    const session = await openSession(config);
    context.after(session.close);

    for (const { body, columnIndex } of bodies) {
      assert.notEqual(body, undefined);
      // oxlint-disable-next-line eslint/no-await-in-loop -- Each successive query receives the next bad object.
      await assert.rejects(session.queryValues("SELECT malformed"), (error) => {
        assert.ok(error instanceof SessionError);
        assert.deepEqual(
          {
            kind: error.kind,
            operation: error.operation,
            queryId: error.queryId,
          },
          { kind: "protocol", operation: "decode", queryId }
        );
        assert.doesNotMatch(
          JSON.stringify(error),
          /hidden-wire-content|storage\.example/u
        );
        assert.equal(error.columnIndex, columnIndex);
        assert.equal(error.chunkIndex, 1);
        assert.equal(error.decodeSource, "wire");

        return true;
      });
    }

    assert.deepEqual(
      downloads,
      bodies.map(() => "/chunk/0")
    );
  }
);

test(
  "inline JSON streams convert one page at a time and stop before storage",
  deadline,
  async (context) => {
    const rows = Array.from({ length: 1025 }, (_, index) => [
      String(index + 1),
      null,
    ]);

    const downloads = fixture(context, rows, [plain('["1026",null]')]);
    let converted = 0;

    const session = await openSession({
      ...config,
      resultCodecs: ({ name }) =>
        name === "ID"
          ? (value) => {
              converted += 1;

              return value;
            }
          : undefined,
    });

    context.after(session.close);
    const iterator = session.stream("SELECT paged")[Symbol.asyncIterator]();
    assert.equal(converted, 0);
    const first = await iterator.next();
    assert.deepEqual(first.value, { ID: 1n, OBJ: null });
    assert.ok(converted > 0 && converted <= 256);
    await iterator.return?.();
    assert.deepEqual(downloads, []);
    assert.ok(converted <= 256);
    converted = 0;
    const values = await collect(session.streamValues("SELECT paged"));
    assert.equal(converted, 1026);
    assert.deepEqual(
      values,
      Array.from({ length: 1026 }, (_, i) => [BigInt(i + 1), null])
    );
    assert.deepEqual(downloads, ["/chunk/0"]);
  }
);

test(
  "later inline JSON pages preserve absolute row positions and stop on codec failure",
  deadline,
  async (context) => {
    const rows = Array.from({ length: 600 }, (_, index) => [
      String(index),
      null,
    ]);

    const downloads = fixture(context, rows, [plain('["600",null]')]);

    const session = await openSession({
      ...config,
      resultCodecs: ({ name }) =>
        name === "ID"
          ? (value) => {
              assert.notEqual(value, 513n, "private codec value");

              return value;
            }
          : undefined,
    });

    context.after(session.close);

    const expected = {
      chunkIndex: 0,
      columnIndex: 0,
      decodeSource: "codec",
      queryId,
      rowIndex: 513,
    };

    await assert.rejects(
      collect(session.streamValues("SELECT rows")),
      expected
    );
    await assert.rejects(collect(session.stream("SELECT rows")), expected);
    await assert.rejects(session.query("SELECT rows"), expected);
    assert.deepEqual(downloads, []);
  }
);

test("a codec failure locates the second external JSON chunk and its row", async (context) => {
  fixture(
    context,
    [["1", null]],
    [plain('["2",null]'), plain('["3",null],["4",null]', 2)]
  );

  const session = await openSession({
    ...config,
    resultCodecs: ({ name }) =>
      name === "ID"
        ? (value) => {
            assert.notEqual(value, 4n, "private codec error");

            return value;
          }
        : undefined,
  });

  context.after(session.close);

  await assert.rejects(
    collect(session.streamValues("SELECT data")),
    (error) => {
      assert.ok(error instanceof SessionError);
      assert.equal(error.chunkIndex, 2);
      assert.equal(error.rowIndex, 1);
      assert.equal(error.columnIndex, 0);
      assert.equal(error.decodeSource, "codec");
      assert.doesNotMatch(JSON.stringify(error), /private codec/u);

      return true;
    }
  );
});

const gated = () => {
  const started = Promise.withResolvers<boolean>();
  const aborted = Promise.withResolvers<boolean>();

  const part: Part = {
    reply: ({ signal }) => {
      assert.ok(signal);
      const reply = Promise.withResolvers<Response>();
      signal.addEventListener(
        "abort",
        () => {
          aborted.resolve(true);
          reply.reject(signal.reason);
        },
        { once: true }
      );
      started.resolve(true);

      return reply.promise;
    },
    rowCount: 1,
  };

  return { aborted: aborted.promise, part, started: started.promise };
};

test(
  "returning a streamed JSON result cancels its in-flight storage requests",
  deadline,
  async (context) => {
    const first = gated();
    const second = gated();

    const downloads = fixture(
      context,
      [["1", null]],
      [first.part, second.part]
    );

    const session = await openSession({ ...config, streamChunkConcurrency: 2 });
    context.after(session.close);

    const stream = session.streamValues("SELECT fixture");
    const reader = stream[Symbol.asyncIterator]();

    const inline = await reader.next();
    assert.deepEqual(inline.value, [1n, null]);

    const reading = reader.next();
    await Promise.all([first.started, second.started]);
    assert.deepEqual(downloads, ["/chunk/0", "/chunk/1"]);
    await reader.return?.();
    await Promise.all([first.aborted, second.aborted]);
    const done = await reading;
    assert.equal(done.done, true);
  }
);

test(
  "a parked wide JSON consumer bounds queued wire bytes and retains independent binary cells after close",
  deadline,
  async (context) => {
    const ready = Promise.withResolvers<boolean>();
    const refilled = Promise.withResolvers<boolean>();
    const head = Promise.withResolvers<boolean>();
    const encoder = new TextEncoder();
    const width = 32_768;
    const binary = "00ff";

    const bodies = Array.from({ length: 8 }, (_, index) =>
      encoder.encode(
        JSON.stringify([
          String(index + 2),
          `part-${index}:${"雪".repeat(width + index)}`,
          binary,
        ])
      )
    );

    const completed = new Set<number>();

    const downloadedBytes = () =>
      [...completed].reduce(
        (total, index) => total + (bodies[index]?.length ?? 0),
        0
      );

    const windowBytes = bodies
      .slice(1, 4)
      .reduce((total, body) => total + body.length, 0);

    const parts = bodies.map((body, index): Part => ({
      reply: async () => {
        if (index === 0) {
          await head.promise;
        }

        return new Response(
          new ReadableStream(
            {
              pull(controller) {
                controller.enqueue(body);
                controller.close();
                completed.add(index);

                if (completed.has(1) && completed.has(2)) {
                  ready.resolve(true);
                }

                if (index === 3) {
                  refilled.resolve(true);
                }
              },
            },
            { highWaterMark: 0 }
          )
        );
      },
      rowCount: 1,
    }));

    const downloads = fixture(context, [["1", "inline", binary]], parts, [
      { name: "ID", scale: 0, type: "fixed" },
      { name: "PAYLOAD", type: "text" },
      { name: "BYTES", type: "binary" },
    ]);

    const session = await openSession({ ...config, streamChunkConcurrency: 3 });
    context.after(session.close);

    const stream = session.streamValues("SELECT wide rows");
    const reader = stream[Symbol.asyncIterator]();

    const inline = await reader.next();
    assert.deepEqual(inline.value, [1n, "inline", Uint8Array.of(0, 255)]);
    assert.deepEqual(downloads, []);
    const reading = reader.next();
    await ready.promise;
    await nextTurn();
    assert.deepEqual(downloads, ["/chunk/0", "/chunk/1", "/chunk/2"]);
    assert.equal(
      downloadedBytes(),
      (bodies[1]?.length ?? 0) + (bodies[2]?.length ?? 0)
    );
    head.resolve(true);
    const first = await reading;
    assert.ok(first.value);
    const [id, payload, bytes] = first.value;
    assert.equal(id, 2n);
    assert.equal(payload, `part-0:${"雪".repeat(width)}`);
    assert.ok(bytes instanceof Uint8Array);
    await refilled.promise;
    await nextTurn();

    const [firstBody] = bodies;
    assert.ok(firstBody);
    assert.ok(downloadedBytes() - firstBody.length <= windowBytes);
    assert.deepEqual(downloads, [
      "/chunk/0",
      "/chunk/1",
      "/chunk/2",
      "/chunk/3",
    ]);
    await reader.return?.();
    await session.close();
    assert.deepEqual(downloads, [
      "/chunk/0",
      "/chunk/1",
      "/chunk/2",
      "/chunk/3",
    ]);
    bytes[0] = 99;
    assert.deepEqual(inline.value?.[2], Uint8Array.of(0, 255));
    assert.deepEqual(bytes, Uint8Array.of(99, 255));
  }
);
