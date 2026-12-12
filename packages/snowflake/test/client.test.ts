import assert from "node:assert/strict";
import { getEventListeners, once } from "node:events";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { Effect, Redacted } from "effect";
import * as SqlClient from "effect/sql/SqlClient";

import { SnowflakeClient, layer } from "../src/client.ts";
import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { createClient, SnowflakeError } from "../src/js.ts";

const config = {
  account: "org-account",
  token: "test-token",
  warehouse: "TEST",
};

const live = layer({ ...config, token: Redacted.make(config.token) });

test("JS client configuration rejects ambiguous credentials and throwing option getters", () => {
  for (const options of [
    { ...config, privateKey: "private fixture key", username: "USER" },
    {
      ...config,
      get token(): never {
        throw new Error("private options failure");
      },
    },
  ]) {
    assert.throws(
      () => createClient(options),
      // oxlint-disable-next-line promise/prefer-await-to-callbacks -- assert.throws uses a synchronous validation predicate.
      (error) => {
        assert.ok(error instanceof SnowflakeError);
        assert.equal(error.status, undefined);
        assert.equal(error.operation, "configure");
        assert.doesNotMatch(
          JSON.stringify(error),
          /private fixture|private options/u
        );

        return true;
      }
    );
  }
});

test("local key-pair errors carry no HTTP status", async (t) => {
  const client = createClient({
    account: config.account,
    fetch: () => assert.fail("Invalid key should fail before making a request"),
    privateKey: "private fixture key",
    username: "USER",
  });

  t.after(client.close);
  await assert.rejects(client.query("SELECT 1"), (error) => {
    assert.deepEqual(getSnowflakeDiagnostics(error), {
      kind: "configuration",
      operation: "configure",
      outcome: "failed",
    });
    assert.doesNotMatch(JSON.stringify(error), /private fixture/u);

    return true;
  });
});

test("diagnostics accept unrelated unknown catch values", () => {
  assert.equal(getSnowflakeDiagnostics("caller stopped"), undefined);
  assert.equal(getSnowflakeDiagnostics(null), undefined);
  assert.equal(
    getSnowflakeDiagnostics(new Error("unrelated failure")),
    undefined
  );
});

test("JS rejects an invalid bulk binding with its position before issuing HTTP", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", () => {
    throw new Error("unexpected fetch");
  });

  const client = createClient(config);
  t.after(() => client.close());
  await assert.rejects(
    client.insertRows({
      columns: ["ORDER_ID", "AMOUNT"],
      rows: [
        [1, 2.5],
        [2, Number.POSITIVE_INFINITY],
      ],
      table: ["ORDERS"],
    }),
    (error) =>
      error instanceof SnowflakeError &&
      error.operation === "bind" &&
      error.rowIndex === 1 &&
      error.columnIndex === 1 &&
      error.parameterIndex === 3
  );
  assert.equal(fetch.mock.callCount(), 0);
});

const makeResult = (rows: string[][], counts = [rows.length]) => ({
  data: rows,
  resultSetMetaData: {
    partitionInfo: counts.map((rowCount) => ({ rowCount })),
    rowType: [{ name: "ID", scale: 0, type: "FIXED" }],
  },
  statementHandle: "query-id",
});

const waitForAbort = async (signal: AbortSignal) => {
  if (!signal.aborted) {
    await once(signal, "abort");
  }

  throw signal.reason;
};

const observeCallerMirror = (context: TestContext, caller: AbortSignal) => {
  const any = AbortSignal.any.bind(AbortSignal);
  const mirrors: AbortSignal[] = [];
  context.mock.method(AbortSignal, "any", (signals: AbortSignal[]) => {
    const result = any(signals);

    if (signals.length === 1 && signals[0] === caller) {
      mirrors.push(result);
    }

    return result;
  });

  return mirrors;
};

test("caller mirrors detach after queries, stream completion, return, and failure", async (context) => {
  const caller = new AbortController();
  const mirrors = observeCallerMirror(context, caller.signal);

  const client = createClient({
    ...config,
    fetch: async (input, init) => {
      const { statement } = await new Request(input, init).json();

      return statement === "select rejected"
        ? Response.json({ code: "001003" }, { status: 422 })
        : Response.json(makeResult([["1"]]));
    },
  });

  context.after(client.close);
  const request = { signal: caller.signal };
  assert.deepEqual(await client.queryValues("select success", [], request), [
    [1n],
  ]);
  const [mirror] = mirrors;
  assert.ok(mirror);
  assert.deepEqual(getEventListeners(mirror, "abort"), []);

  await assert.rejects(
    client.queryValues("select rejected", [], request),
    SnowflakeError
  );
  assert.deepEqual(getEventListeners(mirror, "abort"), []);
  const completeStream = client.streamValues("select complete", [], request);
  const completed = completeStream[Symbol.asyncIterator]();
  assert.deepEqual(await completed.next(), { done: false, value: [1n] });
  const end = await completed.next();
  assert.equal(end.done, true);
  assert.deepEqual(getEventListeners(mirror, "abort"), []);

  const earlyStream = client.streamValues("select early", [], request);
  const early = earlyStream[Symbol.asyncIterator]();

  assert.deepEqual(getEventListeners(mirror, "abort"), []);
  assert.deepEqual(await early.next(), { done: false, value: [1n] });
  assert.equal(getEventListeners(mirror, "abort").length, 1);
  await early.return?.();
  assert.deepEqual(getEventListeners(mirror, "abort"), []);
  const failingStream = client.streamValues("select rejected", [], request);
  const failure = failingStream[Symbol.asyncIterator]();
  await assert.rejects(failure.next(), SnowflakeError);
  assert.deepEqual(getEventListeners(mirror, "abort"), []);
  assert.equal(mirrors.length, 1);

  const stopped = new Error("already stopped");
  caller.abort(stopped);
  await assert.rejects(
    client.queryValues("select skipped", [], request),
    stopped
  );
  const skipped = client.streamValues("select skipped", [], request);
  assert.throws(() => skipped[Symbol.asyncIterator](), stopped);
  assert.deepEqual(getEventListeners(mirror, "abort"), []);
});

test(
  "a shared abort traverses a stopping listener and releases simultaneous requests",
  { timeout: 5000 },
  async (context) => {
    const caller = new AbortController();
    caller.signal.addEventListener("abort", (event) =>
      event.stopImmediatePropagation()
    );
    const mirrors = observeCallerMirror(context, caller.signal);
    const concurrency = 16;
    const entered = Promise.withResolvers<boolean>();
    let started = 0;

    const fetch: typeof globalThis.fetch = (input, init) => {
      if (new URL(String(input)).pathname.endsWith("/cancel")) {
        return Promise.resolve(Response.json({ code: "000000" }));
      }

      started += 1;

      if (started === concurrency) {
        entered.resolve(true);
      }

      assert.ok(init?.signal);

      return waitForAbort(init.signal);
    };

    const first = createClient({ ...config, fetch });
    const second = createClient({ ...config, fetch });
    context.after(first.close);
    context.after(second.close);

    const outcomes = Promise.allSettled(
      Array.from({ length: concurrency }, (_, index) =>
        (index % 2 === 0 ? first : second).queryValues("select pending", [], {
          signal: caller.signal,
        })
      )
    );

    await entered.promise;
    const [mirror] = mirrors;
    assert.ok(mirror);
    assert.equal(mirrors.length, 1);
    assert.equal(getEventListeners(mirror, "abort").length, 1);
    const reason = new Error("shared caller cancelled");
    caller.abort(reason);

    for (const outcome of await outcomes) {
      assert.equal(outcome.status, "rejected");
      assert.equal(outcome.reason, reason);
    }

    assert.deepEqual(getEventListeners(mirror, "abort"), []);
  }
);

test(
  "closing releases abandoned readers and overlapping pulls before a later caller abort",
  { timeout: 5000 },
  async (context) => {
    const caller = new AbortController();
    const mirrors = observeCallerMirror(context, caller.signal);
    const partitionStarted = Promise.withResolvers<boolean>();

    const client = createClient({
      ...config,
      fetch: (_input, init) => {
        if (init?.method === "POST") {
          return Promise.resolve(Response.json(makeResult([["1"]], [1, 1])));
        }

        assert.ok(init?.signal);
        partitionStarted.resolve(true);

        return waitForAbort(init.signal);
      },
    });

    context.after(client.close);
    const request = { signal: caller.signal };

    const abandonedStream = client.streamValues(
      "select abandoned",
      [],
      request
    );

    const abandoned = abandonedStream[Symbol.asyncIterator]();
    const returnedBeforePull = abandonedStream[Symbol.asyncIterator]();
    assert.deepEqual(mirrors, []);
    assert.deepEqual(await returnedBeforePull.return?.(), {
      done: true,
      value: undefined,
    });
    assert.deepEqual(await returnedBeforePull.next(), {
      done: true,
      value: undefined,
    });
    assert.deepEqual(mirrors, []);

    const stream = client.streamValues("select parked", [], request);
    const reader = stream[Symbol.asyncIterator]();
    assert.deepEqual(await reader.next(), { done: false, value: [1n] });
    const pending = Promise.allSettled([reader.next(), reader.next()]);
    await partitionStarted.promise;
    const closing = client.close();
    caller.abort(new Error("caller stopped later"));
    const [first, second] = await pending;
    assert.equal(first?.status, "rejected");
    assert.equal(second?.status, "rejected");
    assert.match(String(first.reason), /Snowflake client closed/u);
    assert.equal(second.reason, first.reason);
    await closing;
    await assert.rejects(abandoned.next(), /Snowflake client closed/u);
    const [mirror] = mirrors;
    assert.ok(mirror);
    assert.deepEqual(getEventListeners(mirror, "abort"), []);
  }
);

test("one JS reader can abort while another client reads the same detached statement", async (t) => {
  const pending = Promise.withResolvers<AbortSignal>();
  const methods: string[] = [];
  t.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    const { pathname } = new URL(url);
    methods.push(`${init.method} ${pathname}`);

    if (pathname.endsWith("/cancel")) {
      return Promise.resolve(Response.json({ code: "000000" }));
    }

    if (init.method === "POST") {
      const statementHandle =
        methods.length === 1 ? "query-id" : "second-query";

      return Promise.resolve(
        Response.json({ statementHandle }, { status: 202 })
      );
    }

    if (methods.length === 2) {
      const { signal } = init;
      assert.ok(signal);
      const response = Promise.withResolvers<Response>();
      signal.addEventListener("abort", () => response.reject(signal.reason), {
        once: true,
      });
      pending.resolve(signal);

      return response.promise;
    }

    return Promise.resolve(Response.json(makeResult([["42"]])));
  });

  const submitter = createClient(config);
  const reader = createClient(config);
  t.after(() => reader.close());
  t.after(() => submitter.close());
  const handle = await submitter.submitStatement("SELECT ID");
  const abort = new AbortController();
  const waiting = submitter.getResult(handle, { signal: abort.signal });
  const signal = await pending.promise;
  abort.abort(new Error("reader stopped"));
  await assert.rejects(waiting, /reader stopped/u);
  assert.ok(signal.aborted);
  await submitter.close();

  const rows = [];

  for await (const row of reader.streamResult(handle)) {
    rows.push(row);
  }

  assert.deepEqual(rows, [{ ID: 42n }]);
  assert.deepEqual(methods, [
    "POST /api/v2/statements",
    "GET /api/v2/statements/query-id",
    "GET /api/v2/statements/query-id",
  ]);
  const second = await reader.submitStatement("SELECT ID");
  await reader.cancelStatement(second);
  assert.equal(methods.at(-1), "POST /api/v2/statements/second-query/cancel");
});

test("Effect SQL binds, quotes identifiers and exposes both client services", async (t) => {
  const bodies: string[] = [];
  t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) => {
    bodies.push(String(init.body));

    return Promise.resolve(
      Response.json(makeResult([["9223372036854775809"]]))
    );
  });
  await Effect.runPromise(
    Effect.gen(function* verifySqlClient() {
      const sql = yield* SqlClient.SqlClient;
      const sf = yield* SnowflakeClient;
      assert.equal(sql, sf);

      const rows =
        yield* sql`SELECT ${sql('A"B')} FROM ${sql("TEST.TABLE")} WHERE ID = ${7}`;

      assert.deepEqual(rows, [{ ID: 9_223_372_036_854_775_809n }]);
      assert.deepEqual(yield* sql`SELECT ID`.values, [
        [9_223_372_036_854_775_809n],
      ]);
      assert.equal(
        yield* Effect.isFailure(
          sql.withTransaction(Effect.die("must never enter callback"))
        ),
        true
      );
      assert.equal(yield* Effect.isFailure(Effect.scoped(sql.reserve)), true);
    }).pipe(Effect.provide(live))
  );
  assert.equal(bodies.length, 2);
  const [first] = bodies;
  assert.ok(first);
  const body = JSON.parse(first);
  assert.equal(
    body.statement,
    'SELECT "A""B" FROM "TEST"."TABLE" WHERE ID = ?'
  );
  assert.deepEqual(body.bindings, { "1": { type: "FIXED", value: "7" } });
  assert.equal(body.warehouse, "TEST");
});

test("an early iterator return does not download the next partition", async (t) => {
  const calls: string[] = [];
  t.mock.method(globalThis, "fetch", (url: URL) => {
    calls.push(String(url));

    return Promise.resolve(
      Response.json(
        calls.length === 1 ? makeResult([["1"]], [1, 1]) : makeResult([["3"]])
      )
    );
  });
  const client = createClient(config);

  const iterator = client.stream("select id")[Symbol.asyncIterator]();
  assert.deepEqual(await iterator.next(), { done: false, value: { ID: 1n } });
  assert.deepEqual(await iterator.return?.(), { done: true, value: undefined });

  assert.equal(calls.length, 1);
  assert.deepEqual(await client.queryValues("select 3"), [[3n]]);
  await Promise.all([client.close(), client.close()]);
  await assert.rejects(client.query("select 4"), /closed/u);
});

test("plain JS errors carry safe SQL diagnostics", async (t) => {
  const requestId = "75c58bc3-d151-4036-ada3-c66d1dd46e85";
  t.mock.method(globalThis, "fetch", () =>
    Promise.resolve(
      Response.json(
        {
          code: "001003",
          message: "sensitive server text",
          sqlState: "42000",
          statementHandle: "query-id",
        },
        { status: 422 }
      )
    )
  );
  const client = createClient(config);

  try {
    await assert.rejects(
      client.query("select", [], { submission: { requestId } }),
      (error) =>
        error instanceof SnowflakeError &&
        error.code === "001003" &&
        error.queryId === "query-id" &&
        error.requestId === requestId &&
        error.sqlState === "42000" &&
        !JSON.stringify(error).includes("sensitive")
    );
  } finally {
    await client.close();
  }
});

test(
  "aborting an in-flight JS query releases the caller and allows the next query",
  { timeout: 5000 },
  async (t) => {
    const requestStarted = Promise.withResolvers<AbortSignal>();
    let first = true;
    t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) => {
      if (!first) {
        return Promise.resolve(Response.json(makeResult([["8"]])));
      }

      first = false;

      assert.ok(init.signal);
      requestStarted.resolve(init.signal);

      return waitForAbort(init.signal);
    });
    const client = createClient(config);
    const controller = new AbortController();

    try {
      const reading = client.query("select slow", [], {
        signal: controller.signal,
      });

      const signal = await requestStarted.promise;
      controller.abort(new Error("stopped by caller"));
      await assert.rejects(reading, /stopped by caller/u);
      assert.equal(signal.aborted, true);
      assert.deepEqual(await client.query("select 8"), [{ ID: 8n }]);
    } finally {
      await client.close();
    }
  }
);

test(
  "close is idempotent and stops paused streams and in-flight reads",
  { timeout: 5000 },
  async (t) => {
    const streamStarted = Promise.withResolvers<AbortSignal>();
    const queryStarted = Promise.withResolvers<AbortSignal>();
    let calls = 0;
    t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) => {
      calls += 1;

      if (calls === 1) {
        return Promise.resolve(Response.json(makeResult([["1"]], [1, 1])));
      }

      assert.ok(init.signal);
      const started = calls === 2 ? streamStarted : queryStarted;
      started.resolve(init.signal);

      return waitForAbort(init.signal);
    });
    const client = createClient(config);
    const paused = client.stream("select paused")[Symbol.asyncIterator]();
    assert.deepEqual(await paused.next(), { done: false, value: { ID: 1n } });

    const active = client.stream("select active")[Symbol.asyncIterator]();
    const streamRead = assert.rejects(active.next(), /closed/u);
    const streamSignal = await streamStarted.promise;
    const queryRead = assert.rejects(client.query("select query"), /closed/u);
    const querySignal = await queryStarted.promise;
    const closing = client.close();
    assert.equal(closing, client.close());
    await Promise.all([closing, streamRead, queryRead]);

    assert.equal(streamSignal.aborted, true);
    assert.equal(querySignal.aborted, true);
    assert.equal(calls, 3);
    assert.deepEqual(await paused.return?.(), { done: true, value: undefined });
    await assert.rejects(paused.next(), /closed/u);
    assert.equal(closing, client[Symbol.asyncDispose]());
  }
);

test("refreshes a supplied JavaScript credential callback per request", async (t) => {
  const seen: (string | null)[] = [];
  t.mock.method(globalThis, "fetch", (_url: URL, init: RequestInit) => {
    seen.push(new Headers(init.headers).get("authorization"));

    return Promise.resolve(Response.json(makeResult([["1"]])));
  });
  let version = 0;

  const client = createClient({
    ...config,
    token: () => {
      version += 1;

      return Promise.resolve(`token-${version}`);
    },
  });

  try {
    await client.query("select 1");
    await client.query("select 2");
    assert.deepEqual(seen, ["Bearer token-1", "Bearer token-2"]);
  } finally {
    await client.close();
  }
});
