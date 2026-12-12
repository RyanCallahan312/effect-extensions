import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";

import { createClient } from "../src/js.ts";

const config = { account: "org-account", token: "test-token" };

const inline = () =>
  Response.json({
    data: [["0"], ["1"]],
    resultSetMetaData: {
      partitionInfo: [{ rowCount: 2 }, { rowCount: 1 }],
      rowType: [{ name: "ID", scale: 0, type: "FIXED" }],
    },
    statementHandle: "batch-query",
  });

test("JS row reads preserve concurrent call order across partition boundaries", async (context) => {
  const partitions: (string | null)[] = [];

  context.mock.method(globalThis, "fetch", (url: URL) => {
    const partition = new URL(url).searchParams.get("partition");
    partitions.push(partition);

    return Promise.resolve(
      partition === null ? inline() : Response.json({ data: [["2"]] })
    );
  });

  const client = createClient(config);
  context.after(client.close);

  const reader = client.stream("SELECT ID")[Symbol.asyncIterator]();

  const result = await Promise.all(
    Array.from({ length: 4 }, () => reader.next())
  );

  assert.deepEqual(result, [
    { done: false, value: { ID: 0n } },
    { done: false, value: { ID: 1n } },
    { done: false, value: { ID: 2n } },
    { done: true, value: undefined },
  ]);
  assert.deepEqual(await reader.next(), { done: true, value: undefined });
  assert.deepEqual(partitions, [null, "1"]);
});

test("return interrupts an in-flight JS row read and settles queued reads", async (context) => {
  const transferStarted = Promise.withResolvers<AbortSignal>();

  context.mock.method(
    globalThis,
    "fetch",
    async (url: URL, init: RequestInit) => {
      if (!new URL(url).searchParams.has("partition")) {
        return inline();
      }

      const { signal } = init;
      assert.ok(signal);
      transferStarted.resolve(signal);

      if (!signal.aborted) {
        await once(signal, "abort");
      }

      throw signal.reason;
    }
  );

  const client = createClient(config);
  context.after(client.close);

  const reader = client.stream("SELECT ID")[Symbol.asyncIterator]();
  await Promise.all([reader.next(), reader.next()]);

  const pending = reader.next();
  const queued = reader.next();
  const signal = await transferStarted.promise;
  const done = { done: true, value: undefined };

  assert.deepEqual(await Promise.all([reader.return?.(), pending, queued]), [
    done,
    done,
    done,
  ]);
  assert.equal(signal.aborted, true);
  assert.deepEqual(await reader.next(), done);
});

test("stopping JS row reads discards remaining buffered rows", async (context) => {
  let calls = 0;

  context.mock.method(globalThis, "fetch", () => {
    calls += 1;

    return Promise.resolve(inline());
  });

  const client = createClient(config);
  context.after(client.close);

  const controller = new AbortController();

  const abortable = client.stream("SELECT ID", [], {
    signal: controller.signal,
  });

  const aborted = abortable[Symbol.asyncIterator]();
  const returned = client.stream("SELECT ID")[Symbol.asyncIterator]();
  const closed = client.stream("SELECT ID")[Symbol.asyncIterator]();

  await Promise.all([aborted.next(), returned.next(), closed.next()]);

  const reason = new Error("discard buffered rows");
  controller.abort(reason);
  await assert.rejects(aborted.next(), (error) => error === reason);
  assert.deepEqual(await returned.return?.(), { done: true, value: undefined });
  assert.deepEqual(await returned.next(), { done: true, value: undefined });
  await client.close();
  await assert.rejects(closed.next(), /closed/u);
  assert.equal(calls, 3);
});

test("JS batch streaming yields a decoded array per partition on demand", async (context) => {
  const paths: (string | null)[] = [];
  const requestId = "a7135aed-9015-4c1f-9c7c-8e06716fe948";
  context.mock.method(globalThis, "fetch", (url: URL, init: RequestInit) => {
    const params = new URL(url).searchParams;
    const partition = params.get("partition");
    paths.push(partition);

    if (partition === null) {
      assert.equal(params.get("requestId"), requestId);
      assert.deepEqual(JSON.parse(String(init.body)).bindings, {
        "1": { type: "FIXED", value: "7" },
      });

      return Promise.resolve(inline());
    }

    return Promise.resolve(Response.json({ data: [["2"]] }));
  });

  const client = createClient(config);
  context.after(client.close);

  const batches = client.streamBatches("SELECT ID WHERE ID = ?", [7n], {
    submission: { requestId },
  });

  const reader = batches[Symbol.asyncIterator]();
  assert.deepEqual(paths, []);
  assert.deepEqual(await reader.next(), {
    done: false,
    value: [{ ID: 0n }, { ID: 1n }],
  });
  assert.deepEqual(paths, [null]);
  assert.deepEqual(await reader.next(), { done: false, value: [{ ID: 2n }] });
  assert.deepEqual(await reader.next(), { done: true, value: undefined });
  assert.deepEqual(paths, [null, "1"]);
});

test(
  "batch abort cancels the current fetch and close rejects late readers",
  { timeout: 5000 },
  async (context) => {
    const transferStarted = Promise.withResolvers<AbortSignal>();
    const shutdownStarted = Promise.withResolvers<AbortSignal>();
    let downloads = 0;
    context.mock.method(
      globalThis,
      "fetch",
      async (url: URL, init: RequestInit) => {
        const partition = new URL(url).searchParams.get("partition");

        if (partition === null) {
          return inline();
        }

        assert.ok(init.signal);
        const started = downloads === 0 ? transferStarted : shutdownStarted;
        downloads += 1;
        started.resolve(init.signal);

        if (!init.signal.aborted) {
          await once(init.signal, "abort");
        }

        throw init.signal.reason;
      }
    );

    const client = createClient(config);
    context.after(client.close);
    const caller = new AbortController();
    const late = client.streamBatches("SELECT ID");
    const paused = late[Symbol.asyncIterator]();

    const abortable = client.streamBatches("SELECT ID", [], {
      signal: caller.signal,
    });

    const active = abortable[Symbol.asyncIterator]();

    await Promise.all([paused.next(), active.next()]);

    const reason = new Error("batch reader aborted");

    const reading = assert.rejects(
      active.next(),
      (failure) => failure === reason
    );

    const transfer = await transferStarted.promise;
    caller.abort(reason);
    await reading;
    assert.equal(transfer.aborted, true);

    const pending = late[Symbol.asyncIterator]();
    await pending.next();
    const pendingRead = assert.rejects(pending.next(), /closed/u);
    const shutdownTransfer = await shutdownStarted.promise;
    const close = client.close();
    assert.equal(close, client.close());
    await Promise.all([close, pendingRead]);
    assert.equal(shutdownTransfer.aborted, true);
    await assert.rejects(paused.next(), /closed/u);
    assert.throws(() => late[Symbol.asyncIterator](), /closed/u);
    assert.deepEqual(await paused.return?.(), { done: true, value: undefined });
  }
);
