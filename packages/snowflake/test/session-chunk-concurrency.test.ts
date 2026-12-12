import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { openSession } from "../src/session-js.ts";

const inline = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
);

const options = { account: "fixture", token: "fixture", username: "fixture" };
const timeout = { timeout: 5000 };

const setup = (context: TestContext, count: number) => {
  const order: number[] = [];

  const gates = Array.from({ length: count }, () => ({
    aborted: Promise.withResolvers<true>(),
    response: Promise.withResolvers<Response>(),
    started: Promise.withResolvers<true>(),
  }));

  context.mock.method(globalThis, "fetch", (input: URL, init: RequestInit) => {
    const { pathname } = new URL(input);

    if (pathname.startsWith("/chunk/")) {
      const index = Number(pathname.slice(7));
      const gate = gates[index];
      assert.ok(gate);
      order.push(index);
      init.signal?.addEventListener(
        "abort",
        () => {
          gate.aborted.resolve(true);
          gate.response.reject(init.signal?.reason);
        },
        { once: true }
      );
      gate.started.resolve(true);

      return gate.response.promise;
    }

    if (pathname === "/session/v1/login-request") {
      return Promise.resolve(
        Response.json({ data: { token: "local-session" }, success: true })
      );
    }

    if (pathname === "/session") {
      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(pathname, "/queries/v1/query-request");

    return Promise.resolve(
      Response.json({
        data: {
          chunks: gates.map((_, index) => ({
            rowCount: 1,
            url: `https://storage.example.test/chunk/${index}`,
          })),
          queryId: "41f63b2e-b99d-4eab-be23-86e7769874a0",
          queryResultFormat: "arrow",
          rowsetBase64: inline.toString("base64"),
          rowtype: [
            { name: "ID", precision: 38, scale: 0, type: "fixed" },
            { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" },
            { name: "B", type: "boolean" },
            { name: "OCTETS", type: "binary" },
            { name: "TXT", type: "text" },
          ],
          total: count + 1,
        },
        success: true,
      })
    );
  });

  return { gates, order };
};

const chunk = (text: string) => {
  const bytes = Uint8Array.from(inline);
  const offset = inline.lastIndexOf("snow");

  assert.ok(offset !== -1 && text.length === 4);
  bytes.set(new TextEncoder().encode(text), offset);

  return new Response(bytes);
};

test(
  "inline-first stream defers GETs and delivers concurrent chunks in order",
  timeout,
  async (context) => {
    const { gates, order } = setup(context, 3);
    const [first, second, third] = gates;
    assert.ok(first && second && third);

    const session = await openSession({
      ...options,
      streamChunkConcurrency: 2,
    });

    context.after(session.close);

    const early = session.streamValues("SELECT values")[Symbol.asyncIterator]();
    const firstInline = await early.next();
    assert.equal(firstInline.value?.[4], "snow");
    await early.return?.();
    assert.deepEqual(order, []);

    const values = session.streamValues("SELECT values");
    const reader = values[Symbol.asyncIterator]();

    const secondInline = await reader.next();
    assert.equal(secondInline.value?.[4], "snow");

    const pending = reader.next();
    await Promise.all([first.started.promise, second.started.promise]);
    assert.deepEqual(order, [0, 1]);
    second.response.resolve(chunk("late"));
    first.response.resolve(chunk("soon"));

    const firstResult = await pending;
    const secondResult = await reader.next();
    assert.equal(firstResult.value?.[4], "soon");
    assert.equal(secondResult.value?.[4], "late");

    const last = reader.next();
    await third.started.promise;
    third.response.resolve(chunk("last"));

    const lastResult = await last;
    const done = await reader.next();
    assert.equal(lastResult.value?.[4], "last");
    assert.equal(done.done, true);
  }
);

test(
  "a decoded page stays readable after returning the iterator during a chunk download",
  timeout,
  async (context) => {
    const { gates, order } = setup(context, 1);

    const session = await openSession({
      ...options,
      streamChunkConcurrency: 2,
    });

    context.after(session.close);

    const pages = session.streamBatches("SELECT fixture");
    const reader = pages[Symbol.asyncIterator]();

    const first = await reader.next();
    assert.ok(!first.done);
    const [kept] = first.value;
    assert.deepEqual(order, []);
    const pulling = reader.next();
    const [gate] = gates;
    assert.ok(gate);
    await gate.started.promise;
    await reader.return?.();
    await gate.aborted.promise;
    const final = await pulling;
    assert.equal(final.done, true);
    assert.deepEqual(order, [0]);
    assert.equal(kept?.TXT, "snow");
  }
);

test(
  "collected Arrow rows keep chunk order when downloads finish out of order",
  timeout,
  async (context) => {
    const { gates, order } = setup(context, 2);
    const [first, second] = gates;
    assert.ok(first && second);
    const session = await openSession({ ...options, chunkConcurrency: 2 });
    context.after(session.close);

    const result = session.queryValues("SELECT values");
    await Promise.all([first.started.promise, second.started.promise]);
    assert.deepEqual(order, [0, 1]);
    second.response.resolve(chunk("late"));
    first.response.resolve(chunk("soon"));
    const rows = await result;
    assert.deepEqual(
      rows.map((row) => row[4]),
      ["snow", "soon", "late"]
    );
  }
);

test(
  "a later failing chunk interrupts an earlier pending GET",
  timeout,
  async (context) => {
    const { gates } = setup(context, 2);
    const [first, second] = gates;
    assert.ok(first && second);

    const session = await openSession({
      ...options,
      streamChunkConcurrency: 2,
    });

    context.after(session.close);

    const values = session.streamValues("SELECT values");
    const reader = values[Symbol.asyncIterator]();

    await reader.next();

    const pending = reader.next();
    await Promise.all([first.started.promise, second.started.promise]);
    second.response.resolve(new Response(null, { status: 403 }));
    await assert.rejects(pending, /unsuccessful HTTP status/u);
    await Promise.all([first.aborted.promise, second.aborted.promise]);
  }
);

test(
  "closing a session interrupts an in-flight chunk read",
  timeout,
  async (context) => {
    const { gates } = setup(context, 1);
    const [first] = gates;
    assert.ok(first);

    const session = await openSession(options);
    context.after(session.close);

    const values = session.streamValues("SELECT values");
    const reader = values[Symbol.asyncIterator]();

    await reader.next();

    const pending = assert.rejects(reader.next(), /closed/u);
    await first.started.promise;
    await session.close();
    await Promise.all([pending, first.aborted.promise]);
  }
);

test(
  "returning while reading a chunk cancels its body",
  timeout,
  async (context) => {
    const { gates } = setup(context, 1);
    const [first] = gates;
    assert.ok(first);

    const session = await openSession(options);
    context.after(session.close);

    const values = session.streamValues("SELECT values");
    const reader = values[Symbol.asyncIterator]();

    await reader.next();

    const pending = reader.next();
    await first.started.promise;

    const reading = Promise.withResolvers<true>();
    const cancelled = Promise.withResolvers<true>();
    first.response.resolve(
      new Response(
        new ReadableStream(
          {
            cancel: () => cancelled.resolve(true),
            pull: () => reading.resolve(true),
          },
          { highWaterMark: 0 }
        )
      )
    );
    await reading.promise;

    const returned = await reader.return?.();
    const result = await pending;
    assert.equal(returned?.done, true);
    assert.equal(result.done, true);
    await cancelled.promise;
  }
);
