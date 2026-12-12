import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { openSession } from "../src/session-js.ts";
import type { SessionTransaction } from "../src/session-js.ts";

const config = { account: "fixture", token: "fixture", username: "fixture" };
const limit = { timeout: 5000 };

const rejection = async (work: Promise<unknown>) => {
  try {
    await work;
  } catch (error) {
    return { error };
  }

  throw new Error("Expected transaction rejection");
};

const mockSession = (context: TestContext) => {
  const calls: string[] = [];
  const queryTags: (readonly [string, string | undefined])[] = [];
  const pending = Promise.withResolvers<boolean>();
  const aborted = Promise.withResolvers<boolean>();
  let pendingRequestId: string | null = null;

  context.mock.method(
    globalThis,
    "fetch",
    async (input: URL, init: RequestInit) => {
      const url = new URL(input);

      if (url.pathname === "/session/v1/login-request") {
        calls.push("LOGIN");

        return Response.json({
          data: { token: "single-session" },
          success: true,
        });
      }

      assert.equal(
        new Headers(init.headers).get("authorization"),
        'Snowflake Token="single-session"'
      );

      if (url.pathname === "/session") {
        calls.push("LOGOUT");

        return Response.json({ success: true });
      }

      if (url.pathname === "/queries/v1/abort-request") {
        const body = await new Request(url, init).json();

        assert.equal(init.method, "POST");
        assert.ok(pendingRequestId);
        assert.deepEqual(body, { requestId: pendingRequestId });
        calls.push("ABORT REQUEST");

        return Response.json({ success: true });
      }

      assert.equal(url.pathname, "/queries/v1/query-request");

      const {
        sqlText,
        parameters,
      }: {
        sqlText: string;
        parameters: { QUERY_TAG?: string };
      } = await new Request(url, init).json();

      calls.push(sqlText);
      queryTags.push([sqlText, parameters.QUERY_TAG]);

      if (sqlText === "waiting") {
        const reply = Promise.withResolvers<Response>();
        const { signal } = init;
        assert.ok(signal);
        pendingRequestId = url.searchParams.get("requestId");
        signal.addEventListener(
          "abort",
          () => {
            calls.push("ABORT QUERY");
            aborted.resolve(true);
            reply.reject(signal.reason);
          },
          { once: true }
        );
        pending.resolve(true);

        return reply.promise;
      }

      return Response.json({
        data: {
          queryId: `query-${calls.length}`,
          queryResultFormat: "json",
          rowset: [["1"]],
          rowtype: [{ name: "N", scale: 0, type: "fixed" }],
          statementTypeId: 4096,
          total: 1,
        },
        success: true,
      });
    }
  );

  return { aborted, calls, pending, queryTags };
};

test(
  "transaction and reservation tags follow only their statements",
  limit,
  async (context) => {
    const { queryTags } = mockSession(context);
    const session = await openSession(config);
    context.after(session.close);
    await session.transaction(
      async (tx) => {
        await tx.query("transaction default");

        for await (const row of tx.streamValues("transaction stream")) {
          assert.deepEqual(row, [1n]);
        }

        await tx.execute("override", [], { queryTag: "one query" });

        for await (const row of tx.stream("clear", [], { queryTag: "" })) {
          assert.deepEqual(row, { N: 1n });
        }

        await tx.queryValues("restored");
      },
      { queryTag: "work unit" }
    );
    await session.withSession((conn) => conn.query("reserved"), {
      queryTag: "reservation",
    });
    await assert.rejects(
      session.transaction(
        async (tx) => {
          await tx.query("before failure");
          throw new Error("callback failed");
        },
        { queryTag: "failed work" }
      ),
      /callback failed/u
    );
    await session.query("outside");
    assert.deepEqual(queryTags, [
      ["BEGIN TRANSACTION", "work unit"],
      ["transaction default", "work unit"],
      ["transaction stream", "work unit"],
      ["override", "one query"],
      ["clear", ""],
      ["restored", "work unit"],
      ["COMMIT", "work unit"],
      ["reserved", "reservation"],
      ["BEGIN TRANSACTION", "failed work"],
      ["before failure", "failed work"],
      ["ROLLBACK", "failed work"],
      ["outside", undefined],
    ]);
  }
);

test(
  "JavaScript transactions commit same-session queries and fence an ordinary query",
  limit,
  async (context) => {
    const { calls } = mockSession(context);
    const session = await openSession(config);
    context.after(session.close);
    const entered = Promise.withResolvers<SessionTransaction>();
    const finish = Promise.withResolvers<boolean>();

    const work = session.transaction(async (tx, signal) => {
      assert.equal(signal.aborted, false);
      assert.deepEqual(await tx.queryValues("inside"), [[1n]]);
      const iterator = tx.stream("inside stream")[Symbol.asyncIterator]();
      const first = await iterator.next();
      assert.deepEqual(first.value, { N: 1n });
      entered.resolve(tx);
      await finish.promise;

      return "value";
    });

    const escaped = await entered.promise;
    const outside = session.queryValues("outside");
    finish.resolve(true);
    assert.equal(await work, "value");
    assert.deepEqual(await outside, [[1n]]);
    await assert.rejects(escaped.queryValues("stale"), /closed/u);
    assert.throws(
      () => escaped.streamValues("stale stream")[Symbol.asyncIterator](),
      /closed/u
    );
    await session.close();
    assert.deepEqual(calls, [
      "LOGIN",
      "BEGIN TRANSACTION",
      "inside",
      "inside stream",
      "COMMIT",
      "outside",
      "LOGOUT",
    ]);
  }
);

test(
  "JavaScript rollback preserves callback failure identity",
  limit,
  async (context) => {
    const { calls } = mockSession(context);
    const session = await openSession(config);
    context.after(session.close);
    const failure = Object.freeze({ arbitrary: true });

    const work = session.transaction(async (tx) => {
      await tx.query("inside");
      throw failure;
    });

    const rejected = await rejection(work);
    assert.equal(rejected.error, failure);
    await session.query("after rollback");
    assert.deepEqual(calls, [
      "LOGIN",
      "BEGIN TRANSACTION",
      "inside",
      "ROLLBACK",
      "after rollback",
    ]);
  }
);

test(
  "aborting during an unacknowledged submission retires the session",
  limit,
  async (context) => {
    const { aborted, calls, pending } = mockSession(context);
    const session = await openSession(config);
    context.after(session.close);
    const controller = new AbortController();
    const reason = new Error("caller cancelled");
    const callbackAborted = Promise.withResolvers<boolean>();

    const work = session.transaction(
      async (tx, signal) => {
        signal.addEventListener("abort", () => callbackAborted.resolve(true), {
          once: true,
        });
        await tx.queryValues("waiting");
      },
      { signal: controller.signal }
    );

    const rejected = rejection(work);
    await pending.promise;
    controller.abort(reason);

    const [result] = await Promise.all([
      rejected,
      aborted.promise,
      callbackAborted.promise,
    ]);

    assert.equal(result.error, reason);
    assert.equal(calls.at(-1), "LOGOUT");
    await assert.rejects(session.query("retired query"));
    await session.close();

    assert.deepEqual(calls, [
      "LOGIN",
      "BEGIN TRANSACTION",
      "waiting",
      "ABORT QUERY",
      "ABORT REQUEST",
      "LOGOUT",
    ]);
  }
);

test(
  "closing a JavaScript session stops an unacknowledged stream before logout",
  limit,
  async (context) => {
    const { calls, pending } = mockSession(context);
    const session = await openSession(config);
    context.after(session.close);

    const work = session.transaction(async (tx) => {
      const reader = tx.stream("waiting")[Symbol.asyncIterator]();
      await reader.next();
    });

    const rejected = assert.rejects(work, /closed/u);

    await pending.promise;
    await session.close();
    await rejected;
    assert.deepEqual(calls, [
      "LOGIN",
      "BEGIN TRANSACTION",
      "waiting",
      "ABORT QUERY",
      "ABORT REQUEST",
      "LOGOUT",
    ]);
  }
);

test(
  "cancelling an idle JavaScript transaction rolls back and leaves the session usable",
  limit,
  async (context) => {
    const { calls } = mockSession(context);
    const session = await openSession(config);
    context.after(session.close);
    const entered = Promise.withResolvers<boolean>();
    const cancelled = Promise.withResolvers<boolean>();
    const controller = new AbortController();
    const reason = new Error("cancel idle transaction");

    const work = session.transaction(
      async (_tx, signal) => {
        signal.addEventListener("abort", () => cancelled.resolve(true), {
          once: true,
        });
        entered.resolve(true);
        await cancelled.promise;
      },
      { signal: controller.signal }
    );

    const rejected = rejection(work);

    await entered.promise;
    controller.abort(reason);

    const result = await rejected;
    assert.equal(result.error, reason);
    assert.deepEqual(await session.queryValues("after rollback"), [[1n]]);
    assert.deepEqual(calls, [
      "LOGIN",
      "BEGIN TRANSACTION",
      "ROLLBACK",
      "after rollback",
    ]);
  }
);
