import assert from "node:assert/strict";
import { test } from "node:test";

import { Deferred, Effect, Fiber, Redacted, Stream } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { StatementTimeoutError } from "effect/sql/SqlError";
import { TestClock } from "effect/testing";

import { layerWithHttpClient, SnowflakeClient } from "../src/client.ts";
import { createClient, SnowflakeError } from "../src/js.ts";
import { makeTransport, SnowflakeTransportError } from "../src/transport.ts";

const path = "/api/v2/statements";
const handle = "known";
const recoveryId = "ea7b46ed-bdc1-8c32-d593-764fcad64e83";
const credential = Redacted.make("fixture");

const options = {
  queryTimeout: 10,
  token: credential,
  url: "https://fixture.snowflakecomputing.com",
};

const settings = { account: "fixture", queryTimeout: 10, token: credential };
const submission = { requestId: recoveryId };
const statement = { statement: "select 1", timeout: 30 };

test("rejects nonpositive and infinite local timeouts at transport construction", async () => {
  const http = HttpClient.make(() => Effect.die("Unexpected HTTP request"));

  const failures = await Effect.runPromise(
    Effect.forEach(
      [0, -1, Number.NaN, Number.POSITIVE_INFINITY],
      (queryTimeout) =>
        makeTransport({ ...options, queryTimeout }).pipe(Effect.flip)
    ).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  for (const failure of failures) {
    assert.equal(failure.kind, "configuration");
    assert.equal(failure.operation, "configure");
    assert.match(failure.message, /queryTimeout/u);
  }
});

test("local timeout before a credential resolves carries no dispatch ambiguity", async () => {
  await Effect.runPromise(
    Effect.gen(function* credentialDeadline() {
      const started = yield* Deferred.make<boolean>();
      const http = HttpClient.make(() => Effect.die("Unexpected HTTP request"));

      const transport = yield* makeTransport({
        ...options,
        token: Deferred.succeed(started, true).pipe(
          Effect.andThen(Effect.never)
        ),
      }).pipe(Effect.provideService(HttpClient.HttpClient, http));

      const fiber = yield* Effect.forkChild(
        Effect.flip(transport.execute(statement, submission))
      );

      yield* Deferred.await(started);
      yield* TestClock.adjust("10 millis");

      const failure = yield* Fiber.join(fiber);

      assert.equal(failure.operation, "submit");
      assert.equal(failure.timedOut, true);
      assert.equal(failure.acknowledgementUnknown, undefined);
      assert.equal(failure.requestId, recoveryId);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

for (const operation of ["inline", "handoff"] as const) {
  test(`local deadline aborts the initial ${operation} POST once and retains the request ID`, async () => {
    await Effect.runPromise(
      Effect.gen(function* headersDeadline() {
        const sending = yield* Deferred.make<AbortSignal>();
        let posts = 0;

        const http = HttpClient.make((request, url, signal) =>
          Effect.gen(function* holdHeaders() {
            assert.equal(request.method, "POST");
            assert.equal(url.pathname, path);
            assert.equal(url.searchParams.get("requestId"), recoveryId);
            assert.ok(
              "body" in request.body && request.body.body instanceof Uint8Array
            );

            const wire = JSON.parse(
              new TextDecoder().decode(request.body.body)
            );

            assert.equal(wire.timeout, 30);
            assert.equal(wire.queryTimeout, undefined);
            posts += 1;
            yield* Deferred.succeed(sending, signal);

            return yield* Effect.never;
          })
        );

        const transport = yield* makeTransport(options).pipe(
          Effect.provideService(HttpClient.HttpClient, http)
        );

        const work =
          operation === "inline"
            ? transport.execute(statement, submission).pipe(Effect.asVoid)
            : transport
                .submitStatement(statement, submission)
                .pipe(Effect.asVoid);

        const fiber = yield* Effect.forkChild(Effect.flip(work));
        const signal = yield* Deferred.await(sending);
        yield* TestClock.adjust("10 millis");

        const failure = yield* Fiber.join(fiber);

        assert.equal(signal.aborted, true);
        assert.equal(posts, 1);
        assert.equal(failure.operation, "submit");
        assert.equal(failure.timedOut, true);
        assert.equal(failure.acknowledgementUnknown, true);
        assert.equal(failure.requestId, recoveryId);
        assert.equal(failure.queryId, undefined);
      }).pipe(Effect.provide(TestClock.layer()))
    );
  });
}

test("a stalled accepted POST body keeps submission ambiguity and releases the reader at the local deadline", async () => {
  const started = Promise.withResolvers<boolean>();
  let released = false;
  let posts = 0;

  const body = new ReadableStream(
    {
      cancel() {
        released = true;
      },
      pull() {
        started.resolve(true);

        return Promise.withResolvers<never>().promise;
      },
    },
    { highWaterMark: 0 }
  );

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      posts += 1;
      assert.equal(url.pathname, path);
      assert.equal(request.method, "POST");

      return HttpClientResponse.fromWeb(
        request,
        new Response(body, { status: 202 })
      );
    })
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* acceptedBodyDeadline() {
      const transport = yield* makeTransport(options);

      const fiber = yield* Effect.forkChild(
        Effect.flip(transport.execute(statement, submission))
      );

      yield* Effect.promise(() => started.promise);
      yield* TestClock.adjust("10 millis");

      return yield* Fiber.join(fiber);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.equal(posts, 1);
  assert.equal(released, true);
  assert.equal(failure.operation, "submit");
  assert.equal(failure.timedOut, true);
  assert.equal(failure.acknowledgementUnknown, true);
  assert.equal(failure.requestId, recoveryId);
  assert.equal(failure.queryId, undefined);
});

test("a local deadline stops an owned poll and cancels only the known handle", async () => {
  await Effect.runPromise(
    Effect.gen(function* pollingDeadline() {
      const polling = yield* Deferred.make<AbortSignal>();
      const requests: string[] = [];

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* holdPoll() {
          requests.push(`${request.method} ${url.pathname}`);

          if (request.method === "GET") {
            yield* Deferred.succeed(polling, signal);

            return yield* Effect.never;
          }

          const response =
            url.pathname === path
              ? Response.json({ statementHandle: handle }, { status: 202 })
              : Response.json({});

          return HttpClientResponse.fromWeb(request, response);
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const fiber = yield* Effect.forkChild(
        Effect.flip(transport.execute(statement, submission))
      );

      const signal = yield* Deferred.await(polling);
      yield* TestClock.adjust("10 millis");

      const failure = yield* Fiber.join(fiber);

      assert.equal(signal.aborted, true);
      assert.equal(failure.operation, "poll");
      assert.equal(failure.timedOut, true);
      assert.equal(failure.queryId, handle);
      assert.equal(failure.requestId, recoveryId);
      assert.equal(failure.acknowledgementUnknown, undefined);
      assert.deepEqual(requests, [
        `POST ${path}`,
        `GET ${path}/${handle}`,
        `POST ${path}/${handle}/cancel`,
      ]);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("a detached result lookup has a fresh local deadline and never cancels", async () => {
  await Effect.runPromise(
    Effect.gen(function* detachedDeadline() {
      const opened = yield* Deferred.make<AbortSignal>();

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* holdDetachedLookup() {
          assert.equal(request.method, "GET");
          assert.equal(url.pathname, `${path}/${handle}`);
          yield* Deferred.succeed(opened, signal);

          return yield* Effect.never;
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      yield* TestClock.adjust("1 hour");

      const fiber = yield* Effect.forkChild(
        Effect.flip(transport.getResult(handle))
      );

      const signal = yield* Deferred.await(opened);
      yield* TestClock.adjust("10 millis");

      const failure = yield* Fiber.join(fiber);

      assert.equal(signal.aborted, true);
      assert.equal(failure.operation, "poll");
      assert.equal(failure.timedOut, true);
      assert.equal(failure.queryId, handle);
      assert.equal(failure.requestId, undefined);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

for (const mode of ["collect", "stream"] as const) {
  test(`${mode} partitions use only the remaining SQL API operation budget`, async () => {
    await Effect.runPromise(
      Effect.gen(function* partitionDeadline() {
        const partition = yield* Deferred.make<AbortSignal>();
        const requests: string[] = [];

        const http = HttpClient.make((request, url, signal) =>
          Effect.gen(function* holdPartition() {
            requests.push(`${request.method} ${url.pathname}${url.search}`);

            if (request.method === "POST") {
              yield* Effect.sleep("8 millis");

              return HttpClientResponse.fromWeb(
                request,
                Response.json({
                  data: [["first"]],
                  resultSetMetaData: {
                    partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
                    rowType: [{ name: "NAME", type: "TEXT" }],
                  },
                  statementHandle: handle,
                })
              );
            }

            assert.equal(url.searchParams.get("partition"), "1");
            yield* Deferred.succeed(partition, signal);

            return yield* Effect.never;
          })
        );

        const work = Effect.gen(function* readResult() {
          const client = yield* SnowflakeClient;

          return yield* mode === "collect"
            ? client
                .query("select 1", undefined, submission)
                .pipe(Effect.asVoid)
            : Stream.runDrain(client.stream("select 1", undefined, submission));
        }).pipe(
          Effect.provide(layerWithHttpClient(settings)),
          Effect.provideService(HttpClient.HttpClient, http)
        );

        const fiber = yield* Effect.forkChild(Effect.flip(work));
        yield* TestClock.adjust("8 millis");

        const signal = yield* Deferred.await(partition);
        yield* TestClock.adjust("2 millis");

        const failure = yield* Fiber.join(fiber);

        assert.equal(signal.aborted, true);
        assert.ok(failure.reason instanceof StatementTimeoutError);

        const { cause } = failure.reason;

        assert.ok(cause instanceof SnowflakeTransportError);
        assert.equal(cause.operation, "partition");
        assert.equal(cause.queryId, handle);
        assert.equal(cause.requestId, recoveryId);
        assert.equal(cause.timedOut, true);
        assert.equal(requests.length, 2);
      }).pipe(Effect.provide(TestClock.layer()))
    );
  });
}

test("the Promise API forwards numeric queryTimeout and exposes the statement handle alias", async () => {
  const client = createClient({
    account: "fixture",
    fetch: (_input, init) =>
      init?.method === "GET"
        ? Promise.withResolvers<Response>().promise
        : Promise.resolve(Response.json({})),
    queryTimeout: 10,
    token: "fixture",
  });

  try {
    await assert.rejects(client.getResult(handle), (failure) => {
      assert.ok(failure instanceof SnowflakeError);
      assert.equal(failure.operation, "poll");
      assert.equal(failure.statementHandle, handle);
      assert.equal(failure.queryId, handle);
      assert.match(failure.message, /local query deadline/u);

      return true;
    });
  } finally {
    await client.close();
  }
});
