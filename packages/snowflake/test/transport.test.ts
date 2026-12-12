import assert from "node:assert/strict";
import { test } from "node:test";
import { gzipSync } from "node:zlib";

import {
  Clock,
  Deferred,
  Effect,
  Fiber,
  Logger,
  Redacted,
  Stream,
} from "effect";
import type { Schema } from "effect";
import { FetchHttpClient, HttpClient, HttpClientResponse } from "effect/http";
import type { HttpClientRequest } from "effect/http";
import { TestClock } from "effect/testing";

import { makeTransport, SnowflakeTransportError } from "../src/transport.ts";

const origin = "https://example.snowflakecomputing.com";
const path = "/api/v2/statements";
const requestIdPattern = /^[a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}$/iu;
const exampleRequestId = "ea7b46ed-bdc1-8c32-d593-764fcad64e83";

const options = {
  pollInterval: 0,
  token: Redacted.make("private-token"),
  url: origin,
};

const inlineResult = {
  code: "090001",
  data: [["1"]],
  resultSetMetaData: {
    format: "jsonv2",
    numRows: 1,
    rowType: [
      { name: "VALUE", nullable: false, precision: 1, scale: 0, type: "fixed" },
    ],
  },
  statementHandle: "019d6ed0-0502-3101-0000-096d00421082",
};

const json = (
  request: HttpClientRequest.HttpClientRequest,
  body: Schema.Json,
  status = 200
) => HttpClientResponse.fromWeb(request, Response.json(body, { status }));

const success = (
  statementHandle: string,
  value: string,
  partitionCount = 1
) => ({
  data: [[value]],
  resultSetMetaData: {
    partitionInfo: Array.from({ length: partitionCount }, () => ({
      rowCount: 1,
    })),
    rowType: [
      {
        name: "VALUE",
        nullable: true,
        precision: null,
        scale: null,
        type: "text",
      },
    ],
  },
  statementHandle,
});

test("explicit async execution polls the original origin and pulls partitions on demand", async () => {
  const requests: string[] = [];
  let polls = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      assert.equal(url.origin, origin);
      assert.equal(request.headers.authorization, "Bearer private-token");
      assert.equal(
        request.headers["x-snowflake-authorization-token-type"],
        "PROGRAMMATIC_ACCESS_TOKEN"
      );
      requests.push(
        request.method === "POST"
          ? `POST ${url.pathname}`
          : `GET ${url.pathname}${url.search}`
      );

      if (request.method === "POST") {
        assert.equal(url.searchParams.get("async"), "true");
        assert.match(url.searchParams.get("requestId") ?? "", requestIdPattern);
        assert.equal(url.searchParams.get("retry"), null);

        if (
          !("body" in request.body && request.body.body instanceof Uint8Array)
        ) {
          assert.fail("Expected JSON request body");
        }

        assert.deepEqual(
          JSON.parse(new TextDecoder().decode(request.body.body)),
          {
            bindings: { "1": { type: "TEXT", value: "first" } },
            statement: "select ?",
          }
        );

        return json(
          request,
          {
            statementHandle: "query-1",
            statementStatusUrl: "https://untrusted.test/",
          },
          202
        );
      }

      if (url.searchParams.get("partition") === "1") {
        return json(request, { data: [[null]] });
      }

      polls += 1;

      if (polls === 1) {
        return json(request, { statementHandle: "query-1" }, 202);
      }

      return json(request, success("query-1", "first", 2));
    })
  );

  const result = await Effect.runPromise(
    Effect.gen(function* result() {
      const transport = yield* makeTransport({ ...options, async: true });

      return yield* transport.execute({
        bindings: { "1": { type: "TEXT", value: "first" } },
        statement: "select ?",
      });
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(result.queryId, "query-1");
  assert.equal(result.partitionCount, 2);
  assert.deepEqual(result.rowType, [
    { name: "VALUE", nullable: true, type: "text" },
  ]);
  assert.deepEqual(result.rows, [["first"]]);
  const { fetchPartition } = result;
  assert.equal(await Effect.runPromise(fetchPartition(0)), result.rows);
  assert.deepEqual(requests, [
    `POST ${path}`,
    `GET ${path}/query-1`,
    `GET ${path}/query-1`,
  ]);
  assert.deepEqual(await Effect.runPromise(result.fetchPartition(1)), [[null]]);
  assert.equal(requests.at(-1), `GET ${path}/query-1?partition=1`);
});

test("raw statement streams are cold and preserve empty partitions", async () => {
  let submits = 0;
  let partitionReads = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      if (request.method === "POST") {
        assert.equal(url.searchParams.get("async"), "false");
        submits += 1;

        return json(request, {
          ...inlineResult,
          data: [],
          resultSetMetaData: {
            ...inlineResult.resultSetMetaData,
            partitionInfo: [{ rowCount: 0 }, { rowCount: 1 }],
          },
        });
      }

      assert.equal(url.searchParams.get("partition"), "1");
      partitionReads += 1;

      return json(request, { data: [["1"]] });
    })
  );

  await Effect.runPromise(
    Effect.gen(function* runTwice() {
      const transport = yield* makeTransport(options);
      const stream = transport.streamStatement({ statement: "select 1" });
      assert.equal(submits, 0);

      const first = yield* stream.pipe(Stream.take(1), Stream.runCollect);
      assert.equal(partitionReads, 0);
      assert.deepEqual(
        first.map((batch) => batch.rows),
        [[]]
      );

      const all = yield* Stream.runCollect(stream);
      assert.equal(submits, 2);
      assert.equal(partitionReads, 1);
      assert.deepEqual(all, [
        {
          columns: inlineResult.resultSetMetaData.rowType,
          partitionCount: 2,
          partitionIndex: 0,
          rows: [],
          statementHandle: inlineResult.statementHandle,
        },
        {
          columns: inlineResult.resultSetMetaData.rowType,
          partitionCount: 2,
          partitionIndex: 1,
          rows: [["1"]],
          statementHandle: inlineResult.statementHandle,
        },
      ]);
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );
});

test("prefetches raw result partitions concurrently while preserving their order", async () => {
  const completed: string[] = [];

  const batches = await Effect.runPromise(
    Effect.gen(function* readConcurrently() {
      const secondCompleted = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* respond() {
          const partition = url.searchParams.get("partition");

          if (partition === "1") {
            yield* Deferred.await(secondCompleted);
            completed.push(partition);

            return json(request, { data: [["second"]] });
          }

          if (partition === "2") {
            completed.push(partition);
            yield* Deferred.succeed(secondCompleted, true);

            return json(request, { data: [["third"]] });
          }

          return json(request, success("ordered", "first", 3));
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      return yield* Stream.runCollect(transport.streamResult("ordered", 2));
    }).pipe(Effect.timeout("2 seconds"))
  );

  assert.deepEqual(completed, ["2", "1"]);
  assert.deepEqual(
    batches.map((batch) => batch.rows),
    [[["first"]], [["second"]], [["third"]]]
  );
});

test("releases a prefetch request when a raw result stream stops early", async () => {
  let requestSignal: AbortSignal | undefined;

  const batches = await Effect.runPromise(
    Effect.gen(function* stopAfterFirst() {
      const prefetched = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* respond() {
          assert.equal(request.method, "GET");

          if (url.searchParams.has("partition")) {
            requestSignal = signal;
            yield* Deferred.succeed(prefetched, true);

            return yield* Effect.never;
          }

          return json(request, success("prefetch", "first", 2));
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      return yield* transport.streamResult("prefetch", 2).pipe(
        Stream.tap(() => Deferred.await(prefetched)),
        Stream.take(1),
        Stream.runCollect
      );
    }).pipe(Effect.timeout("2 seconds"))
  );

  assert.deepEqual(
    batches.map((batch) => batch.rows),
    [[["first"]]]
  );
  assert.equal(requestSignal?.aborted, true);
});

test("cancels a known running statement when execution is interrupted", async () => {
  const requests: string[] = [];
  await Effect.runPromise(
    Effect.gen(function* cancellation() {
      const polling = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* handleRequest() {
          requests.push(`${request.method} ${url.pathname}`);

          if (url.pathname.endsWith("/cancel")) {
            return json(request, {});
          }

          if (request.method === "POST") {
            assert.equal(url.searchParams.get("async"), "false");

            return json(request, { statementHandle: "running" }, 202);
          }

          yield* Deferred.succeed(polling, true);

          return yield* Effect.never;
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const fiber = yield* Effect.forkChild(
        transport.execute({ statement: "select 1" })
      );

      yield* Deferred.await(polling);
      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.timeout("2 seconds"))
  );
  assert.deepEqual(requests, [
    `POST ${path}`,
    `GET ${path}/running`,
    `POST ${path}/running/cancel`,
  ]);
});

test("cancels the owned handle once when a successful poll reports another handle", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(`${request.method} ${url.pathname}`);

      if (url.pathname.endsWith("/cancel")) {
        return json(request, {});
      }

      return request.method === "POST"
        ? json(request, { statementHandle: "owned" }, 202)
        : json(request, success("unrelated", "another query"));
    })
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* mismatchedPoll() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(transport.execute({ statement: "select 1" }));
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(failure.kind, "protocol");
  assert.equal(failure.queryId, "owned");
  assert.deepEqual(requests, [
    `POST ${path}`,
    `GET ${path}/owned`,
    `POST ${path}/owned/cancel`,
  ]);
});

for (const ownership of ["owned", "detached"] as const) {
  test(`interrupting terminal body read preserves ${ownership} ownership`, async () => {
    const requests: string[] = [];
    const reading = Promise.withResolvers<boolean>();
    let released = false;

    const body = new ReadableStream(
      {
        cancel() {
          released = true;
        },
        pull() {
          reading.resolve(true);

          return Promise.withResolvers<never>().promise;
        },
      },
      { highWaterMark: 0 }
    );

    const http = HttpClient.make((request, url) =>
      Effect.sync(() => {
        requests.push(`${request.method} ${url.pathname}`);

        if (url.pathname.endsWith("/cancel")) {
          return json(request, {});
        }

        return request.method === "POST"
          ? json(request, { statementHandle: "held" }, 202)
          : HttpClientResponse.fromWeb(request, new Response(body));
      })
    );

    await Effect.runPromise(
      Effect.gen(function* interruptTerminalRead() {
        const transport = yield* makeTransport(options);

        const work =
          ownership === "owned"
            ? transport.execute({ statement: "select 1" })
            : transport.getResult("held");

        const running = yield* Effect.forkChild(work);
        yield* Effect.promise(() => reading.promise);
        yield* Fiber.interrupt(running);
      }).pipe(
        Effect.provideService(HttpClient.HttpClient, http),
        Effect.timeout("2 seconds")
      )
    );

    assert.equal(released, true);
    assert.deepEqual(
      requests,
      ownership === "owned"
        ? [`POST ${path}`, `GET ${path}/held`, `POST ${path}/held/cancel`]
        : [`GET ${path}/held`]
    );
  });
}

test("interrupting an inline submission before its handle aborts only the HTTP request", async () => {
  const requests: string[] = [];

  await Effect.runPromise(
    Effect.gen(function* interruptSubmission() {
      const sent = yield* Deferred.make<AbortSignal>();

      const http = HttpClient.make((request, url, signal) =>
        Effect.gen(function* waitForResponse() {
          requests.push(`${request.method} ${url.pathname}`);
          assert.equal(url.searchParams.get("async"), "false");
          yield* Deferred.succeed(sent, signal);

          return yield* Effect.never;
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const fiber = yield* Effect.forkChild(
        transport.execute(
          { statement: "select 1" },
          { requestId: exampleRequestId }
        )
      );

      const signal = yield* Deferred.await(sent);
      yield* Fiber.interrupt(fiber);
      assert.equal(signal.aborted, true);
    }).pipe(Effect.timeout("2 seconds"))
  );

  assert.deepEqual(requests, [`POST ${path}`]);
});

test("preserves safe failure fields and submits a write only once", async () => {
  let calls = 0;

  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      calls += 1;

      return json(
        request,
        {
          code: "000904",
          message: "Private SQL or parameter data from Snowflake",
          sqlState: "42000",
          statementHandle: "query-2",
        },
        422
      );
    })
  );

  const error = await Effect.runPromise(
    Effect.gen(function* error() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(
        transport.execute({ statement: "insert into private_table values (1)" })
      );
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.ok(error instanceof SnowflakeTransportError);
  assert.equal(error.status, 422);
  assert.equal(error.code, "000904");
  assert.equal(error.sqlState, "42000");
  assert.equal(error.queryId, "query-2");
  assert.match(error.requestId ?? "", requestIdPattern);
  assert.doesNotMatch(JSON.stringify(error), /private|parameter/iu);
  assert.equal(calls, 1);
});

test("does not allow the fetch transport to follow redirects", async () => {
  let redirect: RequestRedirect | undefined;

  const fetch: typeof globalThis.fetch = (_url, init) => {
    redirect = init?.redirect;
    assert.equal(init?.redirect, "error");
    assert.equal(init?.credentials, "omit");
    assert.equal(init?.referrerPolicy, "no-referrer");

    return Promise.resolve(
      new Response(null, {
        headers: { location: "https://untrusted.test/" },
        status: 307,
      })
    );
  };

  const result = await Effect.runPromise(
    Effect.gen(function* result() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(transport.execute({ statement: "select 1" }));
    }).pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.equal(result.status, 307);
  assert.equal(redirect, "error");
});

const boundedAcknowledgement = async (headers: HeadersInit) => {
  let released = false;

  const body = new ReadableStream(
    {
      cancel() {
        released = true;
      },
      pull(controller) {
        controller.enqueue(new Uint8Array(1024 * 1024 + 1));
      },
    },
    { highWaterMark: 0 }
  );

  const http = HttpClient.make((request) =>
    Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(body, { headers, status: 202 })
      )
    )
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* readAcknowledgement() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(transport.execute({ statement: "select 1" }));
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(released, true);
  assert.equal(failure.acknowledgementUnknown, true);
  assert.match(failure.message, /exceeded its byte limit/u);
};

test("bounds SQL API result metadata and streamed acknowledgement bytes", async () => {
  await Promise.all([
    boundedAcknowledgement({}),
    boundedAcknowledgement({ "content-length": "1" }),
  ]);

  let pulled = false;

  const result = new ReadableStream(
    {
      pull() {
        pulled = true;
      },
    },
    { highWaterMark: 0 }
  );

  const http = HttpClient.make((request) =>
    Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(result, {
          headers: { "content-length": String(128 * 1024 * 1024 + 1) },
        })
      )
    )
  );

  const failure = await Effect.runPromise(
    Effect.gen(function* boundedResult() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(transport.execute({ statement: "select 1" }));
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(pulled, false);
  assert.match(failure.message, /exceeded its byte limit/u);
});

test("requests ordered batch results using the returned child handles", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(url.pathname);

      if (request.method === "POST") {
        if (
          !("body" in request.body && request.body.body instanceof Uint8Array)
        ) {
          assert.fail("Expected JSON request body");
        }

        const body = JSON.parse(new TextDecoder().decode(request.body.body));
        assert.equal(body.parameters.MULTI_STATEMENT_COUNT, "2");

        return json(request, { statementHandles: ["one", "two"] });
      }

      const handle = url.pathname.endsWith("/one") ? "one" : "two";

      return json(request, success(handle, handle));
    })
  );

  const results = await Effect.runPromise(
    Effect.gen(function* results() {
      const transport = yield* makeTransport(options);

      return yield* transport.executeBatch(
        { statement: "select 1; select 2" },
        2
      );
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(
    results.map((result) => result.rows),
    [[["one"]], [["two"]]]
  );
  assert.deepEqual(requests, [path, `${path}/one`, `${path}/two`]);
});

test("rejects duplicate batch handles before fetching any child result", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(`${request.method} ${url.pathname}`);

      return json(request, { statementHandles: ["same", "same"] });
    })
  );

  const error = await Effect.runPromise(
    Effect.gen(function* duplicateBatch() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(
        transport.executeBatch({ statement: "select 1; select 2" }, 2)
      );
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(error.kind, "protocol");
  assert.match(error.message, /duplicate statement handles/u);
  assert.deepEqual(requests, [`POST ${path}`]);
});

test("accepts a bare partition array and detects a partition row-count mismatch", async () => {
  const http = HttpClient.make((request, url) => {
    if (request.method === "POST") {
      return Effect.succeed(json(request, success("query-3", "first", 3)));
    }

    return Effect.succeed(
      json(
        request,
        url.searchParams.get("partition") === "1" ? [["second"]] : { data: [] }
      )
    );
  });

  const result = await Effect.runPromise(
    Effect.gen(function* result() {
      const transport = yield* makeTransport(options);

      return yield* transport.execute({ statement: "select 1" });
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(await Effect.runPromise(result.fetchPartition(1)), [
    ["second"],
  ]);
  const error = await Effect.runPromise(Effect.flip(result.fetchPartition(2)));
  assert.equal(error.kind, "protocol");
  assert.equal(error.queryId, "query-3");
});

test("rejects invalid TEXT cells and row widths in both inline and later partitions", async () => {
  await Effect.runPromise(
    Effect.forEach(
      [[[123]], [["extra", null]]],
      (data) =>
        Effect.gen(function* malformedText() {
          const initial = success("invalid-text", "valid", 2);

          const inline = HttpClient.make((request) =>
            Effect.succeed(json(request, { ...initial, data }))
          );

          const later = HttpClient.make((request) =>
            Effect.succeed(
              json(request, request.method === "POST" ? initial : { data })
            )
          );

          const statement = { statement: "select 'text'" };

          const inlineError = yield* Effect.flip(
            Effect.flatMap(makeTransport(options), (transport) =>
              transport.execute(statement)
            ).pipe(Effect.provideService(HttpClient.HttpClient, inline))
          );

          const laterError = yield* Effect.flip(
            Effect.flatMap(makeTransport(options), (transport) =>
              Stream.runCollect(transport.streamStatement(statement))
            ).pipe(Effect.provideService(HttpClient.HttpClient, later))
          );

          assert.equal(inlineError.kind, "protocol");
          assert.equal(inlineError.operation, "submit");
          assert.equal(laterError.kind, "protocol");
          assert.equal(laterError.operation, "partition");
        }),
      { discard: true }
    )
  );
});

test("resolves credentials per request and does not retry an acquisition failure", async () => {
  let acquisitions = 0;
  const authorization: string[] = [];

  const failure = new SnowflakeTransportError({
    kind: "transport",
    message: "private provider diagnostic",
    operation: "configure",
  });

  const token = Effect.suspend(() => {
    acquisitions += 1;

    if (acquisitions === 3) {
      return Effect.fail(failure);
    }

    return Effect.succeed(Redacted.make(`token-${acquisitions}`));
  });

  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      authorization.push(request.headers.authorization ?? "");

      if (request.method === "POST") {
        return json(request, { statementHandle: "query-4" }, 202);
      }

      return json(request, success("query-4", "first", 2));
    })
  );

  const error = await Effect.runPromise(
    Effect.gen(function* credentialRefresh() {
      const transport = yield* makeTransport({ ...options, token });
      const result = yield* transport.execute({ statement: "select 1" });

      return yield* Effect.flip(result.fetchPartition(1));
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(authorization, ["Bearer token-1", "Bearer token-2"]);
  assert.equal(acquisitions, 3);
  assert.equal(error.kind, "configuration");
  assert.equal(error.status, undefined);
  assert.doesNotMatch(JSON.stringify(error), /private/u);
});

test("invalid SQL API credentials fail locally on construction or provider resolution", async () => {
  const http = HttpClient.make(() => Effect.die("Unexpected request"));

  const wiped = Redacted.make("wiped-token");
  Redacted.wipeUnsafe(wiped);

  const invalid = [
    { ...options, token: Redacted.make("") },
    { ...options, token: Redacted.make(" \t") },
    { ...options, token: wiped },
  ];

  const rejected = await Promise.all(
    invalid.map((settings) =>
      Effect.runPromise(
        makeTransport(settings).pipe(
          Effect.flip,
          Effect.provideService(HttpClient.HttpClient, http)
        )
      )
    )
  );

  for (const failure of rejected) {
    assert.equal(failure.kind, "configuration");
    assert.equal(failure.operation, "configure");
    assert.equal(failure.status, undefined);
  }

  const failure = await Effect.runPromise(
    Effect.gen(function* rejectedProviderValue() {
      const transport = yield* makeTransport({
        ...options,
        token: Effect.succeed(Redacted.make("private\nvalue")),
      });

      return yield* Effect.flip(transport.execute({ statement: "select 1" }));
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(failure.kind, "configuration");
  assert.equal(failure.operation, "submit");
  assert.equal(failure.status, undefined);
  assert.equal(failure.acknowledgementUnknown, undefined);
  assert.doesNotMatch(JSON.stringify(failure), /private/u);
});

test("returns an inline result in one request by default", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(request.method);
      assert.equal(url.searchParams.get("async"), "false");

      if (
        !("body" in request.body && request.body.body instanceof Uint8Array)
      ) {
        assert.fail("Expected JSON request body");
      }

      assert.deepEqual(
        JSON.parse(new TextDecoder().decode(request.body.body)),
        {
          parameters: { use_cached_result: "false" },
          statement: "select 1",
          timeout: 5,
        }
      );

      return json(request, inlineResult);
    })
  );

  const result = await Effect.runPromise(
    Effect.gen(function* inlineSubmission() {
      const transport = yield* makeTransport(options);

      return yield* transport.execute({
        parameters: { use_cached_result: "false" },
        statement: "select 1",
        timeout: 5,
      });
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(result.rows, [["1"]]);
  assert.equal(result.partitionCount, 1);
  assert.deepEqual(requests, ["POST"]);
});

test("retries throttled GETs and waits for a pending partition", async () => {
  const partitionStatuses = [429, 202, 200];
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(
        request.method === "POST"
          ? `POST ${url.pathname}`
          : `GET ${url.pathname}${url.search}`
      );

      if (request.method === "POST") {
        return json(request, success("query-5", "first", 2));
      }

      const status = partitionStatuses.shift();

      if (status === 429) {
        return json(request, { code: "390505" }, status);
      }

      if (status === 202) {
        return json(
          request,
          { code: "333334", statementHandle: "query-5" },
          status
        );
      }

      return json(request, { data: [["second"]] });
    })
  );

  const second = await Effect.runPromise(
    Effect.gen(function* partitionRead() {
      const transport = yield* makeTransport(options);
      const result = yield* transport.execute({ statement: "select 1" });
      const partition = yield* Effect.forkChild(result.fetchPartition(1));
      yield* TestClock.adjust("2 seconds");

      return yield* Fiber.join(partition);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.deepEqual(second, [["second"]]);
  assert.deepEqual(requests, [
    `POST ${path}`,
    `GET ${path}/query-5?partition=1`,
    `GET ${path}/query-5?partition=1`,
    `GET ${path}/query-5?partition=1`,
  ]);
});

test("polls immediately and backs off from 12 ms to a 1 second cap", async () => {
  const times: number[] = [];

  const http = HttpClient.make((request) =>
    Effect.gen(function* handlePoll() {
      if (request.method === "POST") {
        return json(request, { statementHandle: "adaptive" }, 202);
      }

      times.push(yield* Clock.currentTimeMillis);

      return times.length < 10
        ? json(request, { statementHandle: "adaptive" }, 202)
        : json(request, success("adaptive", "done"));
    })
  );

  await Effect.runPromise(
    Effect.gen(function* runAdaptive() {
      const transport = yield* makeTransport({
        ...options,
        pollInterval: undefined,
      });

      const running = yield* Effect.forkChild(
        transport.execute({ statement: "select 1" })
      );

      yield* TestClock.adjust("4 seconds");
      yield* Fiber.join(running);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.deepEqual(times, [0, 12, 36, 84, 180, 372, 756, 1524, 2524, 3524]);
});

test("uses a fixed interval and respects Retry-After on submission, pending, and throttling", async () => {
  const times: number[] = [];

  const http = HttpClient.make((request) =>
    Effect.gen(function* handlePoll() {
      let body: Schema.Json = { statementHandle: "fixed" };
      let status = 202;
      let retryAfter = "1";

      if (request.method === "GET") {
        times.push(yield* Clock.currentTimeMillis);

        switch (times.length) {
          case 1: {
            retryAfter = "Thu, 01 Jan 1970 00:00:03 GMT";
            break;
          }

          case 2: {
            status = 429;
            retryAfter = "2";
            break;
          }

          case 3:
          case 4: {
            retryAfter = "malformed";
            break;
          }

          default: {
            status = 200;
            body = success("fixed", "done");
          }
        }
      }

      return HttpClientResponse.fromWeb(
        request,
        Response.json(body, { headers: { "Retry-After": retryAfter }, status })
      );
    })
  );

  await Effect.runPromise(
    Effect.gen(function* runFixed() {
      const transport = yield* makeTransport({ ...options, pollInterval: 50 });

      const running = yield* Effect.forkChild(
        transport.execute({ statement: "select 1" })
      );

      yield* TestClock.adjust("6 seconds");
      yield* Fiber.join(running);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.deepEqual(times, [1000, 3000, 5000, 5050, 5100]);
});

test("cancels a known statement when interrupted before Retry-After elapses", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(`${request.method} ${url.pathname}`);

      if (url.pathname.endsWith("/cancel")) {
        return json(request, {});
      }

      return HttpClientResponse.fromWeb(
        request,
        Response.json(
          { statementHandle: "waiting" },
          {
            headers: { "Retry-After": "60" },
            status: 202,
          }
        )
      );
    })
  );

  await Effect.runPromise(
    Effect.gen(function* interruptDelay() {
      const transport = yield* makeTransport(options);

      const running = yield* Effect.forkChild(
        transport.execute({ statement: "select 1" })
      );

      yield* TestClock.adjust("1 millis");
      yield* Fiber.interrupt(running);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.deepEqual(requests, [`POST ${path}`, `POST ${path}/waiting/cancel`]);
});

test("continues polling a matching 429 QueryStatus beyond the transient retry limit", async () => {
  const times: number[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.gen(function* runningStatus() {
      assert.ok(!url.pathname.endsWith("/cancel"));

      const status = {
        code: "333334",
        sqlState: "00000",
        statementHandle: "running-429",
        statementStatusUrl: `${path}/running-429`,
      };

      if (request.method === "POST") {
        return json(request, status, 202);
      }

      times.push(yield* Clock.currentTimeMillis);

      if (times.length === 3) {
        return HttpClientResponse.fromWeb(
          request,
          Response.json(status, {
            headers: { "Retry-After": "2" },
            status: 429,
          })
        );
      }

      return times.length <= 5
        ? json(request, status, 429)
        : json(request, success("running-429", "done"));
    })
  );

  const result = await Effect.runPromise(
    Effect.gen(function* runPendingQuery() {
      const transport = yield* makeTransport(options);

      const running = yield* Effect.forkChild(
        transport.execute({ statement: "select 1" })
      );

      yield* TestClock.adjust("4 seconds");

      return yield* Fiber.join(running);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.deepEqual(times, [0, 250, 500, 2500, 2750, 3000]);
  assert.deepEqual(result.rows, [["done"]]);
});

test("bounds generic or mismatched 429 status retries", async () => {
  let reads = 0;
  let cancels = 0;

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      if (url.pathname.endsWith("/cancel")) {
        cancels += 1;

        return json(request, {});
      }

      if (request.method === "POST") {
        return json(request, { statementHandle: "expected" }, 202);
      }

      reads += 1;

      return json(
        request,
        reads % 2 === 1
          ? { code: "390505" }
          : {
              code: "333334",
              statementHandle: "different",
            },
        429
      );
    })
  );

  const error = await Effect.runPromise(
    Effect.gen(function* runThrottled() {
      const transport = yield* makeTransport(options);

      const running = yield* Effect.forkChild(
        Effect.flip(transport.execute({ statement: "select 1" }))
      );

      yield* TestClock.adjust("10 seconds");

      return yield* Fiber.join(running);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );

  assert.equal(error.status, 429);
  assert.equal(error.queryId, "expected");
  assert.equal(reads, 4);
  assert.equal(cancels, 1);
});

test("returns BEGIN and COMMIT handles without fetching their results", async () => {
  const handles = ["begin-handle", "write-handle", "commit-handle"];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      assert.equal(request.method, "POST");
      assert.equal(url.searchParams.get("requestId"), exampleRequestId);
      assert.equal(url.searchParams.get("retry"), "true");

      return json(request, { ...inlineResult, statementHandles: handles });
    })
  );

  const received = await Effect.runPromise(
    Effect.gen(function* transaction() {
      const transport = yield* makeTransport(options);

      return yield* transport.executeBatchHandles(
        { statement: "begin; insert into t values (1); commit" },
        3,
        { requestId: exampleRequestId, retry: true }
      );
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(received, handles);
});

test("assigns a fresh UUID on each run of a statement Effect", async () => {
  const seen: (string | null)[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      seen.push(url.searchParams.get("requestId"));

      return json(request, inlineResult);
    })
  );

  await Effect.runPromise(
    Effect.gen(function* repeatedExecution() {
      const transport = yield* makeTransport(options);
      const execute = transport.execute({ statement: "select 1" });
      yield* execute;
      yield* execute;
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(seen.length, 2);
  assert.match(seen[0] ?? "", requestIdPattern);
  assert.match(seen[1] ?? "", requestIdPattern);
  assert.notEqual(seen[0], seen[1]);
});

test("retries a submission only when explicitly supplied the same request ID", async () => {
  const seen: (string | null)[][] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      seen.push([
        url.searchParams.get("requestId"),
        url.searchParams.get("retry"),
      ]);

      return seen.length === 1
        ? json(request, {}, 502)
        : json(request, inlineResult);
    })
  );

  await Effect.runPromise(
    Effect.gen(function* explicitRetry() {
      const transport = yield* makeTransport(options);
      const statement = { statement: "insert into t values (1)" };

      const error = yield* Effect.flip(
        transport.execute(statement, { requestId: exampleRequestId })
      );

      assert.equal(error.status, 502);
      assert.equal(error.requestId, exampleRequestId);
      assert.deepEqual(seen, [[exampleRequestId, null]]);

      yield* transport.execute(statement, {
        requestId: exampleRequestId,
        retry: true,
      });
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(seen, [
    [exampleRequestId, null],
    [exampleRequestId, "true"],
  ]);
});

test("rejects an invalid request ID without echoing it or dispatching work", async () => {
  const http = HttpClient.make(() =>
    Effect.die("Invalid request must never reach HTTP")
  );

  const error = await Effect.runPromise(
    Effect.gen(function* rejectedSubmission() {
      const transport = yield* makeTransport(options);

      return yield* Effect.flip(
        transport.execute(
          { statement: "select 1" },
          { requestId: "private-invalid-data", retry: true }
        )
      );
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(error.kind, "protocol");
  assert.equal(error.requestId, undefined);
  assert.doesNotMatch(JSON.stringify(error), /private-invalid-data/u);
});

for (const { code, sqlState } of [
  { code: "000904", sqlState: "42000" },
  { code: "002043", sqlState: "02000" },
]) {
  test(`preserves ${code}/${sqlState} when retry returns a prior failure with HTTP 200`, async () => {
    const http = HttpClient.make((request, url) =>
      Effect.sync(() => {
        assert.equal(request.method, "POST");
        assert.equal(url.searchParams.get("requestId"), exampleRequestId);
        assert.equal(url.searchParams.get("retry"), "true");

        return json(request, {
          code,
          createdOn: 1_767_225_600_000,
          message: "SQL compilation error containing private SQL",
          sqlState,
          statementHandle: "failure-handle",
          statementStatusUrl: `${path}/failure-handle`,
        });
      })
    );

    const errors = await Effect.runPromise(
      Effect.gen(function* replayFailure() {
        const transport = yield* makeTransport(options);
        const statement = { statement: "invalid private SQL" };
        const retry = { requestId: exampleRequestId, retry: true };

        return yield* Effect.all([
          Effect.flip(transport.execute(statement, retry)),
          Effect.flip(transport.submitStatement(statement, retry)),
        ]);
      }).pipe(Effect.provideService(HttpClient.HttpClient, http))
    );

    for (const error of errors) {
      assert.equal(error.kind, "statement");
      assert.equal(error.status, 200);
      assert.equal(error.code, code);
      assert.equal(error.sqlState, sqlState);
      assert.equal(error.queryId, "failure-handle");
      assert.equal(error.requestId, exampleRequestId);
      assert.doesNotMatch(JSON.stringify(error), /private SQL/u);
    }
  });
}

test("keeps normal result validation for warning and truncated retry responses", async () => {
  const http = HttpClient.make((request, url) =>
    Effect.succeed(
      json(
        request,
        url.searchParams.get("requestId") === exampleRequestId
          ? { ...inlineResult, sqlState: "01000" }
          : { ...inlineResult, code: "391908", sqlState: "54000" }
      )
    )
  );

  const outcome = await Effect.runPromise(
    Effect.gen(function* replayResult() {
      const transport = yield* makeTransport(options);
      const statement = { statement: "select 1" };

      const warning = yield* transport.execute(statement, {
        requestId: exampleRequestId,
        retry: true,
      });

      const truncated = yield* Effect.flip(
        transport.execute(statement, {
          requestId: "5dc80aa5-39d8-43bb-b41a-ed3ca3e84000",
          retry: true,
        })
      );

      return { truncated, warning };
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(outcome.warning.rows, [["1"]]);
  assert.equal(outcome.truncated.kind, "protocol");
  assert.match(outcome.truncated.message, /incomplete result metadata/u);
});

test("reads the partition JSON that fetch delivers after decoding gzip", async () => {
  const requests: string[] = [];

  const fetch: typeof globalThis.fetch = (url, init) => {
    requests.push(String(url));

    if (init?.method === "POST") {
      return Promise.resolve(Response.json(success("gzip-handle", "first", 2)));
    }

    const encoded = gzipSync(JSON.stringify({ data: [["second"]] }));

    const decoded = new Blob([encoded])
      .stream()
      .pipeThrough(new DecompressionStream("gzip"));

    // Fetch preserves Content-Encoding even though its body is already decoded.
    return Promise.resolve(
      new Response(decoded, {
        headers: {
          "content-encoding": "gzip",
          "content-type": "application/json",
        },
      })
    );
  };

  const rows = await Effect.runPromise(
    Effect.gen(function* gzipResult() {
      const transport = yield* makeTransport(options);
      const result = yield* transport.execute({ statement: "select 1" });

      return yield* result.fetchPartition(1);
    }).pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    )
  );

  assert.deepEqual(rows, [["second"]]);
  assert.equal(requests.at(-1), `${origin}${path}/gzip-handle?partition=1`);
});

const interruptWhileReadingHandle = async (mode: "owned" | "detached") => {
  const reading = Promise.withResolvers<boolean>();
  const release = Promise.withResolvers<boolean>();
  const requests: string[] = [];

  const stream = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        reading.resolve(true);
        await release.promise;
        controller.enqueue(
          new TextEncoder().encode('{"statementHandle":"accepted-handle"}')
        );
        controller.close();
      },
    },
    { highWaterMark: 0 }
  );

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(`${request.method} ${url.pathname}`);

      if (url.pathname.endsWith("/cancel")) {
        return json(request, {});
      }

      assert.equal(request.method, "POST");

      return HttpClientResponse.fromWeb(
        request,
        new Response(stream, { status: 202 })
      );
    })
  );

  await Effect.runPromise(
    Effect.gen(function* interruptDuringBody() {
      const transport = yield* makeTransport(options);

      const statement = { statement: "select 1" };

      const execution =
        mode === "owned"
          ? transport.execute(statement).pipe(Effect.asVoid)
          : transport.submitStatement(statement).pipe(Effect.asVoid);

      const executing = yield* Effect.forkChild(execution);

      yield* Effect.promise(() => reading.promise);

      const interrupting = yield* Effect.forkChild(Fiber.interrupt(executing), {
        startImmediately: true,
      });

      release.resolve(true);
      yield* Fiber.join(interrupting);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.timeout("2 seconds")
    )
  );

  assert.deepEqual(requests, [
    `POST ${path}`,
    `POST ${path}/accepted-handle/cancel`,
  ]);
};

test("captures an accepted query handle while interruption is pending", () =>
  interruptWhileReadingHandle("owned"));

test("cancels detached work if interrupted before handing off its handle", () =>
  interruptWhileReadingHandle("detached"));

test("submits asynchronously, hands off the handle, and retrieves the result separately", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(`${request.method} ${url.pathname}`);

      if (request.method === "POST") {
        assert.equal(url.searchParams.get("async"), "true");
        assert.equal(url.searchParams.get("requestId"), exampleRequestId);

        return json(request, { statementHandle: "detached" }, 202);
      }

      return json(request, success("detached", "done"));
    })
  );

  const result = await Effect.runPromise(
    Effect.gen(function* handoff() {
      const transport = yield* makeTransport({ ...options, async: false });

      const handle = yield* transport.submitStatement(
        { statement: "select 1" },
        { requestId: exampleRequestId }
      );

      assert.equal(handle, "detached");
      assert.deepEqual(requests, [`POST ${path}`]);

      return yield* transport.getResult(handle);
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.deepEqual(requests, [`POST ${path}`, `GET ${path}/detached`]);
  assert.deepEqual(result.rows, [["done"]]);
});

test("hands off a handle when a detached submission returns an inline result", async () => {
  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      assert.equal(request.method, "POST");

      return json(request, inlineResult);
    })
  );

  const handle = await Effect.runPromise(
    Effect.gen(function* inlineHandoff() {
      const transport = yield* makeTransport(options);

      return yield* transport.submitStatement({ statement: "select 1" });
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  assert.equal(handle, inlineResult.statementHandle);
});

test("interrupting result retrieval leaves a detached statement running", async () => {
  const requests: string[] = [];

  await Effect.runPromise(
    Effect.gen(function* interruptRetrieval() {
      const polling = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* handlePoll() {
          requests.push(`${request.method} ${url.pathname}`);
          assert.equal(request.method, "GET");
          yield* Deferred.succeed(polling, true);

          return yield* Effect.never;
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const reading = yield* Effect.forkChild(transport.getResult("external"));
      yield* Deferred.await(polling);
      yield* Fiber.interrupt(reading);
    }).pipe(Effect.timeout("2 seconds"))
  );

  assert.deepEqual(requests, [`GET ${path}/external`]);
});

test("explicit cancellation reports sanitized failures and rejects invalid handles", async () => {
  const requests: string[] = [];

  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.push(`${request.method} ${url.pathname}`);

      return url.pathname.includes("/missing/")
        ? json(
            request,
            { code: "000709", message: "private SQL", sqlState: "02000" },
            422
          )
        : json(request, {});
    })
  );

  const outcome = await Effect.runPromise(
    Effect.gen(function* explicitCancel() {
      const transport = yield* makeTransport(options);
      const canceled = yield* transport.cancelStatement("valid");

      const invalid = yield* Effect.flip(
        transport.cancelStatement("../private/path")
      );

      const missing = yield* Effect.flip(transport.cancelStatement("missing"));

      return { canceled, invalid, missing };
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );

  const { canceled, invalid, missing } = outcome;
  assert.equal(canceled, undefined);
  assert.equal(invalid.kind, "protocol");
  assert.doesNotMatch(JSON.stringify(invalid), /private/u);
  assert.equal(missing.status, 422);
  assert.equal(missing.code, "000709");
  assert.equal(missing.sqlState, "02000");
  assert.doesNotMatch(JSON.stringify(missing), /private/u);
  assert.deepEqual(requests, [
    `POST ${path}/valid/cancel`,
    `POST ${path}/missing/cancel`,
  ]);
});

test("logs a sanitized warning if Snowflake rejects cancellation", async () => {
  const messages: unknown[] = [];
  const requests: string[] = [];

  const logger = Logger.make((entry) => {
    messages.push({ level: entry.logLevel, message: entry.message });
  });

  await Effect.runPromise(
    Effect.gen(function* failedCancellation() {
      const polling = yield* Deferred.make<boolean>();

      const http = HttpClient.make((request, url) =>
        Effect.gen(function* receive() {
          requests.push(`${request.method} ${url.pathname}`);

          if (url.pathname.endsWith("/cancel")) {
            return json(
              request,
              { message: "private-token and cancel response body" },
              500
            );
          }

          if (request.method === "POST") {
            return json(request, { statementHandle: "cancel-500" }, 202);
          }

          yield* Deferred.succeed(polling, true);

          return yield* Effect.never;
        })
      );

      const transport = yield* makeTransport(options).pipe(
        Effect.provideService(HttpClient.HttpClient, http)
      );

      const running = yield* Effect.forkChild(
        transport.execute({ statement: "select 'private-command'" })
      );

      yield* Deferred.await(polling);
      yield* Fiber.interrupt(running);
    }).pipe(Effect.provide(Logger.layer([logger])), Effect.timeout("2 seconds"))
  );

  assert.deepEqual(requests, [
    `POST ${path}`,
    `GET ${path}/cancel-500`,
    `POST ${path}/cancel-500/cancel`,
  ]);
  assert.deepEqual(messages, [
    {
      level: "Warn",
      message: [
        "Snowflake statement cancellation failed",
        { queryId: "cancel-500", reason: "http", status: 500 },
      ],
    },
  ]);
});
