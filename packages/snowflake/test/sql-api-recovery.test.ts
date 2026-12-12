import assert from "node:assert/strict";
import { test } from "node:test";

import { Duration, Effect, Fiber, Redacted } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { TestClock } from "effect/testing";

import { layer, SnowflakeClient } from "../src/client.ts";
import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { readRetryAfter } from "../src/internal/retry-after.ts";
import { createClient, SnowflakeError } from "../src/js.ts";
import { makeTransport } from "../src/transport.ts";

const submission = { requestId: "ea7b46ed-bdc1-8c32-d593-764fcad64e83" };
const config = { account: "fixture", token: "fixture" };

const options = {
  token: Redacted.make("fixture"),
  url: "https://fixture.snowflakecomputing.com",
};

const receipt = { statementHandle: "ours" };
const pending = () => Response.json(receipt, { status: 202 });

const result = {
  ...receipt,
  data: [["row"]],
  resultSetMetaData: { rowType: [{ name: "NAME", type: "TEXT" }] },
};

const write = "UPDATE T SET VALUE = 1";
const path = "/api/v2/statements";
const post = `POST ${path}`;
const get = `GET ${path}/ours`;
const cancel = `POST ${path}/ours/cancel`;

const fixture = (...responses: Response[]) => {
  const requests: string[] = [];

  const client = createClient({
    ...config,
    fetch: (input, init) => {
      const url = new URL(String(input));
      requests.push(
        `${init?.method} ${url.pathname}${url.searchParams.has("partition") ? url.search : ""}`
      );
      const response = responses.shift();
      assert.ok(response);

      return Promise.resolve(response);
    },
    pollInterval: 0,
  });

  return { client, requests };
};

for (const status of [202, 408, 422, 429, 502]) {
  test(`a conflicting ${status} poll never attributes another statement's failure to the owned write`, async (t) => {
    const { client, requests } = fixture(
      pending(),
      Response.json(
        {
          code: status === 429 ? "333334" : "000904",
          sqlState: "42000",
          statementHandle: "another",
        },
        { status }
      ),
      Response.json({})
    );

    t.after(client.close);

    await assert.rejects(client.query(write, [], { submission }), (error) => {
      assert.deepEqual(getSnowflakeDiagnostics(error), {
        ...receipt,
        ...submission,
        kind: "protocol",
        operation: "poll",
        outcome: "execution-unknown",
        queryId: receipt.statementHandle,
        queryOutcomeUnknown: true,
      });

      return true;
    });
    assert.deepEqual(requests, [post, get, cancel]);
  });
}

test("only an established poll may receive an empty pending body", async (t) => {
  const { client, requests } = fixture(
    pending(),
    new Response(null, { status: 202 }),
    Response.json(result)
  );

  t.after(client.close);
  assert.deepEqual(await client.query(write), [{ NAME: "row" }]);
  assert.deepEqual(requests, [post, get, get]);

  const initial = fixture(new Response(null, { status: 202 }));
  t.after(initial.client.close);
  await assert.rejects(
    initial.client.query(write),
    (failure) =>
      getSnowflakeDiagnostics(failure)?.outcome === "acknowledgement-unknown"
  );
  assert.deepEqual(initial.requests, [post]);
});

test("malformed nonempty status or uncorrelated rejection cannot end an owned statement", async (t) => {
  const { client, requests } = fixture(
    pending(),
    Response.json(null, { status: 202 }),
    Response.json({}),
    pending(),
    Response.json({}, { status: 202 }),
    Response.json({}),
    pending(),
    Response.json({ code: "000904" }, { status: 422 }),
    Response.json({})
  );

  t.after(client.close);

  const reject = () =>
    assert.rejects(
      client.query(write),
      (failure) =>
        getSnowflakeDiagnostics(failure)?.outcome === "execution-unknown"
    );

  await reject();
  await reject();
  await reject();
  assert.deepEqual(requests, [
    post,
    get,
    cancel,
    post,
    get,
    cancel,
    post,
    get,
    cancel,
  ]);
});

test("an unreadable inline result preserves any valid receipt, including on async handoff and batch submission", async (t) => {
  const bad = { ...receipt, data: [] };

  const { client, requests } = fixture(
    Response.json(bad),
    Response.json(bad),
    Response.json({
      ...receipt,
      statementHandles: ["begin", "begin", "commit"],
    }),
    Response.json({}),
    new Response(null)
  );

  t.after(client.close);

  const hasReceipt = (error: Error) => {
    assert.deepEqual(getSnowflakeDiagnostics(error), {
      ...receipt,
      ...submission,
      kind: "protocol",
      operation: "submit",
      outcome: "failed",
      queryId: receipt.statementHandle,
    });

    return true;
  };

  await assert.rejects(client.query(write, [], { submission }), hasReceipt);
  await assert.rejects(
    client.submitStatement(write, [], { submission }),
    hasReceipt
  );
  await assert.rejects(
    client.transactionBatch([write], { submission }),
    hasReceipt
  );

  const missing = (error: Error) => {
    assert.deepEqual(getSnowflakeDiagnostics(error), {
      ...submission,
      acknowledgementUnknown: true,
      kind: "protocol",
      operation: "submit",
      outcome: "acknowledgement-unknown",
    });

    return true;
  };

  await assert.rejects(client.query(write, [], { submission }), missing);
  await assert.rejects(client.query(write, [], { submission }), missing);
  assert.deepEqual(requests, [post, post, post, post, post]);
});

test("partition and detached read errors identify retrieval without rejecting the original statement", async (t) => {
  const { client, requests } = fixture(
    Response.json({
      ...result,
      resultSetMetaData: {
        ...result.resultSetMetaData,
        partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
      },
    }),
    Response.json({}, { status: 403 }),
    Response.json({}, { status: 404 })
  );

  t.after(client.close);
  await assert.rejects(client.query(write, [], { submission }), (failure) => {
    assert.ok(failure instanceof SnowflakeError);
    assert.equal(failure.partitionIndex, 1);
    assert.deepEqual(getSnowflakeDiagnostics(failure), {
      ...submission,
      ...receipt,
      kind: "http",
      operation: "partition",
      outcome: "failed",
      partitionIndex: 1,
      queryId: receipt.statementHandle,
      status: 403,
    });

    return true;
  });
  await assert.rejects(
    client.getResult("ours"),
    (failure) => getSnowflakeDiagnostics(failure)?.outcome === "failed"
  );
  assert.deepEqual(requests, [post, `${get}?partition=1`, get]);
});

const reset = () =>
  new Response(
    new ReadableStream<Uint8Array>({
      pull(controller) {
        controller.error(new Error("private reset detail"));
      },
    })
  );

test("response-stream resets retry only GET requests and preserve POST uncertainty", async () => {
  const responses = [
    pending(),
    reset(),
    Response.json({
      ...result,
      resultSetMetaData: {
        ...result.resultSetMetaData,
        partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
      },
    }),
    reset(),
    Response.json([["tail"]]),
    reset(),
  ];

  const methods: string[] = [];

  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      methods.push(request.method);
      const response = responses.shift();
      assert.ok(response);

      return HttpClientResponse.fromWeb(request, response);
    })
  );

  await Effect.runPromise(
    Effect.gen(function* retryReads() {
      const transport = yield* makeTransport(options);
      const statement = { statement: write };

      const run = yield* transport.execute(statement).pipe(
        Effect.flatMap((rows) => rows.fetchPartition(1)),
        Effect.forkChild
      );

      yield* TestClock.adjust("5 seconds");
      assert.deepEqual(yield* Fiber.join(run), [["tail"]]);

      const error = yield* Effect.flip(
        transport.execute(statement, submission)
      );

      assert.equal(error.kind, "transport");
      assert.equal(error.acknowledgementUnknown, true);
      assert.equal(error.requestId, submission.requestId);
      assert.doesNotMatch(JSON.stringify(error), /private/u);
    }).pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(TestClock.layer())
    )
  );
  assert.deepEqual(methods, ["POST", "GET", "GET", "GET", "GET", "POST"]);
});

test("rejects unsafe delay values and negative polling intervals without changing long finite delays", async () => {
  const http = HttpClient.make(() => Effect.die("Unexpected HTTP request"));
  await Effect.runPromise(
    Effect.gen(function* invalidRetryAfter() {
      for (const header of [
        "9".repeat(400),
        String(Number.MAX_SAFE_INTEGER),
        "2 days",
        "Jan 3 2032",
        "1.5",
        "-5",
      ]) {
        assert.equal(yield* readRetryAfter(header), undefined);
      }

      assert.deepEqual(yield* readRetryAfter("2592000"), Duration.days(30));

      for (const pollInterval of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
        const error = yield* Effect.flip(
          makeTransport({ ...options, pollInterval })
        );

        assert.equal(error.kind, "configuration");
      }
    }).pipe(Effect.provideService(HttpClient.HttpClient, http))
  );
});

const invalidConfiguration = (error: Error) => {
  assert.deepEqual(getSnowflakeDiagnostics(error), {
    kind: "configuration",
    operation: "configure",
    outcome: "failed",
  });
  assert.doesNotMatch(JSON.stringify(error), /private/u);

  return true;
};

test("JS and Effect snapshot SQL parameters and normalize configuration failures", async (t) => {
  const parameters = { TIMEZONE: "UTC" };

  const client = createClient({
    ...config,
    fetch: (_input, init) => {
      assert.deepEqual(JSON.parse(String(init?.body)).parameters, {
        TIMEZONE: "UTC",
      });

      return Promise.resolve(Response.json(result));
    },
    parameters,
  });

  t.after(client.close);
  parameters.TIMEZONE = "US/Central";
  await client.query(write);
  Object.assign(parameters, {
    MULTI_STATEMENT_COUNT: "0",
    binary_output_format: "BASE64",
  });
  await client.query(write);

  const bad = {
    get TIMEZONE(): never {
      throw new Error("private option");
    },
  };

  assert.throws(
    () => createClient({ ...config, parameters: bad }),
    invalidConfiguration
  );
  const invalidClient = createClient({ ...config, account: "!" });
  t.after(invalidClient.close);
  await assert.rejects(invalidClient.query(write), invalidConfiguration);

  const error = await Effect.runPromise(
    SnowflakeClient.pipe(
      Effect.provide(
        layer({ ...config, parameters: bad, token: options.token })
      ),
      Effect.flip
    )
  );

  invalidConfiguration(error);
});

const invalid = (error: Error) => {
  assert.ok(error instanceof SnowflakeError);
  assert.equal(getSnowflakeDiagnostics(error)?.kind, "configuration");
  assert.doesNotMatch(JSON.stringify(error), /private/u);

  return true;
};

test("invalid JavaScript binds and transaction batches fail before acquiring a credential", async (t) => {
  let credentials = 0;

  const client = createClient({
    account: config.account,
    fetch: () => assert.fail("Unexpected HTTP request"),
    token: () => {
      credentials += 1;

      return Promise.resolve(config.token);
    },
  });

  t.after(client.close);

  const sparse = ["valid"];
  sparse.length = 2;
  await Promise.all([
    // @ts-expect-error JavaScript permits passing a non-array.
    assert.rejects(client.query(write, {}), invalid),
    // @ts-expect-error A string is iterable, but is not an array.
    assert.rejects(client.submitStatement(write, "private"), invalid),
    assert.rejects(client.queryValues(write, sparse), invalid),
    // @ts-expect-error JavaScript permits passing a non-array.
    assert.rejects(client.transactionBatch("private"), invalid),
    // @ts-expect-error JavaScript permits a malformed array.
    assert.rejects(client.transactionBatch([null]), invalid),
    assert.rejects(client.transactionBatch(sparse), invalid),
    assert.rejects(client.transactionBatch(["", write]), invalid),
  ]);
  assert.equal(credentials, 0);
});
