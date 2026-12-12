import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { promisify } from "node:util";
import { gzipSync } from "node:zlib";

import { Effect, Predicate, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";

// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- This fixture exercises the raw transport against local HTTP.
import { makeTransport } from "../dist/transport.js";

const origin = "https://loopback.example.invalid";
const endpoint = "/api/v2/statements";
const queryId = "019d6ed0-0502-3101-0000-096d00421082";
const statementPath = `${endpoint}/${queryId}`;

test(
  "polls and reads a real gzip-encoded HTTP result partition",
  { timeout: 10_000 },
  async (context) => {
    const requests = [];
    let polls = 0;

    const server = createServer((request, response) => {
      const url = new URL(request.url ?? "/", origin);
      const path = `${url.pathname}${url.search}`;
      requests.push(
        request.method === "POST" ? `POST ${url.pathname}` : `GET ${path}`
      );
      response.setHeader("content-type", "application/json");

      if (request.method === "POST" && url.pathname === endpoint) {
        assert.equal(url.searchParams.get("async"), "false");
        assert.match(
          url.searchParams.get("requestId") ?? "",
          /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/u
        );
        assert.equal(url.searchParams.get("retry"), null);
        request.resume();
        response.writeHead(202);
        response.end(
          JSON.stringify({
            statementHandle: queryId,
            statementStatusUrl: statementPath,
          })
        );

        return;
      }

      if (request.method === "GET" && path === statementPath) {
        polls += 1;

        if (polls === 1) {
          response.writeHead(202);
          response.end(JSON.stringify({ statementHandle: queryId }));

          return;
        }

        response.end(
          JSON.stringify({
            data: [["first"]],
            resultSetMetaData: {
              numRows: 2,
              partitionInfo: [{ rowCount: 1 }, { rowCount: 1 }],
              rowType: [{ name: "VALUE", type: "text" }],
            },
            statementHandle: queryId,
          })
        );

        return;
      }

      if (request.method === "GET" && path === `${statementPath}?partition=1`) {
        response.setHeader("content-encoding", "gzip");
        response.end(gzipSync(JSON.stringify({ data: [["second"]] })));

        return;
      }

      response.writeHead(404);
      response.end(JSON.stringify({ code: "000709" }));
    });

    const listening = once(server, "listening");
    server.listen(0, "127.0.0.1");
    await listening;
    const closeServer = promisify(server.close.bind(server));
    context.after(async () => {
      const closed = closeServer();
      server.closeAllConnections();
      await closed;
    });

    const address = server.address();
    assert.ok(address && !Predicate.isString(address));
    const loopback = `http://127.0.0.1:${address.port}`;

    const hostFetch = (input, options) => {
      const source = new URL(input);
      assert.equal(source.origin, origin);

      return fetch(
        new URL(`${source.pathname}${source.search}`, loopback),
        options
      );
    };

    await Effect.runPromise(
      Effect.gen(function* query() {
        const transport = yield* makeTransport({
          pollInterval: 0,
          token: Redacted.make("loopback-placeholder"),
          url: origin,
        });

        const result = yield* transport.execute({
          statement: "select 'first'",
        });

        assert.deepEqual(result.rows, [["first"]]);
        assert.equal(result.partitionCount, 2);
        assert.deepEqual(yield* result.fetchPartition(1), [["second"]]);
      }).pipe(
        Effect.provide(FetchHttpClient.layer),
        Effect.provideService(FetchHttpClient.Fetch, hostFetch)
      ),
      { signal: context.signal }
    );

    assert.deepEqual(requests, [
      `POST ${endpoint}`,
      `GET ${statementPath}`,
      `GET ${statementPath}`,
      `GET ${statementPath}?partition=1`,
    ]);
  }
);
