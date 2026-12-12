import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect, Fiber, Layer, Option, Redacted, Stream, Tracer } from "effect";
import { FetchHttpClient, HttpClient, HttpClientResponse } from "effect/http";

import { layerWithHttpClient } from "../src/session-pool.ts";
import { ConnectorSession } from "../src/session.ts";

const queryId = "4455d28f-390c-471a-b472-b28da75a4096";

test("a connector stream span remains open during download and closes on early termination", async () => {
  const spans: Tracer.NativeSpan[] = [];
  const requests: string[] = [];

  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  await Effect.runPromise(
    Effect.gen(function* traceEarlyTake() {
      const downloadStarted = Promise.withResolvers<boolean>();
      const releaseDownload = Promise.withResolvers<Response>();

      // Signed chunk requests use the separate Fetch service without session headers.
      const fetch: typeof globalThis.fetch = (input) => {
        const { pathname } = new URL(String(input));
        requests.push(pathname);
        assert.equal(pathname, "/first");
        downloadStarted.resolve(true);

        return releaseDownload.promise;
      };

      const http = HttpClient.make((request, url) =>
        Effect.sync(() => {
          requests.push(url.pathname);

          switch (url.pathname) {
            case "/session/v1/login-request": {
              return HttpClientResponse.fromWeb(
                request,
                Response.json({
                  data: { token: "private-session" },
                  success: true,
                })
              );
            }

            case "/session": {
              return HttpClientResponse.fromWeb(
                request,
                Response.json({ success: true })
              );
            }

            case "/queries/v1/query-request": {
              return HttpClientResponse.fromWeb(
                request,
                Response.json({
                  data: {
                    chunks: [
                      {
                        rowCount: 1,
                        url: "https://storage.invalid/first?signature=private-signature",
                      },
                      {
                        rowCount: 1,
                        url: "https://storage.invalid/unread?signature=private-signature",
                      },
                    ],
                    queryId,
                    queryResultFormat: "json",
                    rowset: [["1"]],
                    rowtype: [{ name: "ID", scale: 0, type: "fixed" }],
                    statementTypeId: 4096,
                    total: 3,
                  },
                  success: true,
                })
              );
            }

            default: {
              return assert.fail("Unexpected connector request");
            }
          }
        })
      );

      const pool = layerWithHttpClient({
        account: "fixture",
        token: Redacted.make("private-credential"),
        username: "fixture",
      }).pipe(Layer.provide(Layer.succeed(HttpClient.HttpClient, http)));

      yield* ConnectorSession.use((session) =>
        Effect.gen(function* consume() {
          const source = session.streamValues("SELECT ? /* private SQL */", [
            "private-bind",
          ]);

          assert.deepEqual(requests, []);
          assert.equal(
            spans.some(
              ({ name }) => name === "Snowflake.Connector.streamValues"
            ),
            false
          );

          const consuming = yield* source.pipe(
            Stream.take(2),
            Stream.runCollect,
            Effect.forkChild
          );

          yield* Effect.raceFirst(
            Effect.promise(() => downloadStarted.promise),
            Fiber.join(consuming).pipe(
              Effect.andThen(
                Effect.die("Stream ended before its first download")
              )
            )
          );

          const streamSpan = spans.find(
            ({ name }) => name === "Snowflake.Connector.streamValues"
          );

          assert.ok(streamSpan);
          assert.equal("endTime" in streamSpan.status, false);
          assert.equal(
            streamSpan.attributes.get("snowflake.query_id"),
            queryId
          );

          releaseDownload.resolve(new Response('["2"]'));
          assert.deepEqual(yield* Fiber.join(consuming), [[1n], [2n]]);

          assert.ok("endTime" in streamSpan.status);
          assert.ok(streamSpan.status.endTime >= streamSpan.status.startTime);

          const query = spans.find(
            ({ name }) => name === "Snowflake.Connector.query"
          );

          const submit = spans.find(
            ({ name }) => name === "Snowflake.Connector.statement.query"
          );

          const download = spans.find(
            ({ name }) => name === "Snowflake.result.download"
          );

          assert.ok(query && submit && download);
          assert.equal(
            Option.getOrUndefined(query.parent)?.spanId,
            streamSpan.spanId
          );
          assert.equal(
            Option.getOrUndefined(submit.parent)?.spanId,
            query.spanId
          );
          assert.equal(
            Option.getOrUndefined(download.parent)?.spanId,
            streamSpan.spanId
          );
          assert.equal(download.attributes.get("snowflake.query_id"), queryId);
          assert.doesNotMatch(
            JSON.stringify(spans.map(({ attributes }) => [...attributes])),
            /private|https:\/\//iu
          );
        })
      ).pipe(
        Effect.provide(pool),
        Effect.provideService(FetchHttpClient.Fetch, fetch)
      );
    }).pipe(Effect.withTracer(tracer))
  );

  assert.deepEqual(requests, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/first",
    "/session",
  ]);
});
