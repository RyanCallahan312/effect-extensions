import { once } from "node:events";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";

import { describe, it } from "@effect/vitest";
import { Cause, Effect, Layer, Schema } from "effect";
import { expect } from "vitest";

import * as AwsImds from "../src/index.ts";

interface SeenRequest {
  readonly method: string;
  readonly url: string;
  readonly ttl: string | undefined;
  readonly token: string | undefined;
}

const header = (request: IncomingMessage, name: string) => {
  const value = request.headers[name];

  return Array.isArray(value) ? value.join(",") : value;
};

const decodeAddress = Schema.decodeUnknownEffect(
  Schema.Struct({ port: Schema.Int })
);

// A loopback IMDS that issues "loopback-token" and serves `/ok` and `/hang`.
const loopbackImds = Effect.fnUntraced(function* loopbackImds({
  stallBody,
  port = 0,
}: { stallBody?: "PUT" | "GET"; port?: number } = {}) {
  const seen: SeenRequest[] = [];

  const server = createServer(
    (request: IncomingMessage, response: ServerResponse) => {
      seen.push({
        method: request.method ?? "",
        token: header(request, "x-aws-ec2-metadata-token"),
        ttl: header(request, "x-aws-ec2-metadata-token-ttl-seconds"),
        url: request.url ?? "",
      });

      if (request.method === stallBody) {
        response.writeHead(200, { "content-type": "text/plain" });
        response.flushHeaders();

        return;
      }

      if (request.method === "PUT") {
        response.end("loopback-token");

        return;
      }

      if (request.url === "/ok") {
        response.end("served over fetch");

        return;
      }

      if (request.url === "/drop") {
        request.socket.destroy();
      }
    }
  );

  yield* Effect.acquireRelease(
    Effect.tryPromise({
      catch: (cause) => new Cause.UnknownError(cause),
      try: async () => {
        await once(server.listen(port, "127.0.0.1"), "listening");
      },
    }),
    () =>
      Effect.callback((resume) => {
        server.close((error) => {
          resume(error ? Effect.fail(error).pipe(Effect.orDie) : Effect.void);
        });
        server.closeAllConnections();
      })
  );

  const address = yield* decodeAddress(server.address());

  return {
    endpoint: `http://127.0.0.1:${address.port}`,
    port: address.port,
    seen,
  };
});

const fetchLayer = (options: AwsImds.AwsImdsOptions) =>
  AwsImds.layerFetch.pipe(Layer.provide(AwsImds.AwsImdsConfig.layer(options)));

describe("AwsImds over FetchHttpClient", () => {
  it.live(
    "fails fixture acquisition with EADDRINUSE on an occupied loopback port",
    () =>
      Effect.gen(function* occupiedPort() {
        const { port } = yield* loopbackImds();

        const failure = yield* loopbackImds({ port }).pipe(
          Effect.flip,
          Effect.timeout("2 seconds")
        );

        expect(failure).toMatchObject({ cause: { code: "EADDRINUSE", port } });
      })
  );

  it.live("performs the IMDSv2 handshake against a real HTTP server", () =>
    Effect.gen(function* handshake() {
      const imds = yield* loopbackImds();

      const body = yield* AwsImds.get("/ok").pipe(
        Effect.provide(
          fetchLayer({ endpoint: imds.endpoint, tokenTtl: "5 minutes" })
        )
      );

      expect(body).toBe("served over fetch");
      expect(imds.seen).toEqual([
        {
          method: "PUT",
          token: undefined,
          ttl: "300",
          url: "/latest/api/token",
        },
        { method: "GET", token: "loopback-token", ttl: undefined, url: "/ok" },
      ]);
    })
  );

  it.live("fails with a sanitized typed error when a request times out", () =>
    Effect.gen(function* timeout() {
      const imds = yield* loopbackImds();

      const error = yield* AwsImds.get("/hang").pipe(
        Effect.flip,
        Effect.provide(
          fetchLayer({
            attemptTimeout: "50 millis",
            endpoint: imds.endpoint,
            retrySchedule: AwsImds.retryPolicy(0),
          })
        )
      );

      expect(error).toBeInstanceOf(AwsImds.AwsImdsMetadataError);
      expect(error).toMatchObject({ path: "/hang" });
      expect(error).not.toHaveProperty("status");
    })
  );

  it.live("keeps the session token out of transport errors", () =>
    Effect.gen(function* transport() {
      const imds = yield* loopbackImds();

      const error = yield* AwsImds.get("/drop").pipe(
        Effect.flip,
        Effect.provide(
          fetchLayer({
            endpoint: imds.endpoint,
            retrySchedule: AwsImds.retryPolicy(0),
          })
        )
      );

      expect(error).toBeInstanceOf(AwsImds.AwsImdsMetadataError);
      expect(`${JSON.stringify(error)} ${String(error)}`).not.toContain(
        "loopback-token"
      );
    })
  );

  for (const method of ["PUT", "GET"] as const) {
    it.live(`bounds retries when a ${method} body stalls after headers`, () =>
      Effect.gen(function* stalledBody() {
        const imds = yield* loopbackImds({ stallBody: method });

        const error = yield* AwsImds.get("/ok").pipe(
          Effect.flip,
          Effect.provide(
            fetchLayer({
              attemptTimeout: "50 millis",
              endpoint: imds.endpoint,
              retrySchedule: AwsImds.retryPolicy(1),
            })
          ),
          // Also bounds a regression where the attempt timeout is bypassed.
          Effect.timeout("2 seconds")
        );

        expect(error).toBeInstanceOf(
          method === "PUT"
            ? AwsImds.AwsImdsTokenError
            : AwsImds.AwsImdsMetadataError
        );
        expect(error).not.toHaveProperty("status");
        expect(
          imds.seen.filter((request) => request.method === method)
        ).toHaveLength(2);
        expect(
          imds.seen.filter((request) => request.method !== method)
        ).toHaveLength(method === "PUT" ? 0 : 1);
      })
    );
  }
});
