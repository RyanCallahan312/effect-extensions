import * as NodeHttpClient from "@effect/platform-node/NodeHttpClient";
import { expect, it } from "@effect/vitest";
import { Effect, Schema } from "effect";
import { HttpClient } from "effect/http";
import { preview } from "vite";
import type { Plugin } from "vite";

import { effectServerFns } from "../src/vite.ts";
import { tryNative } from "./native-failure.ts";
import { closeViteServer } from "./start-fixture.ts";

const observeHeaders: Plugin = {
  name: "test-preview-headers",
  configurePreviewServer({ middlewares }) {
    middlewares.use((request, response, next) => {
      response.setHeader(
        "x-at-compression",
        request.headers["accept-encoding"] ?? "absent"
      );
      next();
    });

    return () => {
      middlewares.use((request, response) => {
        response.setHeader(
          "x-at-start",
          request.headers["accept-encoding"] ?? "absent"
        );
        response.end("ok");
      });
    };
  },
};

it.live(
  "bypasses preview compression only for RPCs and restores each original header before Start",
  () =>
    Effect.gen(function* previewHeaders() {
      const server = yield* Effect.acquireRelease(
        tryNative(
          async () =>
            await preview({
              appType: "custom",
              configFile: false,
              plugins: [effectServerFns(), observeHeaders],
              preview: { host: "127.0.0.1", port: 0 },
            })
        ),
        closeViteServer
      );

      const { port } = yield* Schema.decodeUnknownEffect(
        Schema.Struct({ port: Schema.Int })
      )(server.httpServer.address());

      const client = HttpClient.withScope(yield* HttpClient.HttpClient);

      const cases = [
        { rpc: "true", encoding: "gzip", during: "identity" },
        { rpc: "true", encoding: "br, gzip", during: "identity" },
        { rpc: "true", encoding: undefined, during: "absent" },
        { rpc: "false", encoding: "gzip", during: "gzip" },
        { rpc: undefined, encoding: "br", during: "br" },
      ];

      yield* Effect.forEach(
        cases,
        ({ rpc, encoding, during }) =>
          Effect.gen(function* request() {
            const response = yield* client.get(
              `http://127.0.0.1:${port}/probe`,
              {
                headers: {
                  "accept-encoding": encoding,
                  "x-tsr-serverfn": rpc,
                },
              }
            );

            expect(yield* response.text).toBe("ok");
            expect(response.headers["x-at-compression"]).toBe(during);
            expect(response.headers["x-at-start"]).toBe(encoding ?? "absent");
          }),
        { concurrency: cases.length, discard: true }
      );
    }).pipe(Effect.provide(NodeHttpClient.layerNodeHttp))
);
