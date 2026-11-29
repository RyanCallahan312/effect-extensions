import path from "node:path";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { describe, expect, it, vi } from "@effect/vitest";
import { effectServerFns } from "@rc312/tss-effect-serverfn/vite";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  FiberSet,
  FileSystem,
  Latch,
  Stream,
} from "effect";

import {
  acquireFixtureServer,
  buildStartFixture,
  copyStartFixture,
  importFixtureModule,
  packageRoot,
  readJavaScriptChunks,
} from "./start-fixture.ts";
import type { FixtureServerModule } from "./start-fixture.ts";
import {
  invokeClientRpc,
  invokeTransformedClientServerFn,
} from "./transport-fixture.ts";
import type { TransportFetch } from "./transport-fixture.ts";

const responseText = ({ body }: Response) =>
  body === null
    ? Effect.succeed("")
    : Stream.fromReadableStream({
        evaluate: () => body,
        onError: (cause) => new Cause.UnknownError(cause),
      }).pipe(Stream.decodeText(), Stream.mkString);

const loadFixtureServer = (directory: string) =>
  acquireFixtureServer(importFixtureModule(path.join(directory, "server.js")));

const fixtureFetch = Effect.fnUntraced(function* fixtureFetch(
  fetch: FixtureServerModule["default"]["fetch"]
) {
  const statuses: number[] = [];
  const run = yield* FiberSet.makeRuntimePromise();
  // Scope closure aborts requests before joining the fetches still unwinding inside Start.
  const closing = yield* Effect.abortSignal;

  const request = (url: URL, init: RequestInit, signal: AbortSignal) =>
    run(
      Effect.tryPromise(() =>
        fetch(
          new Request(url, {
            ...init,
            signal: AbortSignal.any([signal, closing]),
          })
        )
      ).pipe(
        Effect.tap((response) =>
          Effect.sync(() => statuses.push(response.status))
        ),
        Effect.mapError((failure) => failure.cause)
      ),
      { uninterruptible: true }
    );

  const readPage = Effect.fnUntraced(function* readPage(route: string) {
    const signal = yield* Effect.abortSignal;

    const page = yield* Effect.tryPromise(() =>
      request(new URL(route, "http://localhost"), {}, signal)
    );

    return yield* responseText(page);
  }, Effect.scoped);

  const transport =
    (signal: AbortSignal, target: string): TransportFetch =>
    (input, init) => {
      const headers = new Headers(init?.headers);
      headers.set("sec-fetch-site", "same-origin");
      headers.set("origin", "http://localhost");
      const url = new URL(target, "http://localhost");
      url.search = new URL(
        input instanceof Request ? input.url : String(input),
        "http://localhost"
      ).search;

      return request(url, { ...init, headers }, signal);
    };

  return { readPage, statuses, transport };
});

const endpoint = (html: string, name: string) => {
  const target = new RegExp(`id="${name}" href="(?<endpoint>[^"]+)"`, "u").exec(
    html
  )?.groups?.endpoint;

  return target
    ? Effect.succeed(target)
    : Effect.die(new Error(`Missing ${name} endpoint: ${html}`));
};

describe("generated Start HTTP handler", () => {
  it.effect(
    "joins the generated handler and disposes its runtime before removing the fixture",
    () =>
      Effect.gen(function* interruptTransport() {
        const fs = yield* FileSystem.FileSystem;

        const finalizing = yield* Deferred.make<{
          root: string;
          signal: AbortSignal;
        }>();

        const release = yield* Latch.make();
        const directoryAtRelease = yield* Deferred.make<boolean, Error>();

        const beforeRemoval = yield* Deferred.make<
          {
            directoryPresent: boolean;
            responses: readonly number[];
            runtimeEvents: readonly string[];
          },
          Error
        >();

        let runtimeEvents: string[] = [];

        const report = yield* Effect.acquireRelease(
          Effect.sync(() =>
            vi.spyOn(console, "error").mockImplementation(() => {})
          ),
          (spy) => Effect.sync(() => spy.mockRestore())
        );

        const owner = yield* Effect.gen(function* generatedRequest() {
          const root = yield* copyStartFixture("held-fetch-");
          let responses: readonly number[] = [];
          yield* Effect.addFinalizer(() =>
            Deferred.complete(
              beforeRemoval,
              fs.exists(root).pipe(
                Effect.map((directoryPresent) => ({
                  directoryPresent,
                  responses: [...responses],
                  runtimeEvents: [...runtimeEvents],
                }))
              )
            )
          );
          yield* buildStartFixture({
            configFile: false,
            logLevel: "silent",
            plugins: [effectServerFns(), tanstackStart()],
            root,
          });

          const app = yield* loadFixtureServer(path.join(root, "dist/server"));
          ({ runtimeEvents } = app);

          const { readPage, statuses, transport } = yield* fixtureFetch(
            (request) =>
              app.default.fetch(request, {
                context: {
                  afterRename: Effect.gen(function* heldFinalizer() {
                    yield* Deferred.succeed(finalizing, {
                      root,
                      signal: request.signal,
                    });
                    yield* release.await;
                    yield* Deferred.complete(
                      directoryAtRelease,
                      fs.exists(root)
                    );
                  }).pipe(
                    Effect.ensuring(
                      Effect.sync(() => runtimeEvents.push("handler finalized"))
                    )
                  ),
                },
              })
          );

          responses = statuses;

          const target = yield* endpoint(yield* readPage("/"), "endpoint");

          return yield* Effect.tryPromise((signal) =>
            invokeClientRpc(
              "fixture",
              { id: "1", title: "held cleanup" },
              transport(signal, target)
            )
          );
        }).pipe(Effect.scoped, Effect.forkChild);

        const { root, signal } = yield* Effect.gen(function* whileHeld() {
          const pending = yield* Effect.raceFirst(
            Deferred.await(finalizing),
            Fiber.join(owner).pipe(
              Effect.andThen(
                Effect.die(
                  new Error("RPC returned without entering its finalizer")
                )
              )
            )
          );

          const stopping = yield* Effect.forkChild(Fiber.interrupt(owner), {
            startImmediately: true,
          });

          if (yield* Deferred.isDone(beforeRemoval)) {
            yield* Fiber.join(stopping);
          }

          expect(pending.signal.aborted).toBe(true);
          expect(runtimeEvents).toEqual(["layer acquired"]);
          expect(stopping.pollUnsafe()).toBeUndefined();

          return pending;
        }).pipe(Effect.ensuring(release.open));

        expect(yield* Deferred.await(directoryAtRelease)).toBe(true);
        const exit = yield* Fiber.await(owner);
        expect(
          Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
        ).toBe(true);

        const settled = [
          "layer acquired",
          "handler finalized",
          "layer released",
        ];

        expect(yield* Deferred.await(beforeRemoval)).toEqual({
          directoryPresent: true,
          responses: [200, 500],
          runtimeEvents: settled,
        });
        expect(runtimeEvents).toEqual(settled);
        expect(yield* fs.exists(root)).toBe(false);
        expect(report.mock.calls).toEqual([[signal.reason]]);
      }).pipe(Effect.provide(NodeFileSystem.layer))
  );

  it.effect(
    "joins pending builder configuration before removing the fixture",
    () =>
      Effect.gen(function* interruptBuilder() {
        const fs = yield* FileSystem.FileSystem;
        const entered = yield* Deferred.make<string>();
        const release = yield* Latch.make();
        const cleaning = yield* Latch.make();
        const rootAtHookReturn = yield* Deferred.make<boolean>();
        const buildApp = vi.fn(() => Effect.runPromise(Effect.void));

        const owner = yield* Effect.gen(function* fixture() {
          const root = yield* copyStartFixture("held-builder-");
          yield* Effect.addFinalizer(() => cleaning.open);
          yield* buildStartFixture({
            builder: { buildApp },
            configFile: false,
            logLevel: "silent",
            plugins: [
              {
                config: () =>
                  Effect.runPromise(
                    Effect.gen(function* heldConfig() {
                      yield* Deferred.succeed(entered, root);
                      yield* release.await;
                      yield* Deferred.succeed(
                        rootAtHookReturn,
                        yield* fs.exists(root)
                      );
                    })
                  ),
                name: "hold-builder-config",
              },
            ],
            root,
          });
        }).pipe(Effect.scoped, Effect.forkChild);

        const root = yield* Effect.gen(function* whileHeld() {
          const directory = yield* Deferred.await(entered);

          const stopping = yield* Effect.forkChild(Fiber.interrupt(owner), {
            startImmediately: true,
          });

          // If interruption began teardown, let the real directory removal finish before releasing Vite.
          if (cleaning.isOpen()) {
            yield* Fiber.join(stopping);
          }

          return directory;
        }).pipe(Effect.ensuring(release.open));

        expect(yield* Deferred.await(rootAtHookReturn)).toBe(true);
        const exit = yield* Fiber.await(owner);
        expect(
          Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
        ).toBe(true);
        expect(yield* fs.exists(root)).toBe(false);
        expect(buildApp).not.toHaveBeenCalled();
      }).pipe(Effect.provide(NodeFileSystem.layer))
  );

  it.effect.each(["src", "dist"])(
    "executes %s through the real provider and RPC serializer",
    (directory) =>
      Effect.gen(function* generatedStart() {
        const root = yield* copyStartFixture("start-");

        const report = yield* Effect.acquireRelease(
          Effect.sync(() =>
            vi.spyOn(console, "error").mockImplementation(() => {})
          ),
          (spy) => Effect.sync(() => spy.mockRestore())
        );

        const stderr = yield* Effect.acquireRelease(
          Effect.sync(() => vi.spyOn(process.stderr, "write")),
          (spy) => Effect.sync(() => spy.mockRestore())
        );

        yield* buildStartFixture({
          configFile: false,
          logLevel: "silent",
          plugins: [effectServerFns(), tanstackStart()],
          resolve: {
            alias: [
              {
                find: "@rc312/tss-effect-serverfn/compiler-runtime",
                replacement: path.join(
                  packageRoot,
                  directory,
                  `compiler-runtime.${directory === "src" ? "ts" : "js"}`
                ),
              },
              {
                find: "@rc312/tss-effect-serverfn",
                replacement: path.join(
                  packageRoot,
                  directory,
                  `index.${directory === "src" ? "ts" : "js"}`
                ),
              },
            ],
          },
          root,
        });

        const serverDirectory = path.join(root, "dist/server");

        const fs = yield* FileSystem.FileSystem;
        const files = yield* fs.readDirectory(serverDirectory);

        expect(files).toContain("server.js");

        const { default: server } = yield* loadFixtureServer(serverDirectory);

        const { readPage, statuses, transport } = yield* fixtureFetch(
          server.fetch
        );

        const html = yield* readPage("/");

        const reader = yield* Effect.forkScoped(readPage("/stalled"));
        expect(yield* readPage("/stalled?state")).toBe("reading");
        yield* Fiber.interrupt(reader);
        expect(Exit.hasInterrupts(yield* Fiber.await(reader))).toBe(true);
        expect(yield* readPage("/stalled?state")).toBe("cancelled");

        const notes = yield* endpoint(html, "endpoint");

        const call = (id: string, title: string) =>
          Effect.tryPromise((signal) =>
            invokeClientRpc("fixture", { id, title }, transport(signal, notes))
          );

        const get = (name: string, data?: { name: string }) =>
          Effect.flatMap(endpoint(html, name), (target) =>
            Effect.tryPromise((signal) =>
              invokeClientRpc(name, data, transport(signal, target), "GET")
            )
          );

        const rejected = (id: string, title: string) =>
          Effect.tryPromise((signal) =>
            invokeTransformedClientServerFn(
              "fixture",
              { id, title },
              transport(signal, notes)
            )
          ).pipe(
            Effect.flip,
            Effect.map((error) => error.cause)
          );

        expect(yield* call("1", "Renamed")).toEqual({
          result: { id: "1", title: "Renamed" },
        });
        expect(yield* get("quick-start", { name: "Ada" })).toEqual({
          result: { message: "Hello, Ada!" },
        });
        expect(yield* get("native-function")).toEqual({
          result: "native-result",
        });
        expect(yield* get("effect-function")).toEqual({
          result: [
            "environment-server-private-implementation",
            "environment-server-private-implementation",
          ],
        });
        expect(yield* call("", "invalid")).toEqual({
          error: { code: "INVALID_INPUT", message: "Invalid input" },
        });
        expect(statuses.at(-1)).toBe(400);
        expect(yield* call("missing", "Missing")).toEqual({
          error: { code: "MISSING", message: "Not found" },
        });
        expect(yield* call("defect", "Private")).toEqual({
          error: { code: "INTERNAL", message: "Internal error" },
        });
        expect(yield* call("native-invalid", "Private")).toEqual({
          error: { code: "INTERNAL", message: "Internal error" },
        });
        expect(yield* rejected("missing", "Missing")).toEqual({
          code: "MISSING",
          message: "Not found",
        });
        const response = yield* call("response", "raw");
        expect(response).toBeInstanceOf(Response);

        if (!(response instanceof Response)) {
          return yield* Effect.die(new Error("Expected a native Response"));
        }

        expect(response.status).toBe(201);
        expect(yield* responseText(response)).toBe("raw");
        expect(yield* rejected("denied", "denied")).toMatchObject({
          status: 403,
        });
        expect(yield* rejected("redirect", "redirect")).toMatchObject({
          options: { href: "/login" },
        });
        expect(yield* rejected("notFound", "missing")).toMatchObject({
          isNotFound: true,
        });
        expect(report).not.toHaveBeenCalled();

        const testScope = yield* Effect.scope;

        // Closing the request scope aborts fetch; the test scope still observes the response.
        const request = yield* Effect.scoped(
          Effect.gen(function* startWaitingRequest() {
            const signal = yield* Effect.abortSignal;

            const waiting = yield* Effect.tryPromise(() =>
              invokeClientRpc(
                "fixture",
                { id: "wait", title: "wait" },
                transport(signal, notes)
              )
            ).pipe(Effect.forkIn(testScope));

            expect(yield* call("wait-entered", "wait")).toEqual({
              result: "entered",
            });

            return { signal, waiting };
          })
        );

        expect(yield* Fiber.join(request.waiting)).toEqual({
          message: "HTTPError",
          status: 500,
          statusText: "",
          unhandled: true,
        });
        expect(statuses.at(-1)).toBe(500);
        expect(request.signal.aborted).toBe(true);
        expect(yield* call("wait-released", "wait")).toEqual({
          result: "released",
        });

        const client = yield* readJavaScriptChunks(
          path.join(root, "dist/client/assets")
        );

        expect(client).not.toContain("never-send-this");
        expect(client).not.toContain("http-fixture/Notes");
        // Start logs the request abort reason; nothing else should reach stderr.
        expect(report.mock.calls).toEqual([[request.signal.reason]]);
        expect(stderr).not.toHaveBeenCalled();
      }).pipe(Effect.provide(NodeFileSystem.layer)),
    60_000
  );
});
