import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
import { mock } from "node:test";

import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  FileSystem,
  Latch,
  Predicate,
  Ref,
  Scope,
} from "effect";
import { FetchHttpClient, HttpClient, HttpServer } from "effect/http";
import * as Path from "effect/Path";
import { createServer, isRunnableDevEnvironment } from "vite";

import { effectServerFns } from "../src/vite.ts";
import { tryNative } from "./native-failure.ts";
import {
  acquireFixtureServer,
  closeViteServer,
  copyStartFixture,
} from "./start-fixture.ts";
import type { FixtureServerModule } from "./start-fixture.ts";
import { invokeClientRpc } from "./transport-fixture.ts";

const readPage = Effect.fnUntraced(function* readPage(url: string) {
  const client = HttpClient.withScope(yield* HttpClient.HttpClient);
  const page = yield* client.get(url);

  return yield* page.text;
}, Effect.scoped);

const reloadDevFixture = Effect.fnUntraced(function* reloadDevFixture(
  root: string
) {
  // Runtime generations outlive the server's active requests, but not the fixture directory.
  const runtimes = yield* Scope.fork(yield* Effect.scope, "sequential");

  const dev = yield* Effect.acquireRelease(
    tryNative(
      async () =>
        await createServer({
          configFile: false,
          logLevel: "silent",
          plugins: [effectServerFns(), tanstackStart()],
          root,
          server: { host: "127.0.0.1", port: 0 },
        })
    ),
    closeViteServer
  );

  const { ssr } = dev.environments;

  if (!isRunnableDevEnvironment(ssr)) {
    assert.fail("Dev server has no SSR runner");
  }

  const currentApp = acquireFixtureServer(
    tryNative(
      async () => await ssr.runner.import<FixtureServerModule>("/src/server.js")
    )
  ).pipe(Scope.provide(runtimes));

  const originalApp = yield* currentApp;
  yield* tryNative(async () => await dev.listen()).pipe(Effect.uninterruptible);
  const address = dev.httpServer?.address();

  if (
    address === undefined ||
    address === null ||
    Predicate.isString(address)
  ) {
    assert.fail("Dev server has no address");
  }

  const origin = `http://127.0.0.1:${address.port}`;

  const html = yield* readPage(origin);

  const { endpoint } =
    /id="endpoint" href="(?<endpoint>[^"]+)"/u.exec(html)?.groups ?? {};

  if (endpoint === undefined) {
    assert.fail(`Missing dev endpoint: ${html}`);
  }

  const call = (id: string) =>
    tryNative(
      async (signal) =>
        await invokeClientRpc(
          "dev-fixture",
          { id, title: "before" },
          async (_url, init) => {
            const headers = new Headers(init?.headers);
            headers.set("origin", origin);
            headers.set("sec-fetch-site", "same-origin");

            return await fetch(new URL(endpoint, origin), {
              ...init,
              headers,
              signal,
            });
          }
        )
    );

  expect(yield* call("1")).toEqual({ result: { id: "1", title: "before" } });
  expect(originalApp.runtimeEvents).toEqual(["layer acquired"]);
  const source = (yield* Path.Path).join(root, "src/notes.functions.js");

  const fs = yield* FileSystem.FileSystem;
  const original = yield* fs.readFileString(source);

  yield* fs.writeFileString(
    source,
    original.replace(
      "notes.rename(data.id, data.title)",
      'notes.rename(data.id, "after")'
    )
  );

  for (const environment of Object.values(dev.environments)) {
    environment.moduleGraph.invalidateAll();
  }

  const reloadedApp = yield* currentApp;

  return { call, originalApp, reloadedApp };
});

it.effect(
  "executes the API through Start's dev provider after invalidation",
  () =>
    Effect.gen(function* devStart() {
      const scope = yield* Scope.fork(yield* Scope.Scope);

      return yield* Effect.gen(function* withDevServer() {
        const root = yield* copyStartFixture("dev-");

        const { call, originalApp, reloadedApp } =
          yield* reloadDevFixture(root);

        expect(yield* call("1")).toEqual({
          result: { id: "1", title: "after" },
        });
        expect(reloadedApp.runtimeEvents).toEqual(["layer acquired"]);

        return [originalApp, reloadedApp];
      }).pipe(Scope.use(scope));
    }).pipe(
      Effect.andThen((apps) =>
        Effect.sync(() => {
          for (const app of apps) {
            expect(app.runtimeEvents).toEqual([
              "layer acquired",
              "layer released",
            ]);
          }
        })
      ),
      Effect.provide([NodeServices.layer, FetchHttpClient.layer])
    ),
  60_000
);

it.effect(
  "cancels an active reloaded RPC before releasing its runtime and directory",
  () =>
    Effect.gen(function* interruptReloadedRequest() {
      const report = yield* Effect.acquireRelease(
        Effect.sync(() => mock.method(console, "error", () => {})),
        (spy) =>
          Effect.sync(() => {
            spy.mock.restore();
          })
      );

      const fs = yield* FileSystem.FileSystem;

      const entered = yield* Deferred.make<{
        root: string;
        title: string;
        signal: AbortSignal;
      }>();

      const release = yield* Latch.make();

      const beforeRemoval = yield* Deferred.make<
        { present: boolean; events: string[] },
        Error
      >();

      let events: string[] = [];

      const owner = yield* Effect.gen(function* serveReloadedRequest() {
        const root = yield* copyStartFixture("dev-held-");
        yield* Effect.addFinalizer(() =>
          Deferred.complete(
            beforeRemoval,
            fs
              .exists(root)
              .pipe(Effect.map((present) => ({ events: [...events], present })))
          )
        );
        const { call, reloadedApp } = yield* reloadDevFixture(root);
        ({ runtimeEvents: events } = reloadedApp);
        yield* Effect.acquireRelease(
          Ref.getAndSet(reloadedApp.finalizeRename, (title, signal) =>
            Effect.gen(function* heldFinalizer() {
              yield* Deferred.succeed(entered, { root, signal, title });
              yield* release.await;
              events.push("handler finalized");
            })
          ),
          (previous) => Ref.set(reloadedApp.finalizeRename, previous)
        );

        return yield* call("held-finalizer");
      }).pipe(Effect.scoped, Effect.forkChild);

      const root = yield* Effect.gen(function* whileHeld() {
        const pending = yield* Effect.raceFirst(
          Deferred.await(entered),
          Fiber.join(owner).pipe(
            Effect.andThen(
              Effect.sync(() =>
                assert.fail(
                  "Reloaded RPC returned without entering its finalizer"
                )
              )
            )
          )
        );

        expect(pending.title).toBe("after");
        expect(pending.signal.aborted).toBe(false);

        const disconnect = yield* Effect.forkChild(
          tryNative(async (signal) => {
            await once(pending.signal, "abort", { signal });
          }),
          { startImmediately: true }
        );

        const stopping = yield* Effect.forkChild(Fiber.interrupt(owner), {
          startImmediately: true,
        });

        yield* Fiber.join(disconnect);
        expect(pending.signal.aborted).toBe(true);
        expect(events).toEqual(["layer acquired"]);
        expect(yield* fs.exists(pending.root)).toBe(true);
        expect(stopping.pollUnsafe()).toBeUndefined();

        return pending.root;
      }).pipe(Effect.ensuring(release.open));

      const exit = yield* Fiber.await(owner);
      expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(
        true
      );
      const settled = ["layer acquired", "handler finalized", "layer released"];
      expect(yield* Deferred.await(beforeRemoval)).toEqual({
        events: settled,
        present: true,
      });
      expect(events).toEqual(settled);
      expect(report.mock.calls.map((entry) => entry.arguments)).toMatchObject([
        [{ name: "AbortError" }],
      ]);
      expect(yield* fs.exists(root)).toBe(false);
    }).pipe(Effect.provide([NodeServices.layer, FetchHttpClient.layer])),
  60_000
);

it.live(
  "interrupting the page read after headers closes the stalled connection",
  () =>
    Effect.gen(function* stalledPage() {
      const headersReceived = yield* Latch.make();
      const disconnected = yield* Latch.make();

      const stalled = createHttpServer((request, response) => {
        request.socket.once("close", () => {
          disconnected.openUnsafe();
        });
        response.write("<html>");
      });

      const server = yield* NodeHttpServer.make(() => stalled, {
        host: "127.0.0.1",
        port: 0,
      });

      // Teardown must also finish when the socket-close assertion fails.
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          stalled.closeAllConnections();
        })
      );

      const reader = yield* readPage(
        HttpServer.formatAddress(server.address)
      ).pipe(
        Effect.updateService(
          HttpClient.HttpClient,
          HttpClient.tap(() => headersReceived.open)
        ),
        Effect.forkScoped
      );

      yield* headersReceived.await;
      expect(disconnected.isOpen()).toBe(false);
      yield* Fiber.interrupt(reader);
      expect(Exit.hasInterrupts(yield* Fiber.await(reader))).toBe(true);
      yield* disconnected.await;
    }).pipe(Effect.timeout("3 seconds"), Effect.provide(FetchHttpClient.layer))
);
