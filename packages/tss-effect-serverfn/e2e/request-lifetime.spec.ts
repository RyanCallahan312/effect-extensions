import { createServer } from "node:http";
import type { ServerResponse } from "node:http";
import { mock } from "node:test";

import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import type { JSHandle, Page } from "@playwright/test";
import { Cause, Deferred, Effect, Exit, Fiber, Latch, Scope } from "effect";
import { HttpServer } from "effect/http";

import {
  click,
  expect,
  expectAbsent,
  expectEnabled,
  expectNoText,
  expectStatus,
  expectUrl,
  fill,
  goto,
  test,
} from "./fixtures.ts";
import { bindRpcProbes, disposeHandle, holdRpcRoute } from "./hold-next-rpc.ts";

const waitForCondition = (page: Page, predicate: () => boolean) =>
  Effect.acquireRelease(
    Effect.tryPromise(() => page.waitForFunction(predicate)).pipe(
      Effect.mapError((failure) => failure.cause)
    ),
    disposeHandle
  ).pipe(Effect.asVoid, Effect.scoped);

const navigate = (page: Page, to: string) =>
  Effect.tryPromise(() =>
    page.evaluate((path) => window.__TSR_ROUTER__?.navigate({ to: path }), to)
  ).pipe(Effect.mapError((failure) => failure.cause));

const expectRejectedEvaluationDisposesHandle = Effect.fnUntraced(
  function* expectRejectedEvaluationDisposesHandle(
    page: Page,
    scope: Scope.Closeable,
    handle: JSHandle,
    evaluate: Effect.Effect<unknown, unknown>
  ) {
    const rejection = new Error("handle evaluation failed");
    mock.method(handle, "evaluate", () => Promise.reject(rejection), {
      times: 1,
    });
    const failure = yield* evaluate.pipe(Scope.use(scope), Effect.flip);
    expect(failure).toBe(rejection);

    expect(page.isClosed()).toBe(false);
    expect(yield* Effect.flip(evaluate)).toMatchObject({
      message:
        "jsHandle.evaluate: Target page, context or browser has been closed",
    });
  }
);

test("unmount interrupts the pending RPC before its late success can update the route", ({
  holdNextRpc,
  page,
  run,
}, testInfo) =>
  run(
    Effect.gen(function* scenario() {
      const rename = testInfo.project.name.startsWith("services-");
      yield* goto(page, "/");

      const submit = page.getByRole("button", {
        exact: true,
        name: rename ? "Save note" : "Greet",
      });

      yield* expectEnabled(submit);

      if (!rename) {
        yield* fill(page.getByLabel("Name", { exact: true }), "Departed");
      }

      const status = page.getByRole("status", { name: "Request status" });

      yield* Effect.gen(function* pendingRequest() {
        const {
          expectDelivered,
          expectNotAborted,
          navigateProbe,
          readAborted,
          readDelivered,
          readInvalidations,
          release,
        } = yield* holdNextRpc;

        yield* click(submit);
        yield* expectStatus(status, "Running…");
        yield* expectNotAborted();
        yield* navigateProbe("/about");
        yield* expectAbsent(status);
        expect(yield* readAborted).toBe(true);
        yield* navigateProbe("/");
        yield* expectStatus(status, "Ready");
        expect(yield* readDelivered).toBe(false);
        yield* release;
        yield* expectDelivered();
        expect(yield* readInvalidations).toBe(0);
        yield* expectStatus(status, "Ready");
        yield* expectAbsent(page.getByLabel("Response payload"));

        if (!rename) {
          yield* expectNoText(page.getByLabel("Greeting result"), "Departed");
        }

        yield* click(submit);
        yield* expectStatus(status, "Success");
        expect(yield* readInvalidations).toBe(rename ? 1 : 0);
      }).pipe(Effect.scoped);
    })
  ));

test("probe teardown delivers the held response after its caller aborts", ({
  page,
  run,
}, testInfo) =>
  run(
    Effect.gen(function* teardownAfterAbort() {
      yield* goto(page, "/");

      const submit = page.getByRole("button", {
        exact: true,
        name: testInfo.project.name.startsWith("services-")
          ? "Save note"
          : "Greet",
      });

      yield* expectEnabled(submit);
      const scope = yield* Scope.fork(yield* Scope.Scope);
      const holdNextRpc = yield* Scope.provide(bindRpcProbes(page), scope);
      const probe = yield* holdNextRpc;

      // Keep a read-only witness past disposal of the probe's own handle.
      const witnessScope = yield* Scope.fork(yield* Scope.Scope);

      const witness = yield* Effect.acquireRelease(
        Effect.tryPromise(() =>
          probe.handle.evaluateHandle((state) => () => state.delivered)
        ).pipe(Effect.mapError((failure) => failure.cause)),
        disposeHandle
      ).pipe(Scope.provide(witnessScope));

      const readWitness = Effect.tryPromise(() =>
        witness.evaluate((read) => read())
      ).pipe(Effect.mapError((failure) => failure.cause));

      yield* click(submit);
      yield* probe.expectNotAborted();
      yield* probe.navigateProbe("/about");
      expect(yield* probe.readAborted).toBe(true);
      expect(yield* probe.readDelivered).toBe(false);
      yield* Scope.close(scope, Exit.void);
      expect(yield* readWitness).toBe(true);

      yield* expectRejectedEvaluationDisposesHandle(
        page,
        witnessScope,
        witness,
        readWitness
      );
    }).pipe(Effect.scoped)
  ));

const installProbeFailure = (
  handle: JSHandle<{
    drain: () => Promise<void> | undefined;
  }>,
  phase: "navigate" | "fetch" | "drain"
) =>
  Effect.tryPromise(() =>
    handle.evaluate((state, failAt) => {
      const failure = new Error(`intentional probe ${failAt} failure`);

      if (failAt === "drain") {
        state.drain = () => Promise.reject(failure);

        return;
      }

      const router = window.__TSR_ROUTER__;

      if (!router) {
        throw new Error("Expected the hydrated Start router");
      }

      const installed = failAt === "navigate" ? router.navigate : window.fetch;
      Object.defineProperty(failAt === "navigate" ? router : window, failAt, {
        configurable: true,
        get: () => installed,
        set() {
          throw failure;
        },
      });
    }, phase)
  ).pipe(Effect.mapError((failure) => failure.cause));

for (const valid of [true, false]) {
  test(`closing a probe drains an active JSON body read before handle disposal (${valid ? "valid" : "invalid"} JSON)`, ({
    page,
    run,
  }) =>
    run(
      Effect.gen(function* heldBody() {
        yield* goto(page, "/about");
        yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));
        const body = yield* Deferred.make<ServerResponse>();

        const http = createServer((_request, response) => {
          response.writeHead(200, {
            "Access-Control-Allow-Origin": "*",
            "Content-Type": "application/json",
          });
          response.write('{"held":');
          Deferred.doneUnsafe(body, Effect.succeed(response));
        });

        const server = yield* NodeHttpServer.make(() => http, {
          host: "127.0.0.1",
          port: 0,
        });

        let bindings = 0;
        const expose = page.exposeFunction.bind(page);
        mock.method(
          page,
          "exposeFunction",
          (name: string, wait: (id: number) => Promise<void>) =>
            expose(name, (id: number) => {
              bindings += 1;

              return wait(id);
            }),
          { times: 1 }
        );
        const hold = yield* bindRpcProbes(page);
        const scope = yield* Scope.fork(yield* Scope.Scope);
        const probe = yield* Scope.provide(hold, scope);
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => http.closeAllConnections())
        );
        const url = `${HttpServer.formatAddress(server.address)}/_serverFn/held`;

        const reader = yield* Effect.acquireRelease(
          Effect.tryPromise(() =>
            probe.handle.evaluateHandle(async (state, target) => {
              const response = await fetch(target);
              let settled = false;

              const outcome = async () => {
                const [read] = await Promise.allSettled([response.json()]);

                return read.status === "fulfilled"
                  ? read.value
                  : read.reason.name;
              };

              const readFirst = async () => {
                const value = await outcome();
                settled = true;

                return value;
              };

              const result = readFirst();

              // A rejected second read must not displace the first one in the probe's scope.
              const duplicate = await outcome();
              const draining = Promise.withResolvers<boolean>();
              const { drain } = state;
              let drained = false;
              state.drain = async () => {
                draining.resolve(true);
                await drain();
                drained = true;
              };

              return {
                bodyUsed: response.bodyUsed,
                drained: () => drained,
                draining: draining.promise,
                duplicate,
                result,
                settled: () => settled,
              };
            }, url)
          ),
          disposeHandle
        );

        const response = yield* Deferred.await(body);
        const events: string[] = [];
        const dispose = probe.handle.dispose.bind(probe.handle);
        mock.method(
          probe.handle,
          "dispose",
          () =>
            run(
              Effect.gen(function* atDisposal() {
                const settled = yield* Effect.promise(() =>
                  reader.evaluate((read) => read.settled())
                );

                events.push(
                  settled
                    ? "dispose after settlement"
                    : "dispose before settlement"
                );
                yield* Effect.promise(dispose);
              })
            ),
          { times: 1 }
        );
        expect(
          yield* Effect.promise(() =>
            reader.evaluate((read) => [
              read.bodyUsed,
              read.duplicate,
              read.settled(),
            ])
          )
        ).toEqual([true, "TypeError", false]);
        expect(bindings).toBe(0);
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        yield* Effect.gen(function* whileHeld() {
          yield* Effect.promise(() => reader.evaluate((read) => read.draining));
          expect(
            yield* Effect.promise(() =>
              reader.evaluate((read) => read.drained())
            )
          ).toBe(false);
          expect(closing.pollUnsafe()).toBeUndefined();
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              events.push("release body");
              response.end(valid ? "true}" : "invalid}");
            })
          )
        );

        yield* Fiber.join(closing);
        expect(
          yield* Effect.promise(() => reader.evaluate((read) => read.result))
        ).toEqual(valid ? { held: true } : "SyntaxError");
        expect(events).toEqual(["release body", "dispose after settlement"]);
        expect(bindings).toBe(0);
      }).pipe(Effect.scoped)
    ));
}

test("failed navigate restoration waits for the held response before disposing its handle", ({
  page,
  run,
}, testInfo) =>
  run(
    Effect.gen(function* heldAcknowledgement() {
      yield* goto(page, "/");

      const submit = page.getByRole("button", {
        exact: true,
        name: testInfo.project.name.startsWith("services-")
          ? "Save note"
          : "Greet",
      });

      yield* expectEnabled(submit);

      const gateOpened = yield* Latch.make();
      const acknowledge = yield* Latch.make();
      const expose = page.exposeFunction.bind(page);
      // Keep Chromium waiting after the real probe gate has opened.
      mock.method(
        page,
        "exposeFunction",
        (name: string, wait: (id: number) => Promise<void>) =>
          expose(name, (id: number) =>
            run(
              Effect.promise(() => wait(id)).pipe(
                Effect.andThen(gateOpened.open),
                Effect.andThen(acknowledge.await)
              )
            )
          ),
        { times: 1 }
      );

      const scope = yield* Scope.fork(yield* Scope.Scope);
      const hold = yield* bindRpcProbes(page);
      const probe = yield* Scope.provide(hold, scope);
      yield* Effect.addFinalizer(() => acknowledge.open);
      yield* click(submit);
      yield* probe.expectNotAborted();
      yield* installProbeFailure(probe.handle, "navigate");
      const dispose = probe.handle.dispose.bind(probe.handle);
      let deliveredAtDisposal: boolean | undefined;

      const disposal = mock.method(
        probe.handle,
        "dispose",
        () =>
          run(
            Effect.gen(function* observeDisposal() {
              deliveredAtDisposal = yield* probe.readDelivered;
              yield* Effect.promise(dispose);
            })
          ),
        { times: 1 }
      );

      const evaluate = mock.method(probe.handle, "evaluate");
      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
      yield* Effect.gen(function* beforeAcknowledgement() {
        yield* gateOpened.await;
        // Wait for the closer's next action: drain the browser read or dispose too early.
        yield* Effect.promise(() =>
          expect
            .poll(
              () =>
                evaluate.mock.callCount() >= 2 || disposal.mock.callCount() > 0
            )
            .toBe(true)
        );
        expect(disposal.mock.callCount()).toBe(0);
        expect(closing.pollUnsafe()).toBeUndefined();
        expect(yield* probe.readDelivered).toBe(false);
      }).pipe(Effect.ensuring(acknowledge.open));

      const exit = yield* Fiber.await(closing);
      const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
      expect(reasons).toHaveLength(1);
      const error = reasons.find(Cause.isDieReason)?.defect;
      expect(error).toMatchObject({
        message: expect.stringContaining("intentional probe navigate failure"),
      });
      yield* Effect.promise(() =>
        expect(evaluate.mock.calls[0]?.result).rejects.toBe(error)
      );
      expect(deliveredAtDisposal).toBe(true);
      expect(yield* Effect.flip(probe.readDelivered)).toMatchObject({
        message:
          "jsHandle.evaluate: Target page, context or browser has been closed",
      });
    }).pipe(Effect.scoped)
  ));

test("failed invalidate installation restores navigate before returning the error", ({
  holdNextRpc,
  page,
  run,
}) =>
  run(
    Effect.gen(function* partialProbe() {
      yield* goto(page, "/about");
      yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));

      const witness = yield* Effect.acquireRelease(
        Effect.tryPromise(() =>
          page.evaluateHandle(() => {
            const router = window.__TSR_ROUTER__;

            const descriptor =
              router && Object.getOwnPropertyDescriptor(router, "invalidate");

            if (!router || !descriptor) {
              throw new Error("Expected router.invalidate");
            }

            const { invalidate, navigate: original } = router;
            let replaced = false;

            const rejectInvalidate = () => {
              replaced = router.navigate !== original;
              Object.defineProperty(router, "invalidate", descriptor);
              throw new RangeError(
                "intentional invalidate installation failure"
              );
            };

            Object.defineProperty(router, "invalidate", {
              configurable: true,
              get: () => invalidate,
              set: rejectInvalidate,
            });

            return () => ({ replaced, restored: router.navigate === original });
          })
        ),
        disposeHandle
      );

      const attach = mock.method(page, "evaluate", { times: 1 });
      const failure = yield* Effect.flip(holdNextRpc);
      yield* Effect.promise(() =>
        expect(attach.mock.calls[0]?.result).rejects.toBe(failure)
      );
      expect(failure).toMatchObject({
        message: expect.stringContaining(
          "intentional invalidate installation failure"
        ),
        stack: expect.stringContaining("rejectInvalidate"),
      });
      expect(
        yield* Effect.tryPromise(() => witness.evaluate((read) => read()))
      ).toEqual({
        replaced: true,
        restored: true,
      });
    }).pipe(Effect.scoped)
  ));

test("rejected restore hook setup preserves the error and disposes the probe handle", ({
  holdNextRpc,
  page,
  run,
}) =>
  run(
    Effect.gen(function* rejectedSetup() {
      yield* goto(page, "/about");
      yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));
      const scope = yield* Scope.fork(yield* Scope.Scope);
      const { handle } = yield* Scope.provide(holdNextRpc, scope);

      yield* expectRejectedEvaluationDisposesHandle(
        page,
        scope,
        handle,
        installProbeFailure(handle, "navigate")
      );
    }).pipe(Effect.scoped)
  ));

for (const phase of ["navigate", "fetch", "drain"] as const) {
  test(`probe teardown after a ${phase} failure restores other hooks, disposes the handle and preserves the error`, ({
    holdNextRpc,
    page,
    run,
  }) =>
    run(
      Effect.gen(function* failedFinalization() {
        yield* goto(page, "/about");
        yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));

        const originals = yield* Effect.acquireRelease(
          Effect.tryPromise(() =>
            page.evaluateHandle(() => {
              const router = window.__TSR_ROUTER__;

              if (!router) {
                throw new Error("Expected the hydrated Start router");
              }

              const { fetch } = window;
              const { invalidate, navigate: originalNavigate } = router;

              return () => ({
                fetch: window.fetch === fetch,
                invalidate: router.invalidate === invalidate,
                navigate: router.navigate === originalNavigate,
              });
            })
          ),
          disposeHandle
        );

        const restored = Effect.tryPromise(() =>
          originals.evaluate((read) => read())
        );

        const scope = yield* Scope.fork(yield* Scope.Scope);

        const { handle, readDelivered } = yield* Scope.provide(
          holdNextRpc,
          scope
        );

        expect(yield* restored).toEqual({
          fetch: false,
          invalidate: false,
          navigate: false,
        });
        yield* installProbeFailure(handle, phase);
        const evaluate = mock.method(handle, "evaluate");
        const exit = yield* Effect.exit(Scope.close(scope, Exit.void));

        const rejected = evaluate.mock.calls[phase === "drain" ? 1 : 0]?.result;

        evaluate.mock.restore();

        if (!(rejected instanceof Promise)) {
          return yield* Effect.die(`Probe ${phase} did not run`);
        }

        const { cause: nativeError } = yield* Effect.flip(
          Effect.tryPromise(() => rejected)
        );

        expect(nativeError).toBeInstanceOf(Error);
        expect(nativeError).toMatchObject({
          message: expect.stringContaining(
            `intentional probe ${phase} failure`
          ),
        });
        const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
        expect(reasons).toHaveLength(1);
        expect(reasons.find(Cause.isDieReason)?.defect).toBe(nativeError);

        expect(page.isClosed()).toBe(false);
        expect(yield* Effect.flip(readDelivered)).toMatchObject({
          message:
            "jsHandle.evaluate: Target page, context or browser has been closed",
        });
        expect(yield* restored).toEqual({
          fetch: phase !== "fetch",
          invalidate: true,
          navigate: phase !== "navigate",
        });
      }).pipe(Effect.scoped)
    ));
}

test("probe disposal after successful restoration preserves the rejected error as the sole defect", ({
  holdNextRpc,
  page,
  run,
}) =>
  run(
    Effect.gen(function* failedDisposal() {
      yield* goto(page, "/about");
      yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));

      const fetchScope = yield* Scope.fork(yield* Scope.Scope);

      const originalFetch = yield* Effect.acquireRelease(
        Effect.tryPromise(() => page.evaluateHandle(() => window.fetch)).pipe(
          Effect.mapError((failure) => failure.cause)
        ),
        disposeHandle
      ).pipe(Scope.provide(fetchScope));

      const fetchIsRestored = Effect.tryPromise(() =>
        originalFetch.evaluate((original) => window.fetch === original)
      ).pipe(Effect.mapError((failure) => failure.cause));

      const rejection = new Error("intentional probe disposal failure");

      const scope = yield* Scope.fork(yield* Scope.Scope);
      const { handle } = yield* Scope.provide(holdNextRpc, scope);
      expect(yield* fetchIsRestored).toBe(false);

      mock.method(
        handle,
        "dispose",
        () =>
          run(
            Effect.gen(function* rejectDisposal() {
              expect(yield* fetchIsRestored).toBe(true);

              return yield* Effect.fail(rejection);
            })
          ),
        { times: 1 }
      );

      const exit = yield* Effect.exit(Scope.close(scope, Exit.void)).pipe(
        Effect.ensuring(disposeHandle(handle))
      );

      const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
      expect(reasons).toHaveLength(1);
      expect(reasons.find(Cause.isDieReason)?.defect).toBe(rejection);

      yield* expectRejectedEvaluationDisposesHandle(
        page,
        fetchScope,
        originalFetch,
        fetchIsRestored
      );
    }).pipe(Effect.scoped)
  ));

test("reads and navigation on a disposed probe fail with the Playwright handle error", ({
  holdNextRpc,
  page,
  run,
}) =>
  run(
    Effect.gen(function* disposedProbe() {
      yield* goto(page, "/about");
      yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));

      const disposed = yield* holdNextRpc.pipe(Effect.scoped);

      const failures = [
        yield* Effect.flip(disposed.readAborted),
        yield* Effect.flip(disposed.readDelivered),
        yield* Effect.flip(disposed.readInvalidations),
        yield* Effect.flip(disposed.readNavigations),
        yield* Effect.flip(disposed.navigateProbe("/")),
      ];

      expect(page.isClosed()).toBe(false);

      for (const failure of failures) {
        expect(failure).toBeInstanceOf(Error);
        expect(failure).toMatchObject({
          message:
            "jsHandle.evaluate: Target page, context or browser has been closed",
        });
      }
    })
  ));

test("a successful condition wait disposes its handle even when the next step fails", ({
  page,
  run,
}) =>
  run(
    Effect.gen(function* failedAfterWait() {
      const acquisition = page.waitForFunction(() => true);
      mock.method(page, "waitForFunction", () => acquisition, { times: 1 });
      const nextFailure = new Error("failed after the condition was met");

      const failure = yield* waitForCondition(page, () => true).pipe(
        Effect.andThen(Effect.fail(nextFailure)),
        Effect.flip
      );

      expect(failure).toBe(nextFailure);

      const handle = yield* Effect.tryPromise(() => acquisition).pipe(
        Effect.mapError((error) => error.cause)
      );

      expect(page.isClosed()).toBe(false);
      yield* Effect.tryPromise(() =>
        expect(handle.evaluate(() => true)).rejects.toThrow(
          "jsHandle.evaluate: Target page, context or browser has been closed"
        )
      ).pipe(Effect.mapError((error) => error.cause));
    })
  ));

test("superseding navigation aborts the home loader RPC", ({ page, run }) =>
  run(
    Effect.gen(function* scenario() {
      yield* goto(page, "/about");
      yield* waitForCondition(page, () => Boolean(window.__TSR_ROUTER__));

      yield* Effect.gen(function* supersedeLoader() {
        const intercepted = yield* holdRpcRoute(page);

        const pending = yield* Effect.forkScoped(navigate(page, "/"));

        const request = yield* intercepted;
        expect(request.failure()).toBeNull();

        yield* navigate(page, "/about");
        yield* Effect.tryPromise(() =>
          expect
            .poll(() => request.failure()?.errorText)
            .toBe("net::ERR_ABORTED")
        ).pipe(Effect.mapError((failure) => failure.cause));
        yield* Fiber.join(pending);
        yield* expectUrl(page, /\/about$/u);
        yield* expectAbsent(page.getByLabel("Request status"));
      }).pipe(Effect.scoped);
    })
  ));
