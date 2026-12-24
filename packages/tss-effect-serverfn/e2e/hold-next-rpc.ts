import { expect } from "@playwright/test";
import type { JSHandle, Page, Request, Route } from "@playwright/test";
import { Deferred, Effect, Exit, FiberSet, Latch, Scope } from "effect";

import { tryNative, nativeFailure } from "../test/native-failure.ts";

/** Pause at the browser transport, before the server has responded. */
export const holdRpcRoute = Effect.fnUntraced(function* holdRpcRoute(
  page: Pick<Page, "route">
) {
  const gate = yield* Latch.make();
  const intercepted = yield* Deferred.make<Request>();
  // Drain the handlers before closing their FiberSet, even in a parallel parent scope.
  const owner = yield* Scope.fork(yield* Scope.Scope);
  const handlers = yield* Scope.provide(FiberSet.make(), owner);
  const run = yield* FiberSet.runtimePromise(handlers)();

  const hold = async (route: Route) => {
    await run(
      Effect.gen(function* intercept() {
        yield* Deferred.succeed(intercepted, route.request());
        yield* gate.await;
        yield* tryNative(async () => {
          await route.continue();
        }).pipe(Effect.mapError(nativeFailure));
      })
    );
  };

  yield* Effect.acquireRelease(
    tryNative(async () => await page.route("**/_serverFn/**", hold)).pipe(
      Effect.mapError(nativeFailure)
    ),
    (registration) =>
      // Removing the last registration lets Playwright resume outstanding routes itself.
      gate.open.pipe(
        Effect.andThen(FiberSet.awaitEmpty(handlers)),
        Effect.ensuring(
          tryNative(async () => {
            await registration.dispose();
          }).pipe(Effect.mapError(nativeFailure), Effect.orDie)
        )
      )
  ).pipe(Scope.provide(owner));

  return { intercepted: Deferred.await(intercepted) };
});

export const disposeHandle = (handle: JSHandle) =>
  tryNative(async () => {
    await handle.dispose();
  }).pipe(Effect.mapError(nativeFailure), Effect.orDie);

const acquireRpcProbe = (page: Page, id: number, gate: Latch.Latch) =>
  Effect.acquireRelease(
    tryNative(
      async () =>
        await page.evaluateHandle((probeId) => {
          const router = window.__TSR_ROUTER__;

          if (!router) {
            throw new Error("Expected the hydrated Start router");
          }

          let navigate: typeof router.navigate;
          let reading: Promise<unknown> | undefined;
          let binding: Promise<void> | undefined;
          let signal: AbortSignal | null | undefined;
          let phase: "armed" | "intercepted" | "closed" = "armed";
          const cleanups = new DisposableStack();

          // Overlapping probes share the retired predecessors for this chain of wrappers.
          const chain = Symbol.for("tss-effect-serverfn.e2e.holdNextRpc.chain");

          const hasChain = <F extends object>(
            hook: F
          ): hook is F & { [chain]: WeakMap<F, F> } =>
            Object.hasOwn(hook, chain);

          const install = <K extends PropertyKey, T extends Record<K, object>>(
            target: T,
            key: K,
            hook: T[K]
          ) => {
            const previous = target[key];

            const retired = hasChain(previous)
              ? previous[chain]
              : new WeakMap<T[K], T[K]>();

            Object.defineProperty(hook, chain, { value: retired });

            const restore = () => {
              retired.set(hook, previous);

              if (target[key] === hook) {
                let live = previous;

                for (
                  let next = retired.get(live);
                  next;
                  next = retired.get(live)
                ) {
                  live = next;
                }

                target[key] = live;
              }
            };

            cleanups.defer(restore);
            target[key] = hook;

            return restore;
          };

          const state = {
            aborted: () => signal?.aborted,
            // The host owns the restore handle before this changes any browser hooks.
            attach() {
              if (phase === "closed") {
                throw new Error("Cannot install hooks on a closed RPC probe");
              }

              const fetch = window.fetch.bind(window);
              const { invalidate, navigate: previousNavigate } = router;
              navigate = previousNavigate;

              install(router, "navigate", async (...args) => {
                if (phase !== "closed") {
                  state.navigations += 1;
                }

                await previousNavigate(...args);
              });

              install(router, "invalidate", async (...args) => {
                if (phase !== "closed") {
                  state.invalidations += 1;
                }

                await invalidate(...args);
              });

              const restoreFetch = install(
                window,
                "fetch",
                async (input, init) => {
                  const { url } = new Request(input);

                  if (phase !== "armed" || !url.includes("/_serverFn/")) {
                    return await fetch(input, init);
                  }

                  phase = "intercepted";
                  restoreFetch();
                  const response = await fetch(input, init);

                  if (!response.ok) {
                    throw new Error(`Unexpected RPC status ${response.status}`);
                  }

                  const read = response.json.bind(response);

                  // Deliver the actual Start payload, even after the waiting caller disconnects.
                  const deliver = async () => {
                    const result: unknown = await read();
                    signal = init?.signal;

                    if (phase !== "closed") {
                      binding = window.__waitForRpcRelease(probeId);
                      await binding;
                    }

                    state.delivered = true;

                    return result;
                  };

                  response.json = async () => {
                    if (phase === "closed" || reading !== undefined) {
                      const value: unknown = await read();

                      return value;
                    }

                    reading = deliver();

                    return await reading;
                  };

                  return response;
                }
              );
            },
            delivered: false,
            // Body errors belong to the JSON caller; a failed probe binding also fails teardown.
            async drain() {
              await Promise.allSettled([reading]);
              await binding;
            },
            invalidations: 0,
            navigate: async (to: string) => {
              await navigate({ to });
            },
            navigations: 0,
            restore() {
              phase = "closed";
              cleanups.dispose();
            },
          };

          return state;
        }, id)
    ).pipe(Effect.mapError(nativeFailure)),
    (handle) =>
      tryNative(async () => {
        await handle.evaluate((state) => {
          state.restore();
        });
      }).pipe(
        Effect.mapError(nativeFailure),
        Effect.orDie,
        Effect.ensuring(gate.open),
        // The browser may still be reading the body or waiting for the binding acknowledgement.
        Effect.ensuring(
          tryNative(async () => {
            await handle.evaluate(async (state) => {
              await state.drain();
            });
          }).pipe(Effect.mapError(nativeFailure), Effect.orDie)
        ),
        Effect.ensuring(disposeHandle(handle))
      )
  ).pipe(
    Effect.tap((handle) =>
      tryNative(async () => {
        await page.evaluate((state) => {
          state.attach();
        }, handle);
      }).pipe(Effect.mapError(nativeFailure))
    )
  );

export const bindRpcProbes = Effect.fnUntraced(function* bindRpcProbes(
  page: Page
) {
  const gates = new Map<number, Latch.Latch>();
  const bindingScope = yield* Scope.Scope;
  const runWait = yield* FiberSet.makeRuntimePromise();
  let nextId = 0;

  // One binding per page; a read reaching it after its probe closed is already released.
  yield* Effect.acquireRelease(
    tryNative(
      async () =>
        await page.exposeFunction("__waitForRpcRelease", async (id: number) => {
          const gate = gates.get(id);

          if (gate) {
            await runWait(gate.await);
          }
        })
    ).pipe(Effect.mapError(nativeFailure)),
    (binding) =>
      tryNative(async () => {
        await binding.dispose();
      }).pipe(Effect.mapError(nativeFailure), Effect.orDie)
  );

  return {
    holdNextRpc: Effect.gen(function* holdNextRpc() {
      // Timed-out tests can still own probes when Playwright tears down the binding fixture.
      const owner = yield* Effect.acquireRelease(
        Scope.fork(bindingScope),
        Scope.close
      );

      const gate = yield* Latch.make();
      const id = nextId;
      nextId += 1;
      yield* Effect.acquireRelease(
        Effect.sync(() => gates.set(id, gate)),
        () =>
          gate.open.pipe(Effect.andThen(Effect.sync(() => gates.delete(id))))
      ).pipe(Scope.provide(owner));

      const probe = yield* Scope.provide(
        acquireRpcProbe(page, id, gate),
        owner
      ).pipe(
        Effect.onError((cause) => Scope.close(owner, Exit.failCause(cause)))
      );

      const aborted = async () =>
        await probe.evaluate((state) => state.aborted());

      const delivered = async () =>
        await probe.evaluate((state) => state.delivered);

      return {
        expectDelivered: (options?: { timeout: number }) =>
          tryNative(async () => {
            await expect.poll(delivered, options).toBe(true);
          }).pipe(Effect.mapError(nativeFailure)),
        expectNotAborted: (options?: { timeout: number }) =>
          tryNative(async () => {
            await expect.poll(aborted, options).toBe(false);
          }).pipe(Effect.mapError(nativeFailure)),
        handle: probe,
        navigateProbe: (to: string) =>
          tryNative(async () => {
            await probe.evaluate(async (state, path) => {
              await state.navigate(path);
            }, to);
          }).pipe(Effect.mapError(nativeFailure)),
        readAborted: tryNative(aborted).pipe(Effect.mapError(nativeFailure)),
        readDelivered: tryNative(delivered).pipe(
          Effect.mapError(nativeFailure)
        ),
        readInvalidations: tryNative(
          async () => await probe.evaluate((state) => state.invalidations)
        ).pipe(Effect.mapError(nativeFailure)),
        readNavigations: tryNative(
          async () => await probe.evaluate((state) => state.navigations)
        ).pipe(Effect.mapError(nativeFailure)),
        release: gate.open,
      };
    }),
  };
});
