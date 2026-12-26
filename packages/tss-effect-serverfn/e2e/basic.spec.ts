import { mock } from "node:test";

import { expect } from "@playwright/test";
import type { Page, Request, Response } from "@playwright/test";
import { Cause, Deferred, Effect, Exit, Fiber, Latch, Scope } from "effect";

import { tryNative, nativeFailure } from "../test/native-failure.ts";
import { observeStartErrors } from "../test/start-diagnostics.ts";
import {
  browserErrorsFixture,
  click,
  clickForRequest,
  clickForResponse,
  expectEnabled,
  goto,
  closePage,
  expectStatus,
  expectUrl,
  readRenderedJson,
  runFixture,
  test,
  testWithRun,
} from "./fixtures.ts";
import { disposeHandle, holdRpcRoute } from "./hold-next-rpc.ts";

const isRpc = (response: Response) => response.url().includes("/_serverFn/");

test("repeated RPC probe teardown retains no release callbacks on the same document", async ({
  holdNextRpc,
  page,
  run,
}) => {
  await page.goto("/");
  const greet = page.getByRole("button", { exact: true, name: "Greet" });
  await expect(greet).toBeEnabled();

  const documentStart = await page.evaluate(() => performance.timeOrigin);

  // Playwright has no public count for callbacks held until the next document.
  const retainedCallbacks = () => {
    if (
      "_evaluateCallbacks" in page &&
      Array.isArray(page._evaluateCallbacks)
    ) {
      return page._evaluateCallbacks.length;
    }

    throw new Error(
      "Expected Playwright's per-document evaluate callback registry"
    );
  };

  const before = retainedCallbacks();
  await run(
    Effect.gen(function* interceptGreeting() {
      const { expectNotAborted } = yield* holdNextRpc;
      yield* click(greet);
      yield* expectNotAborted();
    }).pipe(
      Effect.scoped,
      Effect.andThen(
        expectStatus(page.getByLabel("Request status"), "Success")
      ),
      Effect.repeat({ times: 2 })
    )
  );

  expect(await page.evaluate(() => performance.timeOrigin)).toBe(documentStart);
  expect(retainedCallbacks()).toBe(before);
});

const acquireOriginalRouterFunctions = (page: Page) =>
  Effect.acquireRelease(
    tryNative(
      async () =>
        await page.evaluateHandle(() => {
          const router = window.__TSR_ROUTER__;

          if (!router) {
            throw new Error("Expected the hydrated Start router");
          }

          const { navigate, invalidate } = router;

          return () => ({
            invalidate: router.invalidate === invalidate,
            navigate: router.navigate === navigate,
          });
        })
    ).pipe(Effect.mapError(nativeFailure)),
    disposeHandle
  );

test("closing the greeting probe leaves an overlapping redirect held until its own release", async ({
  holdNextRpc,
  page,
  run,
}) => {
  await page.goto("/");
  const greet = page.getByRole("button", { exact: true, name: "Greet" });
  await expect(greet).toBeEnabled();

  const disposedHandle = await run(
    Effect.gen(function* overlappingProbes() {
      const originalsScope = yield* Scope.fork(yield* Scope.Scope);

      const originals = yield* acquireOriginalRouterFunctions(page).pipe(
        Scope.provide(originalsScope)
      );

      const probes = yield* Scope.fork(yield* Scope.Scope);
      const greetingScope = yield* Scope.fork(probes);

      const greeting = yield* holdNextRpc.pipe(Scope.provide(greetingScope));

      yield* click(greet);
      yield* greeting.expectNotAborted();

      const redirect = yield* Scope.provide(holdNextRpc, probes);
      yield* click(page.getByRole("button", { name: "Server redirect" }));
      yield* redirect.expectNotAborted();

      yield* Scope.close(greetingScope, Exit.void);
      yield* expectStatus(page.getByLabel("Request status"), "Success");
      expect(yield* redirect.readDelivered).toBe(false);
      yield* expectUrl(page, /\/$/u);
      yield* redirect.release;
      yield* expectUrl(page, /\/about$/u);
      expect(yield* redirect.readNavigations).toBe(1);
      yield* Scope.close(probes, Exit.void);

      const rejection = new Error(
        "intentional originals handle disposal failure"
      );

      mock.method(
        originals,
        "dispose",
        async () => {
          expect(await originals.evaluate((check) => check())).toEqual({
            invalidate: true,
            navigate: true,
          });
          throw rejection;
        },
        { times: 1 }
      );

      const exit = yield* Effect.exit(
        Scope.close(originalsScope, Exit.void)
      ).pipe(Effect.ensuring(disposeHandle(originals)));

      const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
      expect(reasons).toHaveLength(1);
      expect(reasons.find(Cause.isDieReason)?.defect).toBe(rejection);

      return originals;
    }).pipe(Effect.scoped)
  );

  expect(page.isClosed()).toBe(false);
  await expect(disposedHandle.evaluate((check) => check())).rejects.toThrow();
});

const wrapFetch = async (page: Page, owner: string) => {
  await page.evaluate((label) => {
    const fetch = window.fetch.bind(window);
    window.fetch = async (input, init) => {
      const headers = new Headers(init?.headers);
      headers.append("x-fetch-owner", label);

      return await fetch(input, { ...init, headers });
    };
  }, owner);
};

test("closing an intercepted RPC probe preserves a later fetch wrapper", async ({
  holdNextRpc,
  page,
  run,
}) => {
  await page.goto("/");
  const greet = page.getByRole("button", { exact: true, name: "Greet" });
  await expect(greet).toBeEnabled();

  await run(
    Effect.gen(function* interceptGreeting() {
      const { expectNotAborted } = yield* holdNextRpc;
      yield* tryNative(async () => {
        await wrapFetch(page, "before-interception");
        await greet.click();
      }).pipe(Effect.mapError(nativeFailure));
      yield* expectNotAborted();
      yield* tryNative(async () => {
        await wrapFetch(page, "after-interception");
      }).pipe(Effect.mapError(nativeFailure));
    }).pipe(Effect.scoped)
  );

  await expect(page.getByLabel("Request status")).toHaveText("Success");

  const next = await run(clickForResponse(page, isRpc, greet));

  expect(await next.request().headerValue("x-fetch-owner")).toBe(
    "after-interception, before-interception"
  );
});

const installOuterRpcRoute = (page: Page) =>
  Effect.acquireRelease(
    tryNative(
      async () =>
        await page.route("**/_serverFn/**", async (route) => {
          await route.fulfill({
            json: {
              result: {
                count: 2,
                environment: "fixture",
                message: "Outer handler",
              },
            },
          });
        })
    ).pipe(Effect.mapError(nativeFailure)),
    (registration) =>
      tryNative(async () => {
        await registration.dispose();
      }).pipe(Effect.mapError(nativeFailure), Effect.orDie)
  );

test("outer RPC route cleanup succeeds when its page already closed", async ({
  page,
  run,
}) => {
  await run(
    Effect.gen(function* closeBeforeCleanup() {
      yield* installOuterRpcRoute(page);
      yield* closePage(page);
    }).pipe(Effect.scoped)
  );
});

test("outer RPC route cleanup retains a dispose rejection as the original defect", async ({
  page,
  run,
}) => {
  await run(
    Effect.gen(function* rejectedDisposal() {
      const scope = yield* Scope.fork(yield* Scope.Scope);

      const registration = yield* Scope.provide(
        installOuterRpcRoute(page),
        scope
      );

      const failure = new Error("outer route disposal failed");
      const dispose = registration.dispose.bind(registration);
      registration.dispose = async () => {
        await dispose();
        throw failure;
      };

      const exit = yield* Effect.exit(Scope.close(scope, Exit.void));
      const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
      expect(reasons).toHaveLength(1);
      expect(reasons.find(Cause.isDieReason)?.defect).toBe(failure);
    }).pipe(Effect.scoped)
  );
});

for (const rejectFirst of [false, true]) {
  const title = rejectFirst
    ? "held RPC handlers preserve a continuation rejection and drain before disposal"
    : "held RPC handlers drain before a disposal rejection becomes a scope defect";

  test(title, async ({ page, run }) => {
    await page.goto("/");
    const greet = page.getByRole("button", { exact: true, name: "Greet" });
    await expect(greet).toBeEnabled();

    await run(
      Effect.gen(function* drainBeforeDisposal() {
        const bothHeld = yield* Latch.make();
        const firstSettled = yield* Deferred.make<undefined, object>();
        const releaseSecond = yield* Latch.make();
        const secondSettled = yield* Latch.make();

        const continuationFailure = rejectFirst
          ? new Error("first continuation failed")
          : undefined;

        const events: string[] = [];
        let count = 0;
        const disposalFailure = new Error("held route disposal failed");

        const register: Page["route"] = async (url, handler, options) => {
          const registration = await page.route(
            url,
            async (route, request) => {
              count += 1;
              const index = count;
              const resume = route.continue.bind(route);
              route.continue = async () => {
                if (index === 2) {
                  await run(releaseSecond.await);
                }

                // Forward the real request so the injected rejection cannot strand it.
                await resume();
                events.push(`continued ${index}`);

                if (index === 1 && continuationFailure) {
                  throw continuationFailure;
                }
              };

              const handled: unknown = handler(route, request);

              const outcome = tryNative(async () => {
                await handled;
              }).pipe(Effect.mapError(nativeFailure));

              if (index === 2) {
                bothHeld.openUnsafe();

                return await run(
                  outcome.pipe(Effect.andThen(secondSettled.open))
                );
              }

              return await run(
                outcome.pipe(Effect.as(undefined), Deferred.into(firstSettled))
              );
            },
            options
          );

          const dispose = registration.dispose.bind(registration);
          registration.dispose = async () => {
            events.push("dispose");

            await dispose();
          };

          return registration;
        };

        const scope = yield* Scope.fork(yield* Scope.Scope);

        const { intercepted } = yield* Scope.provide(
          holdRpcRoute({ route: register }),
          scope
        );

        yield* click(greet);
        const first = yield* intercepted;

        const second = yield* Effect.forkScoped(
          tryNative(
            async () =>
              await page.evaluate(async (url) => {
                const response = await fetch(url);

                return response.status;
              }, first.url())
          )
        );

        yield* bothHeld.await;

        // Remove the real route, but make Playwright's disposer see a rejected unroute.
        const unroute = page.unroute.bind(page);

        const rejectUnroute = mock.method(
          page,
          "unroute",
          async (...args: Parameters<Page["unroute"]>) => {
            await unroute(...args);
            expect(secondSettled.isOpen()).toBe(true);
            throw disposalFailure;
          },
          { times: 1 }
        );

        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* Effect.gen(function* stillDraining() {
          const firstOutcome = Deferred.await(firstSettled);

          const result = yield* Effect.raceFirst(
            firstOutcome.pipe(
              Effect.match({
                onFailure: (error) => error,
                onSuccess: () => {},
              })
            ),
            Fiber.await(closing)
          );

          expect(result).toBe(continuationFailure);
          expect(events).toEqual(["continued 1"]);
          expect(closing.pollUnsafe()).toBeUndefined();
        }).pipe(Effect.ensuring(releaseSecond.open));

        const exit = yield* Fiber.await(closing);
        expect(events).toEqual(["continued 1", "continued 2", "dispose"]);
        expect(rejectUnroute.mock.callCount()).toBe(1);
        const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
        expect(reasons).toHaveLength(1);
        expect(reasons.find(Cause.isDieReason)?.defect).toBe(disposalFailure);
        expect(yield* Fiber.join(second)).toBe(200);
      }).pipe(Effect.scoped)
    );
  });
}

test("a failed RPC hold leaves an independent route on the same URL pattern active", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const submit = page.getByRole("button", { exact: true, name: "Greet" });
  const greeting = page.getByLabel("Greeting result");
  await expect(submit).toBeEnabled();

  await run(
    Effect.gen(function* routeOwnership() {
      yield* installOuterRpcRoute(page);
      const innerFailure = new Error("intentional inner scope failure");

      const outcome = yield* Effect.gen(function* failWhileHeld() {
        const { intercepted } = yield* holdRpcRoute(page);
        yield* click(submit);
        yield* intercepted;

        return yield* Effect.fail(innerFailure);
      }).pipe(Effect.scoped, Effect.flip);

      expect(outcome).toBe(innerFailure);

      yield* tryNative(async () => {
        await expect(greeting).toContainText("Hello, Ada!");
        await submit.click();
        await expect(greeting).toContainText("Outer handler");
      }).pipe(Effect.mapError(nativeFailure));
    }).pipe(Effect.scoped)
  );
});

const sendBrowserErrors = async (page: Page, label: "first" | "second") => {
  await page.setContent(
    `<script>console.error("hydration ${label}"); throw new Error("${label}")</script>`
  );
};

testWithRun(
  "a rejected run fixture callback interrupts its pending work before rejecting",
  async ({ page, run }) => {
    await run(
      Effect.gen(function* rejectedRunUse() {
        const rejection = new Error("run fixture callback failed");
        const started = yield* Latch.make();
        let interrupted = false;

        const worker = started.open.pipe(
          Effect.andThen(Effect.never),
          Effect.onInterrupt(() =>
            Effect.sync(() => {
              interrupted = true;
            })
          )
        );

        const failure = yield* Effect.flip(
          tryNative(async () => {
            await runFixture({ page }, async (start) => {
              await run(
                Effect.all(
                  [
                    tryNative(async () => await start(worker)),
                    started.await.pipe(Effect.andThen(Effect.fail(rejection))),
                  ],
                  { concurrency: 2, discard: true }
                )
              );
            });
          })
        );

        expect(failure.cause).toBe(rejection);
        expect(interrupted).toBe(true);
      })
    );
  }
);

testWithRun(
  "a rejected browser errors fixture callback removes both browser error listeners",
  async ({ page }) => {
    let captured: string[] = [];
    const rejection = new Error("browser errors fixture callback failed");
    await expect(
      browserErrorsFixture({ page }, async (errors) => {
        captured = errors;
        await sendBrowserErrors(page, "first");
        await expect.poll(() => errors).toEqual(["hydration first", "first"]);
        throw rejection;
      })
    ).rejects.toBe(rejection);

    // A second fixture on the same live page must see new events; the failed one must not.
    await expect(
      browserErrorsFixture({ page }, async (errors) => {
        await sendBrowserErrors(page, "second");
        await expect.poll(() => errors).toEqual(["hydration second", "second"]);
      })
    ).rejects.toThrow("Unhandled browser errors or hydration mismatches");
    expect(captured).toEqual(["hydration first", "first"]);
  }
);

test("mobile presets bring the actual result into view without horizontal overflow", async ({
  page,
}) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto("/");
  await page
    .getByRole("button", { exact: true, name: "Invalid number" })
    .click();
  await expect(page.getByRole("alert")).toHaveText("Invalid input");
  await expect(page.getByLabel("Response payload")).toBeInViewport();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth
    )
  ).toBe(true);
});

test("presets run real requests and show the submitted input and exact outcome", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const status = page.getByRole("status", { name: "Request status" });
  const payload = page.getByLabel("Response payload");
  const input = page.getByLabel("Submitted input");
  const name = page.getByLabel("Name", { exact: true });
  const count = page.getByLabel("Count", { exact: true });

  const valid = page.getByRole("button", {
    exact: true,
    name: "Valid greeting",
  });

  const alert = page.getByRole("alert");
  await expect(status).toHaveText("Ready");
  await expect(payload).toHaveCount(0);
  await page.getByLabel("Composition").selectOption("pipe");
  await valid.click();
  await expect(status).toHaveText("Success");
  expect(await readRenderedJson(input)).toEqual({ count: "41", name: "Ada" });
  expect(await readRenderedJson(payload)).toEqual({
    count: 41,
    environment: "server",
    message: "Hello, Ada!",
  });
  await expect(page.getByText("GET · pipe", { exact: true })).toBeVisible();

  const checkInvalidPreset = async (
    label: string,
    submitted: { count: string; name: string }
  ) => {
    const response = await run(
      clickForResponse(
        page,
        isRpc,
        page.getByRole("button", { exact: true, name: label })
      )
    );

    expect(response.status()).toBe(400);
    await expect(status).toHaveText("Failure");
    await expect(alert).toHaveText("Invalid input");
    await expect(name).toHaveValue(submitted.name);
    await expect(count).toHaveValue(submitted.count);
    expect(await readRenderedJson(input)).toEqual(submitted);
    expect(await readRenderedJson(payload)).toEqual({
      code: "INVALID_INPUT",
      message: "Invalid input",
    });
  };

  await checkInvalidPreset("Invalid number", {
    count: "not-a-number",
    name: "Ada",
  });
  await checkInvalidPreset("Zero count", { count: "0", name: "Ada" });
  await checkInvalidPreset("Empty name", { count: "2", name: "" });

  await name.fill("Unsubmitted edit");
  expect(await readRenderedJson(input)).toEqual({ count: "2", name: "" });
  await valid.click();
  await expect(status).toHaveText("Success");
  await expect(alert).toHaveCount(0);
  await expect(payload).not.toContainText("INVALID_INPUT");
});

test("pending requests hide previous outcomes and disable conflicting controls", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const greet = page.getByRole("button", { exact: true, name: "Greet" });
  const status = page.getByRole("status", { name: "Request status" });
  const alert = page.getByRole("alert");
  await page
    .getByRole("button", { exact: true, name: "Invalid number" })
    .click();
  await expect(alert).toHaveText("Invalid input");

  await run(
    Effect.gen(function* suspendRpc() {
      yield* holdRpcRoute(page);
      yield* tryNative(async () => {
        await page
          .getByRole("button", { exact: true, name: "Valid greeting" })
          .click();
        await expect(status).toHaveText("Running…");
        await expect(greet).toBeDisabled();
        await expect(
          page.getByRole("button", { exact: true, name: "Empty name" })
        ).toBeDisabled();
        await expect(page.getByLabel("Composition")).toBeDisabled();
        await expect(alert).toHaveCount(0);
        await expect(page.getByLabel("Response payload")).toHaveCount(0);
      }).pipe(Effect.mapError(nativeFailure));
    }).pipe(Effect.scoped)
  );

  await expect(status).toHaveText("Success");
  await expect(greet).toBeEnabled();
});

for (const style of ["pipe", "flow", "fn", "do"]) {
  test(`${style} composes decoded input and recovers after a piped Schema rejection`, async ({
    page,
    run,
  }) => {
    await page.goto("/");
    const submit = page.getByRole("button", { exact: true, name: "Greet" });
    const greeting = page.getByRole("status", { name: "Greeting result" });
    const count = page.getByLabel("Count", { exact: true });
    const alert = page.getByRole("alert");
    await expect(submit).toBeEnabled();
    await page.getByLabel("Composition").selectOption(style);
    await page.getByLabel("Name", { exact: true }).fill("Grace");
    await count.fill("41");

    const response = await run(
      clickForResponse(
        page,
        (value) => isRpc(value) && value.request().method() === "GET",
        submit
      )
    );

    expect(response.ok()).toBe(true);
    await expect(greeting).toHaveText("Hello, Grace! Count + 1 = 42");

    await count.fill("0");
    const { pathname } = new URL(response.url());

    const invalid = await run(
      clickForResponse(
        page,
        (value) => new URL(value.url()).pathname === pathname,
        submit
      )
    );

    expect(invalid.status()).toBe(400);
    await expect(alert).toHaveText("Invalid input");
    await expect(greeting).toHaveText("Hello, Grace! Count + 1 = 42");

    await count.fill("7");
    await submit.click();
    await expect(greeting).toHaveText("Hello, Grace! Count + 1 = 8");
    await expect(alert).toHaveCount(0);
  });
}

test.describe("SSR", () => {
  test.use({ javaScriptEnabled: false });

  test("renders Effect loader results without JavaScript", async ({ page }) => {
    await page.goto("/");
    await expect(
      page.getByText("Rendered on the server: Hello, SSR!")
    ).toBeVisible();
    await expect(
      page.getByRole("status", { name: "Greeting result" })
    ).toHaveText("Hello, SSR! Count + 1 = 2");
    await expect(
      page.getByRole("button", { exact: true, name: "Greet" })
    ).toBeDisabled();
  });
});

test("hydrates and decodes encoded GET input through a real RPC", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const submit = page.getByRole("button", { exact: true, name: "Greet" });
  await expect(submit).toBeEnabled();
  await page.getByLabel("Name", { exact: true }).fill("Ada");
  await page.getByLabel("Count", { exact: true }).fill("41");

  const response = await run(
    clickForResponse(
      page,
      (value) => isRpc(value) && value.request().method() === "GET",
      submit
    )
  );

  expect(response.ok()).toBe(true);
  await expect(
    page.getByRole("status", { name: "Greeting result" })
  ).toHaveText("Hello, Ada! Count + 1 = 42");
});

test("sanitizes invalid input and accepts a later valid request", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const submit = page.getByRole("button", { exact: true, name: "Greet" });
  const count = page.getByLabel("Count", { exact: true });
  const alert = page.getByRole("alert");
  await expect(submit).toBeEnabled();
  await count.fill("private-invalid-count");

  const response = await run(clickForResponse(page, isRpc, submit));

  expect(response.status()).toBe(400);
  const body = await response.text();
  expect(body).toContain("INVALID_INPUT");
  expect(body).not.toContain("private-invalid-count");
  await expect(alert).toHaveText("Invalid input");
  await count.fill("3");
  await submit.click();
  await expect(
    page.getByRole("status", { name: "Greeting result" })
  ).toHaveText("Hello, Ada! Count + 1 = 4");
  await expect(alert).toHaveCount(0);
});

test("uses client-side navigation and native server redirects", async ({
  page,
}) => {
  await page.goto("/");
  await expect(
    page.getByRole("button", { exact: true, name: "Greet" })
  ).toBeEnabled();
  const document = page.locator("html");
  await document.evaluate((element) => {
    element.dataset["navigation"] = "same-document";
  });
  await page.getByRole("link", { exact: true, name: "About" }).click();
  await expect(page).toHaveURL(/\/about$/u);
  await expect(
    page.getByRole("heading", { name: "About this example" })
  ).toBeVisible();
  await page.getByRole("link", { exact: true, name: "Greeting" }).click();
  await expect(
    page.getByText("Rendered on the server: Hello, SSR!")
  ).toBeVisible();
  await page.getByRole("button", { name: "Server redirect" }).click();
  await expect(page).toHaveURL(/\/about$/u);
  await expect(document).toHaveAttribute("data-navigation", "same-document");
});

test("an unmounted redirect cannot navigate away after its response arrives", async ({
  holdNextRpc,
  page,
  run,
}) => {
  await page.goto("/");
  const redirect = page.getByRole("button", { name: "Server redirect" });
  await expect(redirect).toBeEnabled();
  await run(
    Effect.gen(function* lateRedirect() {
      const {
        expectDelivered,
        expectNotAborted,
        navigateProbe,
        readAborted,
        readNavigations,
        release,
      } = yield* holdNextRpc;

      yield* click(redirect);
      yield* expectNotAborted();
      yield* navigateProbe("/about");
      yield* tryNative(async () => {
        await expect(redirect).toHaveCount(0);
      }).pipe(Effect.mapError(nativeFailure));
      expect(yield* readAborted).toBe(true);
      yield* navigateProbe("/");
      yield* tryNative(async () => {
        await expect(redirect).toBeEnabled();
      }).pipe(Effect.mapError(nativeFailure));
      yield* release;
      yield* expectDelivered();
      expect(yield* readNavigations).toBe(0);
      yield* expectUrl(page, /\/$/u);
      yield* click(redirect);
      yield* expectUrl(page, /\/about$/u);
      expect(yield* readNavigations).toBe(1);
    }).pipe(Effect.scoped)
  );
});

test("runs client-only and isomorphic Effects in the browser", async ({
  page,
  run,
}) => {
  await run(
    Effect.gen(function* checkClient() {
      yield* goto(page, "/");

      const check = page.getByRole("button", {
        name: "Check browser utilities",
      });

      yield* expectEnabled(check);

      const rpcCalls: string[] = [];

      const record = (request: Request) => {
        if (request.url().includes("/_serverFn/")) {
          rpcCalls.push(request.url());
        }
      };

      yield* Effect.acquireRelease(
        Effect.sync(() => page.on("request", record)),
        () => Effect.sync(() => page.off("request", record))
      );
      yield* click(check);
      yield* expectStatus(page.getByLabel("Browser utilities"), "browser /");
      expect(rpcCalls).toEqual([]);
    }).pipe(Effect.scoped)
  );
});

test("native Promise cancellation interrupts a live RPC and closes its request scope", async ({
  page,
  run,
}) => {
  await run(
    Effect.gen(function* cancelLiveRequest() {
      yield* goto(page, "/cancellation");
      const check = page.getByRole("button", { name: "Check server" });
      const status = page.locator("output");

      const request = yield* clickForRequest(
        page,
        "request",
        (rpc) => rpc.method() === "POST" && rpc.url().includes("/_serverFn/"),
        page.getByRole("button", { name: "Start request" })
      );

      // Why: Full Playwright headers can block until the POST settles. Query Start independently.
      const encoding = expect.stringContaining("gzip");

      const observe = async () => {
        await check.click();
        const value = await status.textContent();

        return value !== null && value !== "" && value !== "null"
          ? await readRenderedJson(status)
          : null;
      };

      yield* tryNative(async () => {
        await expect.poll(observe).toEqual({
          aborted: false,
          disconnected: false,
          encoding,
          finalizers: 0,
        });
      });

      const reported = yield* observeStartErrors;

      const failed = yield* clickForRequest(
        page,
        "requestfailed",
        (rpc) => rpc === request,
        page.getByRole("button", { name: "Cancel request" })
      );

      expect(failed.failure()?.errorText).toContain("ERR_ABORTED");
      yield* tryNative(async () => {
        await expect(
          page.getByText("Cancelled", { exact: true })
        ).toBeVisible();
        await expect.poll(observe).toEqual({
          aborted: true,
          disconnected: true,
          encoding,
          finalizers: 1,
        });
      });
      expect(reported()).toMatchObject([[{ name: "AbortError" }]]);
    }).pipe(Effect.scoped)
  );
});
