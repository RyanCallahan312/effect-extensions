import { test as base, expect } from "@playwright/test";
import type {
  ConsoleMessage,
  Locator,
  Page,
  Request,
  Response,
} from "@playwright/test";
import { Deferred, Effect, FiberSet, Schema } from "effect";

import { tryNative, nativeFailure } from "../test/native-failure.ts";
import { useApplication } from "./application.ts";
import { bindRpcProbes } from "./hold-next-rpc.ts";

const decodeJsonObject = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.JsonObject)
);

export const readRenderedJson = async (locator: Locator) =>
  decodeJsonObject(await locator.textContent());

const browserStep = <A>(run: () => Promise<A>) =>
  tryNative(run).pipe(Effect.mapError(nativeFailure));

export const expectAbsent = (locator: Locator) =>
  browserStep(async () => {
    await expect(locator).toHaveCount(0);
  });

export const expectEnabled = (locator: Locator) =>
  browserStep(async () => {
    await expect(locator).toBeEnabled();
  });

export const expectNoText = (locator: Locator, text: string) =>
  browserStep(async () => {
    await expect(locator).not.toContainText(text);
  });

export const expectStatus = (status: Locator, text: string) =>
  browserStep(async () => {
    await expect(status).toHaveText(text);
  });

export const expectUrl = (page: Page, url: RegExp) =>
  browserStep(async () => {
    await expect(page).toHaveURL(url);
  });

export const click = (locator: Locator) =>
  browserStep(async () => {
    await locator.click();
  });

export const closePage = (page: Page) =>
  browserStep(async () => {
    await page.close();
  });

export const fill = (locator: Locator, value: string) =>
  browserStep(async () => {
    await locator.fill(value);
  });

export const goto = (page: Page, path: string) =>
  browserStep(async () => await page.goto(path));

const clickAndWait = Effect.fnUntraced(function* clickAndWait<A>(
  subscribe: (record: (event: A) => void) => () => Page,
  matches: (event: A) => boolean,
  button: Locator
) {
  const observed = yield* Deferred.make<A>();

  const record = (value: A) => {
    if (matches(value)) {
      Deferred.doneUnsafe(observed, Effect.succeed(value));
    }
  };

  yield* Effect.acquireRelease(
    Effect.sync(() => subscribe(record)),
    (unsubscribe) => Effect.sync(unsubscribe)
  );

  yield* click(button);

  return yield* Deferred.await(observed).pipe(Effect.timeout("10 seconds"));
}, Effect.scoped);

export const clickForResponse = (
  page: Page,
  matches: (response: Response) => boolean,
  button: Locator
) =>
  clickAndWait<Response>(
    (record) => {
      page.on("response", record);

      return () => page.off("response", record);
    },
    matches,
    button
  );

export const clickForRequest = (
  page: Page,
  event: "request" | "requestfailed",
  matches: (request: Request) => boolean,
  button: Locator
) =>
  clickAndWait<Request>(
    (record) => {
      if (event === "request") {
        page.on("request", record);

        return () => page.off("request", record);
      }

      page.on("requestfailed", record);

      return () => page.off("requestfailed", record);
    },
    matches,
    button
  );

const withBrowserErrors = Effect.fnUntraced(function* withBrowserErrors<E>(
  page: Page,
  use: (errors: string[]) => Effect.Effect<void, E>
) {
  const errors: string[] = [];
  const onError = (error: Error) => errors.push(error.message);

  const onConsole = (message: ConsoleMessage) => {
    if (
      message.type() === "error" &&
      /hydrat|did not match/iu.test(message.text())
    ) {
      errors.push(message.text());
    }
  };

  yield* Effect.acquireRelease(
    Effect.sync(() => page.on("pageerror", onError)),
    () => Effect.sync(() => page.off("pageerror", onError))
  );
  yield* Effect.acquireRelease(
    Effect.sync(() => page.on("console", onConsole)),
    () => Effect.sync(() => page.off("console", onConsole))
  );
  yield* use(errors);
  expect(errors, "Unhandled browser errors or hydration mismatches").toEqual(
    []
  );
}, Effect.scoped);

type Run = <A, E>(program: Effect.Effect<A, E>) => Promise<A>;

type Use<A> = (value: A) => Promise<void>;

const useFixture = <A>(use: Use<A>, value: A) =>
  browserStep(async () => {
    await use(value);
  });

// Playwright tears fixtures down even when it stops awaiting a timed-out test.
export const runFixture = async (
  { page: _page }: { page: Page },
  use: Use<Run>
) => {
  await Effect.runPromise(
    Effect.gen(function* runTest() {
      const run = yield* FiberSet.makeRuntimePromise();
      yield* useFixture(use, run);
    }).pipe(Effect.scoped)
  );
};

export const browserErrorsFixture = async (
  { page }: { page: Page },
  use: Use<string[]>
) => {
  await Effect.runPromise(
    withBrowserErrors(page, (errors) => useFixture(use, errors))
  );
};

export const testWithRun = base.extend<{ run: Run }, { appUrl: string }>({
  appUrl: [
    async ({ playwright: _playwright }, use, worker) => {
      await Effect.runPromise(useApplication(worker.project, use));
    },
    { scope: "worker", timeout: 60_000 },
  ],
  baseURL: async ({ appUrl }, use) => {
    await use(appUrl);
  },
  run: runFixture,
});

export const test = testWithRun.extend<{
  browserErrors: string[];
  holdNextRpc: Effect.Success<ReturnType<typeof bindRpcProbes>>["holdNextRpc"];
}>({
  browserErrors: [browserErrorsFixture, { auto: true }],
  holdNextRpc: async ({ page, run }, use) => {
    await run(
      bindRpcProbes(page).pipe(
        Effect.flatMap(({ holdNextRpc }) => useFixture(use, holdNextRpc)),
        Effect.scoped
      )
    );
  },
});

export { expect } from "@playwright/test";
