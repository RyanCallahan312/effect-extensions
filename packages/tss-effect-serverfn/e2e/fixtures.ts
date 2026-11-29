import { test as base, expect } from "@playwright/test";
import type { ConsoleMessage, Locator, Page, Response } from "@playwright/test";
import { Deferred, Effect, FiberSet, Schema } from "effect";

import { bindRpcProbes } from "./hold-next-rpc.ts";

const decodeJsonObject = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.JsonObject)
);

export const readRenderedJson = async (locator: Locator) =>
  decodeJsonObject(await locator.textContent());

const browserStep = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ catch: (cause) => cause, try: run });

export const expectAbsent = (locator: Locator) =>
  browserStep(() => expect(locator).toHaveCount(0));

export const expectEnabled = (locator: Locator) =>
  browserStep(() => expect(locator).toBeEnabled());

export const expectNoText = (locator: Locator, text: string) =>
  browserStep(() => expect(locator).not.toContainText(text));

export const expectStatus = (status: Locator, text: string) =>
  browserStep(() => expect(status).toHaveText(text));

export const expectUrl = (page: Page, url: RegExp) =>
  browserStep(() => expect(page).toHaveURL(url));

export const click = (locator: Locator) => browserStep(() => locator.click());
export const closePage = (page: Page) => browserStep(() => page.close());

export const fill = (locator: Locator, value: string) =>
  browserStep(() => locator.fill(value));

export const goto = (page: Page, path: string) =>
  browserStep(() => page.goto(path));

export const clickForResponse = Effect.fnUntraced(function* clickForResponse(
  page: Page,
  matches: (response: Response) => boolean,
  button: Locator
) {
  const response = yield* Deferred.make<Response>();

  const record = (value: Response) => {
    if (matches(value)) {
      Deferred.doneUnsafe(response, Effect.succeed(value));
    }
  };

  yield* Effect.acquireRelease(
    Effect.sync(() => page.on("response", record)),
    () => Effect.sync(() => page.off("response", record))
  );

  yield* click(button);

  return yield* Deferred.await(response).pipe(Effect.timeout("10 seconds"));
}, Effect.scoped);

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

const useFixture = <A>(use: Use<A>, value: A) => browserStep(() => use(value));

// Playwright tears fixtures down even when it stops awaiting a timed-out test.
export const runFixture = ({ page: _page }: { page: Page }, use: Use<Run>) =>
  Effect.runPromise(
    Effect.gen(function* runTest() {
      const run = yield* FiberSet.makeRuntimePromise();
      yield* useFixture(use, run);
    }).pipe(Effect.scoped)
  );

export const browserErrorsFixture = (
  { page }: { page: Page },
  use: Use<string[]>
) =>
  Effect.runPromise(
    withBrowserErrors(page, (errors) => useFixture(use, errors))
  );

export const testWithRun = base.extend<{ run: Run }>({ run: runFixture });

export const test = testWithRun.extend<{
  browserErrors: string[];
  holdNextRpc: Effect.Success<ReturnType<typeof bindRpcProbes>>;
}>({
  browserErrors: [browserErrorsFixture, { auto: true }],
  holdNextRpc: ({ page, run }, use) =>
    run(
      bindRpcProbes(page).pipe(
        Effect.flatMap((hold) => useFixture(use, hold)),
        Effect.scoped
      )
    ),
});

export { expect } from "@playwright/test";
