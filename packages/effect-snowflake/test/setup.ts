/**
 * Fails the test (or, if it arrives later, the file) during which any promise
 * rejection went unhandled or any exception went uncaught. A raw native
 * rejection reaching Node's default handler crashes the process and prints the
 * native message, so none may escape the driver.
 */
import { beforeAll } from "@effect/vitest";
import { Effect } from "effect";
import { afterAll, afterEach, expect } from "vitest";

const escaped: string[] = [];

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Node passes whatever was thrown or rejected.
const describeEscape = (kind: string, reason: unknown) =>
  `${kind}: ${reason instanceof Error ? reason.message : String(reason)}`;

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Node emits the original rejection value.
const rejection = (reason: unknown) => {
  escaped.push(describeEscape("unhandledRejection", reason));
};

const exception = (error: Error) => {
  escaped.push(describeEscape("uncaughtException", error));
};

beforeAll(() =>
  Effect.gen(function* observeEscapes() {
    yield* Effect.acquireRelease(
      Effect.sync(() => process.on("unhandledRejection", rejection)),
      () => Effect.sync(() => process.off("unhandledRejection", rejection))
    );
    yield* Effect.acquireRelease(
      Effect.sync(() => process.on("uncaughtException", exception)),
      () => Effect.sync(() => process.off("uncaughtException", exception))
    );
  })
);

const expectNoEscapes = () => {
  expect(escaped.splice(0)).toEqual([]);
};

afterEach(expectNoEscapes);

afterAll(expectNoEscapes);
