/**
 * Fails the test (or, if it arrives later, the file) during which any promise
 * rejection went unhandled or any exception went uncaught. A raw native
 * rejection reaching Node's default handler crashes the process and prints the
 * native message, so none may escape the driver.
 */
import { afterAll, afterEach, expect } from "vitest";

const escaped: string[] = [];

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Node passes whatever was thrown or rejected.
const describeEscape = (kind: string, reason: unknown) =>
  `${kind}: ${reason instanceof Error ? reason.message : String(reason)}`;

process.on("unhandledRejection", (reason) => {
  escaped.push(describeEscape("unhandledRejection", reason));
});

process.on("uncaughtException", (error) => {
  escaped.push(describeEscape("uncaughtException", error));
});

const expectNoEscapes = () => {
  expect(escaped.splice(0)).toEqual([]);
};

afterEach(expectNoEscapes);

afterAll(expectNoEscapes);
