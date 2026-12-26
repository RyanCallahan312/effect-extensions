import { describe, it } from "@effect/vitest";
import { Cause, Effect } from "effect";
import * as Schema from "effect/Schema";
import { expect } from "vitest";

import { bootstrapFailure, cacheBoundary } from "../src/bootstrap.server.ts";
import {
  acceptServerFnErrorEvent,
  failureRegistry,
  getServerFnFailureCause,
  getServerFnFailureDisposition,
  ownFailure,
} from "../src/provenance.server.ts";

describe("failure provenance", () => {
  it.effect(
    "retries a failed import and shares one successful load across requests",
    () =>
      Effect.gen(function* retryBoundary() {
        const module = { execute: Effect.void };
        let imports = 0;

        const load = yield* cacheBoundary(
          Effect.suspend(() => {
            imports += 1;

            return imports === 1
              ? Effect.fail("unavailable")
              : Effect.as(Effect.yieldNow, module);
          })
        );

        expect(yield* Effect.flip(load)).toBe("unavailable");

        const requests = yield* Effect.all([load, load, load], {
          concurrency: 3,
        });

        for (const result of requests) {
          expect(result).toBe(module);
        }

        expect(yield* load).toBe(module);
        expect(imports).toBe(2);
      })
  );

  it("keeps in-flight diagnostic identities across HMR and isolates unrelated server instances", () => {
    const data = { effectServerFnProvenance: { failures: "obsolete" } };
    const first = failureRegistry(data);
    const failure = { code: "MISSING" };
    const cause = Cause.fail("private");
    first.failures.set(failure, {
      cause,
      accepted: true,
      disposition: "boundary",
    });

    const reloaded = failureRegistry(data);
    expect(reloaded.failures.get(failure)).toEqual({
      cause,
      accepted: true,
      disposition: "boundary",
    });
    expect(reloaded.failures.has({ ...failure })).toBe(false);
    expect(failureRegistry({}).failures.has(failure)).toBe(false);
    expect(failureRegistry(undefined).failures.has(failure)).toBe(false);
  });

  it("sanitizes bootstrap faults even outside request scope", () => {
    const fallback = { code: "INTERNAL" };

    const failure = bootstrapFailure(
      fallback,
      new Error("private loader failure")
    );

    expect(failure).toStrictEqual(fallback);
    expect(failure).not.toBe(fallback);
    expect(getServerFnFailureDisposition(failure)).toStrictEqual({
      capture: true,
      handled: false,
    });
    expect(acceptServerFnErrorEvent(failure)).toBe(true);
    expect(acceptServerFnErrorEvent(failure)).toBe(false);
    expect(
      getServerFnFailureCause(failure)?.reasons.some(
        (reason) =>
          "error" in reason && Schema.is(Schema.instanceOf(Error))(reason.error)
      )
    ).toBe(true);
  });

  it("suppresses expected failures while preserving independent event identities", () => {
    const suppressed = ownFailure({ code: "EXPECTED" }, "suppress");

    const reported = ownFailure(
      { code: "UNEXPECTED" },
      "boundary",
      Cause.die("private")
    );

    expect(getServerFnFailureDisposition(suppressed)).toStrictEqual({
      capture: false,
      handled: true,
    });
    expect(acceptServerFnErrorEvent(suppressed)).toBe(false);
    expect(acceptServerFnErrorEvent(reported)).toBe(true);
    expect(acceptServerFnErrorEvent(reported)).toBe(false);
    expect(acceptServerFnErrorEvent(new Error("unrelated"))).toBe(true);
    expect(getServerFnFailureDisposition("primitive")).toBeUndefined();
  });
});
