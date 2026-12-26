import { describe, it } from "@effect/vitest";
import { Cause, Effect, FiberSet, Option } from "effect";
import * as Schema from "effect/Schema";
import { expect } from "vitest";

import {
  bootstrapFailure,
  makeBoundaryLoader,
} from "../src/bootstrap.server.ts";
import {
  acceptServerFnErrorEvent,
  failureRegistry,
  getServerFnFailureCause,
  getServerFnFailureDisposition,
  ownFailure,
} from "../src/provenance.server.ts";

describe("failure provenance", () => {
  it.effect(
    "shares imports, isolates bootstrap failures, and retries the next request",
    () =>
      Effect.gen(function* retryBoundary() {
        const module = { execute: Effect.void };
        const original = new Error("private import failure");
        let imports = 0;
        const run = yield* FiberSet.makeRuntimePromise();

        const load = yield* makeBoundaryLoader(
          async () => {
            imports += 1;

            return await run(
              imports === 1 ? Effect.fail(original) : Effect.succeed(module)
            );
          },
          { hot: false }
        );

        const fallback = { code: "INTERNAL" };
        const request = load(fallback);

        const [first, second] = yield* Effect.all(
          [Effect.flip(request), Effect.flip(request)],
          { concurrency: 2 }
        );

        expect(first).toEqual(fallback);
        expect(second).toEqual(fallback);
        expect(first).not.toBe(second);

        for (const failure of [first, second]) {
          expect(
            Cause.findErrorOption(
              getServerFnFailureCause(failure) ?? Cause.empty
            )
          ).toEqual(Option.some(original));
          expect(acceptServerFnErrorEvent(failure)).toBe(true);
          expect(acceptServerFnErrorEvent(failure)).toBe(false);
        }

        expect(imports).toBe(1);

        const requests = yield* Effect.all([request, request, request], {
          concurrency: 3,
        });

        for (const result of requests) {
          expect(result).toBe(module);
        }

        expect(yield* request).toBe(module);
        expect(imports).toBe(2);
      })
  );

  it.effect(
    "asks the dev module runner for the current boundary after a hot update",
    () =>
      Effect.gen(function* reloadBoundary() {
        let generation = 1;

        const run = yield* FiberSet.makeRuntimePromise();

        const load = yield* makeBoundaryLoader(
          async () => await run(Effect.succeed({ generation })),
          {
            hot: true,
          }
        );

        const request = load({ code: "INTERNAL" });
        expect(yield* request).toEqual({ generation: 1 });
        generation += 1;
        expect(yield* request).toEqual({ generation: 2 });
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
