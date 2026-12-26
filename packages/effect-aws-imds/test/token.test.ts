import { describe, it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber, Latch, Redacted } from "effect";
import { constVoid } from "effect/Function";
import { MixedScheduler, Scheduler } from "effect/Scheduler";
import { TestClock } from "effect/testing";
import { expect } from "vitest";

import * as AwsImds from "../src/index.ts";
import { count, fakeImds, methods, text } from "./fixtures.ts";
import type { Route } from "./fixtures.ts";

const PATH = "/latest/meta-data/instance-id";
const TOKEN_HEADER = "x-aws-ec2-metadata-token";
const TTL_HEADER = "x-aws-ec2-metadata-token-ttl-seconds";

const tokenPerAttempt: Route = (_request, attempt) => text(`token-${attempt}`);

describe("session token refresh", () => {
  it.effect(
    "refreshes at most once when IMDS keeps rejecting the token",
    () => {
      const imds = fakeImds({
        get: () => text("expired", 401),
        put: tokenPerAttempt,
      });

      return Effect.gen(function* persistentUnauthorized() {
        const error = yield* Effect.flip(AwsImds.get(PATH));

        expect(error).toBeInstanceOf(AwsImds.AwsImdsMetadataError);
        expect(error).toMatchObject({ path: PATH, status: 401 });
        expect(methods(imds.requests)).toEqual(["PUT", "GET", "PUT", "GET"]);
        expect(
          imds.requests.map((request) => request.headers[TOKEN_HEADER])
        ).toEqual([undefined, "token-1", undefined, "token-2"]);
      }).pipe(Effect.provide(imds.layer()));
    }
  );

  it.effect("keeps the token after failures other than 401", () => {
    const imds = fakeImds({
      get: (request) =>
        request.url.endsWith("/missing") ? text("no", 404) : text("i-123"),
    });

    return Effect.gen(function* keepToken() {
      yield* Effect.flip(AwsImds.get("/latest/meta-data/missing"));
      yield* AwsImds.get(PATH);

      expect(count(imds.requests, "PUT")).toBe(1);
    }).pipe(Effect.provide(imds.layer()));
  });

  it.effect("does not cache a failed token request", () => {
    const imds = fakeImds({
      get: () => text("i-123"),
      put: (_request, attempt) =>
        attempt === 1 ? text("forbidden", 403) : text("token-2"),
    });

    return Effect.gen(function* retryToken() {
      const error = yield* Effect.flip(AwsImds.get(PATH));
      expect(error).toBeInstanceOf(AwsImds.AwsImdsTokenError);
      expect(error).toMatchObject({ status: 403 });

      expect(yield* AwsImds.get(PATH)).toBe("i-123");
      expect(imds.requests.at(-1)?.headers[TOKEN_HEADER]).toBe("token-2");
    }).pipe(Effect.provide(imds.layer()));
  });

  it.effect("rejects an empty token as a token error", () => {
    const imds = fakeImds({ get: () => text("unused"), put: () => text("") });

    return Effect.gen(function* emptyToken() {
      const error = yield* Effect.flip(AwsImds.get(PATH));

      expect(error).toBeInstanceOf(AwsImds.AwsImdsTokenError);
      expect(error).not.toHaveProperty("status");
      expect(count(imds.requests, "GET")).toBe(0);
    }).pipe(Effect.provide(imds.layer()));
  });

  it.effect("keeps token errors typed through the optional combinator", () => {
    const imds = fakeImds({
      get: () => text("unused"),
      put: () => text("no", 403),
    });

    return Effect.gen(function* optionalToken() {
      const error = yield* Effect.flip(
        AwsImds.get(PATH).pipe(AwsImds.optional)
      );

      expect(error).toBeInstanceOf(AwsImds.AwsImdsTokenError);
    }).pipe(Effect.provide(imds.layer()));
  });
});

describe("session token lifetime", () => {
  it.effect.each([
    { ttl: "500 millis", header: "1", refresh: 500 },
    { ttl: "39999 millis", header: "39", refresh: 19_500 },
    { ttl: "60 seconds", header: "60", refresh: 30_000 },
    { ttl: "61 seconds", header: "61", refresh: 31_000 },
    { ttl: "90999 millis", header: "90", refresh: 60_000 },
    { ttl: "7 hours", header: "21600", refresh: 21_570_000 },
  ] as const)(
    "requests $header seconds for $ttl and renews exactly at $refresh ms",
    ({ ttl, header, refresh }) => {
      const imds = fakeImds({
        get: (request) => text(request.headers[TOKEN_HEADER] ?? ""),
        put: tokenPerAttempt,
      });

      return Effect.gen(function* refreshThreshold() {
        expect(yield* AwsImds.get(PATH)).toBe("token-1");
        expect(imds.requests[0]?.headers[TTL_HEADER]).toBe(header);
        yield* TestClock.adjust(`${refresh - 1} millis`);
        expect(yield* AwsImds.get(PATH)).toBe("token-1");
        yield* TestClock.adjust("1 millis");
        expect(yield* AwsImds.get(PATH)).toBe("token-2");
        expect(methods(imds.requests)).toEqual([
          "PUT",
          "GET",
          "GET",
          "PUT",
          "GET",
        ]);
      }).pipe(Effect.provide(imds.layer({ tokenTtl: ttl })));
    }
  );

  it.effect(
    "keeps the default six-hour token until 30 seconds before expiry",
    () => {
      const imds = fakeImds({
        get: (request) => text(request.headers[TOKEN_HEADER] ?? ""),
        put: tokenPerAttempt,
      });

      return Effect.gen(function* defaultLifetime() {
        expect(yield* AwsImds.get(PATH)).toBe("token-1");

        yield* TestClock.adjust("21569 seconds");
        expect(yield* AwsImds.get(PATH)).toBe("token-1");

        yield* TestClock.adjust("2 seconds");
        expect(yield* AwsImds.get(PATH)).toBe("token-2");
      }).pipe(Effect.provide(imds.layer()));
    }
  );
});

describe("AwsImdsToken service", () => {
  it.effect(
    "cancels a shared token request only when its last reader leaves",
    () => {
      const started = Deferred.makeUnsafe<AbortSignal>();

      const imds = fakeImds({
        get: () => text("unused"),
        put: (_request, attempt, signal) =>
          attempt === 1
            ? Deferred.succeed(started, signal).pipe(
                Effect.andThen(Effect.never)
              )
            : text("replacement"),
      });

      return Effect.gen(function* interruptReaders() {
        const service = yield* AwsImds.AwsImdsToken;
        const first = yield* Effect.forkChild(service.get);
        const signal = yield* Deferred.await(started);

        const second = yield* Effect.forkChild(service.get, {
          startImmediately: true,
        });

        expect(methods(imds.requests)).toEqual(["PUT"]);
        expect(signal.aborted).toBe(false);

        yield* Fiber.interrupt(first);
        expect(Exit.hasInterrupts(yield* Fiber.await(first))).toBe(true);
        expect(signal.aborted).toBe(false);
        expect(second.pollUnsafe()).toBeUndefined();

        yield* Fiber.interrupt(second);
        expect(Exit.hasInterrupts(yield* Fiber.await(second))).toBe(true);
        expect(signal.aborted).toBe(true);
        expect(Redacted.value(yield* service.get)).toBe("replacement");
        expect(methods(imds.requests)).toEqual(["PUT", "PUT"]);
      }).pipe(Effect.provide(imds.layer()));
    }
  );

  it.effect("returns the session token as a Redacted value", () => {
    const imds = fakeImds({
      get: () => text("unused"),
      put: () => text("secret-token"),
    });

    return Effect.gen(function* redacted() {
      const token = yield* AwsImds.AwsImdsToken.use((service) => service.get);

      expect(Redacted.value(token)).toBe("secret-token");
      expect(
        Redacted.isRedacted(token) ? JSON.stringify(token) : "unexpected"
      ).not.toContain("secret-token");
      expect(JSON.stringify({ token })).not.toContain("secret-token");
    }).pipe(Effect.provide(imds.layer()));
  });

  it.effect("invalidates only the token it was given", () => {
    const imds = fakeImds({ get: () => text("unused"), put: tokenPerAttempt });

    return Effect.gen(function* compareAndInvalidate() {
      const service = yield* AwsImds.AwsImdsToken;
      const first = yield* service.get;

      yield* service.invalidate(first);
      const second = yield* service.get;

      yield* service.invalidate(first);
      const stillSecond = yield* service.get;

      yield* service.clear;
      const third = yield* service.get;

      expect([first, second, stillSecond, third].map(Redacted.value)).toEqual([
        "token-1",
        "token-2",
        "token-2",
        "token-3",
      ]);
    }).pipe(Effect.provide(imds.layer()));
  });

  it.effect("a delayed 401 cannot evict a concurrently refreshed token", () =>
    Effect.gen(function* delayedUnauthorized() {
      // Try each scheduling boundary of invalidate, through the first uninterrupted run.
      for (let cut = 1; ; cut += 1) {
        const sent = Latch.makeUnsafe();
        const reply = Latch.makeUnsafe();

        const imds = fakeImds({
          get: (request, attempt) =>
            attempt === 1
              ? sent.open.pipe(
                  Effect.andThen(reply.await),
                  Effect.andThen(() => text("expired", 401))
                )
              : text(request.headers[TOKEN_HEADER] ?? ""),
          put: tokenPerAttempt,
        });

        const scheduler = new MixedScheduler("async", () => constVoid);
        let steps = 0;
        scheduler.shouldYield = () => {
          steps += 1;

          return steps === cut;
        };

        yield* Effect.gen(function* refreshWhilePaused() {
          const service = yield* AwsImds.AwsImdsToken;
          const first = yield* service.get;
          const request = yield* Effect.forkChild(AwsImds.get(PATH));
          yield* sent.await;

          const stale = yield* service
            .invalidate(first)
            .pipe(
              Effect.provideService(Scheduler, scheduler),
              Effect.forkChild({ startImmediately: true })
            );

          yield* reply.open;
          const retried = yield* Fiber.join(request);

          if (stale.pollUnsafe() === undefined) {
            stale.currentDispatcher.flush();
          }

          yield* Fiber.join(stale);
          expect(retried).toBe("token-2");
          expect(Redacted.value(yield* service.get)).toBe("token-2");
          expect(count(imds.requests, "PUT")).toBe(2);
        }).pipe(Effect.provide(imds.layer()));

        if (steps < cut) {
          return;
        }
      }
    })
  );

  it.effect("does not wait for or evict a pending token refresh", () => {
    const refreshing = Latch.makeUnsafe();
    const finish = Latch.makeUnsafe();

    const imds = fakeImds({
      get: () => text("unused"),
      put: (_request, attempt) =>
        attempt === 1
          ? text("token")
          : refreshing.open.pipe(
              Effect.andThen(finish.await),
              Effect.andThen(() => text("token"))
            ),
    });

    return Effect.gen(function* invalidateWhilePending() {
      const service = yield* AwsImds.AwsImdsToken;
      const first = yield* service.get;
      yield* service.clear;
      const refresh = yield* Effect.forkChild(service.get);
      yield* refreshing.await;

      const stale = yield* Effect.forkChild(service.invalidate(first), {
        startImmediately: true,
      });

      const finishedBeforePut = stale.pollUnsafe();
      yield* finish.open;
      yield* Fiber.join(stale);
      const replacement = yield* Fiber.join(refresh);
      expect(finishedBeforePut).toEqual(Exit.void);
      expect(yield* service.get).toBe(replacement);
      expect(count(imds.requests, "PUT")).toBe(2);
    }).pipe(Effect.provide(imds.layer()));
  });
});
