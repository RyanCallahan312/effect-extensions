import { it } from "@effect/vitest";
import { createMiddleware } from "@tanstack/react-start";
import { getResponseStatus } from "@tanstack/react-start/server";
import {
  Cause,
  Context,
  Effect,
  Fiber,
  FiberSet,
  Latch,
  Layer,
  Schema,
  SchemaTransformation,
} from "effect";
import { describe, expect, expectTypeOf } from "vitest";

import { effectHandler, prepareInput } from "../src/compiler-runtime.ts";
import { createEffectServerFn } from "../src/create-effect-server-fn.ts";
import type { EffectConfiguration } from "../src/effect-middleware.ts";
import { createEffectMiddleware } from "../src/effect-middleware.ts";
import type { ExecutionCapability } from "../src/execution.ts";
import { getServerFnFailureCause } from "../src/provenance.server.ts";
import { makeTestRuntime, runHandlerThenNext } from "./effect-fixture.ts";
import { tryNative, nativeFailure } from "./native-failure.ts";
import { executeEffect } from "./tanstack-start-fixture.ts";

class Notes extends Context.Service<
  Notes,
  { readonly rename: (id: string, title: string) => Effect.Effect<string> }
>()("test/Notes") {}

const NotesLive = Layer.succeed(
  Notes,
  Notes.of({ rename: (id, title) => Effect.succeed(`${id}:${title}`) })
);

const missing = () => createEffectServerFn().handler;

describe("native Effect endpoint", () => {
  it.effect("infers the exact schema/Effect handler surface", () =>
    Effect.gen(function* inferSurface() {
      const runtime = yield* makeTestRuntime(NotesLive);

      const middleware = createEffectMiddleware({
        fallbackFailure: { code: "INTERNAL" },
        resolve: () => ({ runPromiseExit: runtime.runPromiseExit }),
      });

      const factory = createEffectServerFn().middleware([middleware]);

      // Native .handler is compiler-only at runtime; this closure is a compile-time fixture.
      const define = () =>
        factory({ method: "POST" })
          .validator(
            Schema.Struct({
              id: Schema.NonEmptyString,
              title: Schema.NonEmptyString,
            })
          )
          .handler(({ data }) =>
            Effect.gen(function* rename() {
              expectTypeOf(data).toEqualTypeOf<{
                readonly id: string;
                readonly title: string;
              }>();
              const notes = yield* Notes;

              return yield* notes.rename(data.id, data.title);
            }).pipe(Effect.annotateLogs({ action: "rename", feature: "notes" }))
          );

      expectTypeOf<ReturnType<ReturnType<typeof define>>>().toEqualTypeOf<
        Promise<string>
      >();

      const transformed = () =>
        factory()
          .validator(Schema.Struct({ count: Schema.FiniteFromString }))
          .handler(({ data }) => {
            expectTypeOf(data.count).toEqualTypeOf<number>();

            return Effect.succeed(data.count);
          });

      expectTypeOf<
        Parameters<ReturnType<typeof transformed>>[0]["data"]
      >().toEqualTypeOf<{ readonly count: string }>();

      expectTypeOf<ReturnType<typeof missing>>().toEqualTypeOf<never>();

      const empty = yield* makeTestRuntime(Layer.empty);

      const emptyFactory = createEffectServerFn().middleware([
        createEffectMiddleware({
          fallbackFailure: { code: "INTERNAL" },
          resolve: () => ({ runPromiseExit: empty.runPromiseExit }),
        }),
      ]);

      const emptyBuilder = emptyFactory();
      const configuredBuilder = factory();

      type ServiceHandler = Parameters<
        typeof emptyBuilder.handler<string, never>
      >[0];

      type OutputHandler = Parameters<
        typeof configuredBuilder.handler<() => string, never>
      >[0];

      expectTypeOf<
        () => Effect.Effect<string, never, Notes>
      >().not.toExtend<ServiceHandler>();
      expectTypeOf<
        () => Effect.Effect<() => string>
      >().not.toExtend<OutputHandler>();

      const response = () =>
        factory().handler(() => Effect.succeed(new Response("ok")));

      expectTypeOf<ReturnType<ReturnType<typeof response>>>().toEqualTypeOf<
        Promise<Response>
      >();

      const scoped = () =>
        factory().handler(() =>
          Effect.gen(function* scopedWork() {
            yield* Effect.acquireRelease(
              Effect.succeed("resource"),
              () => Effect.void
            );
            yield* Effect.forkScoped(Effect.never);

            return "scoped";
          })
        );

      expectTypeOf<ReturnType<ReturnType<typeof scoped>>>().toEqualTypeOf<
        Promise<string>
      >();

      const unchecked = () =>
        factory({ strict: false }).handler(() => Effect.succeed(() => "local"));

      expectTypeOf<ReturnType<ReturnType<typeof unchecked>>>().toEqualTypeOf<
        Promise<() => "local">
      >();

      const auth = createMiddleware({ type: "function" }).server(
        async ({ next }) => await next({ context: { userId: "trusted" } })
      );

      const nested = createEffectServerFn().middleware([factory, auth]);

      const nestedHandler = () =>
        nested().handler(({ context }) => {
          expectTypeOf(context.userId).toEqualTypeOf<string>();

          return Effect.succeed(context.userId);
        });

      expectTypeOf<
        ReturnType<ReturnType<typeof nestedHandler>>
      >().toEqualTypeOf<Promise<string>>();

      const ServiceInput = Schema.String.pipe(
        Schema.decodeTo(
          Schema.String,
          SchemaTransformation.transformEffect({
            decode: (value: string) => Notes.pipe(Effect.map(() => value)),
            encode: (value: string) => Effect.succeed(value),
          })
        )
      );

      const missingDecoder = () =>
        emptyFactory().validator(ServiceInput).handler;

      expectTypeOf<ReturnType<typeof missingDecoder>>().toEqualTypeOf<never>();

      const publicSchema = Schema.Struct({ message: Schema.String }).pipe(
        Schema.decodeTo(
          Schema.Struct({ message: Schema.String }),
          SchemaTransformation.transformEffect({
            decode: Effect.succeed,
            encode: (value: { readonly message: string }) =>
              Notes.pipe(Effect.as(value)),
          })
        )
      );

      const unsafeSchema = Schema.Struct({
        callback: Schema.instanceOf(Function),
      });

      type Encoder<P extends object> = EffectConfiguration<
        never,
        never,
        P
      >["publicError"];

      expectTypeOf(publicSchema).not.toExtend<
        Encoder<typeof publicSchema.Encoded>
      >();
      expectTypeOf(unsafeSchema).not.toExtend<
        Encoder<typeof unsafeSchema.Encoded>
      >();

      const postForm = () =>
        factory({ method: "POST" })
          .validator(Schema.instanceOf(FormData))
          .handler(() => Effect.succeed("ok"));

      expectTypeOf<
        Parameters<ReturnType<typeof postForm>>[0]["data"]
      >().toEqualTypeOf<FormData>();

      const getBuilder = factory({ method: "GET" });
      const form = Schema.instanceOf(FormData);
      expectTypeOf(form).not.toExtend<
        Parameters<typeof getBuilder.validator<typeof form>>[0]
      >();
    })
  );

  it.effect("decodes and finalizes before native middleware unwinds", () =>
    Effect.gen(function* finalizeBeforeUnwind() {
      const runtime = yield* makeTestRuntime(NotesLive);

      const runMiddleware = yield* FiberSet.makeRuntimePromise();

      const events: string[] = [];

      const boundary = createEffectMiddleware({
        fallbackFailure: { code: "INTERNAL" },
        resolve: () => ({ runPromiseExit: runtime.runPromiseExit }),
      });

      const after = createMiddleware({ type: "function" }).server(
        async ({ next }) =>
          await runMiddleware(
            Effect.gen(function* observeUnwind() {
              events.push("before");
              const output = yield* tryNative(async () => await next());
              events.push("after");
              expect("data" in output && output.data).toEqual({ count: 42 });

              return output;
            }).pipe(Effect.mapError(nativeFailure))
          )
      );

      const handler = effectHandler(
        ({ data }: { data: unknown; context: ExecutionCapability<Notes> }) =>
          Effect.gen(function* executeHandler() {
            yield* Effect.acquireRelease(
              Effect.sync(() => events.push("acquire")),
              () =>
                Effect.sync(() => {
                  events.push("release");
                })
            );
            events.push("business");

            return data;
          })
      );

      const leaf = createMiddleware({ type: "function" })
        .middleware([boundary])
        .validator(
          prepareInput(Schema.Struct({ count: Schema.FiniteFromString }))
        )
        .server(
          async (context) =>
            await runMiddleware(
              runHandlerThenNext(
                async () => await handler(context),
                context.next
              ).pipe(
                Effect.map((output) => ({ ...output, data: context.data }))
              )
            )
        );

      const result = yield* executeEffect([boundary, after, leaf], undefined, {
        count: "42",
      });

      expect(result.error).toBeUndefined();
      expect(result.result).toEqual({ count: 42 });
      expect(events).toEqual([
        "before",
        "acquire",
        "business",
        "release",
        "after",
      ]);
    })
  );

  it.effect(
    "keeps a failed decoder in the input phase while a sibling call executes",
    () =>
      Effect.gen(function* concurrentPhases() {
        const emptyRuntime = yield* makeTestRuntime(Layer.empty);
        const cleaning = yield* Latch.make();
        const release = yield* Latch.make();
        const run = yield* FiberSet.makeRuntimePromise();

        const boundary = createEffectMiddleware({
          fallbackFailure: { code: "INTERNAL" },
          resolve: () => ({ runPromiseExit: emptyRuntime.runPromiseExit }),
        });

        const schema = Schema.String.pipe(
          Schema.decodeTo(
            Schema.NonEmptyString,
            SchemaTransformation.transformEffect({
              decode: (value: string) =>
                Effect.addFinalizer(() =>
                  cleaning.open.pipe(Effect.andThen(release.await))
                ).pipe(Effect.as(value)),
              encode: Effect.succeed,
            })
          )
        );

        const handler = effectHandler(
          ({ data }: { data: unknown; context: ExecutionCapability<never> }) =>
            Effect.succeed(data)
        );

        const endpoint = createMiddleware({ type: "function" })
          .middleware([boundary])
          .server(
            async ({ context, next }) =>
              await run(
                Effect.gen(function* overlap() {
                  const first = yield* tryNative(
                    async () =>
                      await handler({ context, data: prepareInput(schema)("") })
                  ).pipe(Effect.asVoid, Effect.flip, Effect.forkChild);

                  const second = yield* Effect.gen(function* sibling() {
                    yield* Effect.raceFirst(cleaning.await, Fiber.await(first));
                    expect(cleaning.isOpen()).toBe(true);
                    expect(first.pollUnsafe()).toBeUndefined();

                    return yield* tryNative(
                      async () =>
                        await handler({
                          context,
                          data: prepareInput(Schema.String)("second"),
                        })
                    );
                  }).pipe(Effect.ensuring(release.open));

                  const rejection = yield* Fiber.join(first);
                  const output = yield* tryNative(async () => await next());

                  return {
                    ...output,
                    result: {
                      first: rejection.cause,
                      second,
                      status: getResponseStatus(),
                    },
                  };
                })
              )
          );

        const output = yield* executeEffect([endpoint]);
        expect(output.error).toBeUndefined();
        expect(output.result).toEqual({
          first: { code: "INVALID_INPUT", message: "Invalid input" },
          second: "second",
          status: 400,
        });
      })
  );

  it.effect.each(["service", "defect", "interrupt"])(
    "decodes %s input inside the application runtime",
    (kind) =>
      Effect.gen(function* decodeInRuntime() {
        const runtime = yield* makeTestRuntime(NotesLive);

        const runMiddleware = yield* FiberSet.makeRuntimePromise();

        let calls = 0;

        const schema = Schema.String.pipe(
          Schema.decodeTo(
            Schema.String,
            SchemaTransformation.transformEffect({
              decode: (value: string) =>
                Effect.gen(function* decode() {
                  yield* Effect.yieldNow;

                  if (kind === "defect") {
                    return yield* Effect.fail("private decoder fault").pipe(
                      Effect.orDie
                    );
                  }

                  if (kind === "interrupt") {
                    return yield* Effect.interrupt;
                  }

                  const notes = yield* Notes;

                  return yield* notes.rename(value, "decoded");
                }),
              encode: (value: string) => Effect.succeed(value),
            })
          )
        );

        const boundary = createEffectMiddleware({
          fallbackFailure: { code: "INTERNAL" },
          resolve: () => ({ runPromiseExit: runtime.runPromiseExit }),
        });

        const handler = effectHandler(
          ({ data }: { data: unknown; context: ExecutionCapability<Notes> }) =>
            Effect.sync(() => {
              calls += 1;

              return data;
            })
        );

        const endpoint = createMiddleware({ type: "function" })
          .middleware([boundary])
          .validator(prepareInput(schema))
          .server(
            async (context) =>
              await runMiddleware(
                runHandlerThenNext(
                  async () => await handler(context),
                  context.next
                )
              )
          );

        const output = yield* executeEffect([endpoint], undefined, "input");

        if (kind === "service") {
          expect(output.result).toBe("input:decoded");
          expect(calls).toBe(1);
        } else {
          expect(calls).toBe(0);
          const cause = getServerFnFailureCause(output.error) ?? Cause.empty;
          expect(
            kind === "interrupt"
              ? Cause.hasInterruptsOnly(cause)
              : Cause.hasDies(cause)
          ).toBe(true);

          if (kind === "defect") {
            expect(Cause.squash(cause)).toBe("private decoder fault");
            expect(output.error).toEqual({ code: "INTERNAL" });
          }
        }
      })
  );
});
