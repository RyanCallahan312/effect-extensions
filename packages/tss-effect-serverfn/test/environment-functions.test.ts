import assert from "node:assert/strict";
import { channel } from "node:diagnostics_channel";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, expectTypeOf, it } from "@effect/vitest";
import { effectServerFns } from "@rc312/tss-effect-serverfn/vite";
import {
  createClientOnlyFn,
  createIsomorphicFn,
  createServerOnlyFn,
} from "@tanstack/react-start";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import {
  Cause,
  Predicate,
  Schema,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  FiberSet,
  FileSystem,
  Latch,
} from "effect";
import * as Path from "effect/Path";

import { verifyEnvironmentFunctions } from "./environment-fixture.ts";
import { tryNative } from "./native-failure.ts";
import { buildStartFixture, copyStartFixture } from "./start-fixture.ts";

class ServerValue extends Context.Service<
  ServerValue,
  { readonly value: number }
>()("test/ServerValue") {}

it("preserves Effect success, error, and service types through native helpers", () => {
  const server = createServerOnlyFn((id: number) =>
    Effect.gen(function* serverValue() {
      const service = yield* ServerValue;

      if (id < 0) {
        return yield* Effect.fail("unavailable" as const);
      }

      return service.value + id;
    })
  );

  const client = createClientOnlyFn((id: number) =>
    Effect.succeed(`client:${id}`)
  );

  const isomorphic = createIsomorphicFn().server(server).client(client);
  const clientFirst = createIsomorphicFn().client(client).server(server);
  const serverOptional = createIsomorphicFn().server(server);
  const clientOptional = createIsomorphicFn().client(client);

  expectTypeOf<Parameters<typeof server>>().toEqualTypeOf<[id: number]>();
  expectTypeOf<Parameters<typeof client>>().toEqualTypeOf<[id: number]>();
  expectTypeOf<ReturnType<typeof server>>().toEqualTypeOf<
    Effect.Effect<number, "unavailable", ServerValue>
  >();
  expectTypeOf<ReturnType<typeof client>>().toEqualTypeOf<
    Effect.Effect<string>
  >();
  expectTypeOf<ReturnType<typeof isomorphic>>().toEqualTypeOf<
    ReturnType<typeof server> | ReturnType<typeof client>
  >();
  expectTypeOf<ReturnType<typeof clientFirst>>().toEqualTypeOf<
    ReturnType<typeof isomorphic>
  >();
  expectTypeOf<ReturnType<typeof serverOptional>>().toEqualTypeOf<
    ReturnType<typeof server> | undefined
  >();
  expectTypeOf<ReturnType<typeof clientOptional>>().toEqualTypeOf<
    ReturnType<typeof client> | undefined
  >();

  const serverFirst = createIsomorphicFn().server(server);
  expectTypeOf<(id: string) => Effect.Effect<string>>().not.toExtend<
    Parameters<typeof serverFirst.client>[0]
  >();
});

const buildEnvironment = (root: string) => {
  const entry = "./environment.ts";

  return buildStartFixture({
    configFile: false,
    environments: {
      client: {
        build: {
          rolldownOptions: {
            output: { entryFileNames: "assets/environment.js" },
            preserveEntrySignatures: "strict",
          },
        },
      },
      ssr: {
        build: {
          rolldownOptions: {
            output: { entryFileNames: "environment.js" },
          },
        },
      },
    },
    logLevel: "silent",
    plugins: [
      effectServerFns(),
      tanstackStart({ client: { entry }, server: { entry } }),
    ],
    root,
  });
};

it.effect(
  "compiles Effect utilities for both environments with Start's real plugin",
  () =>
    Effect.gen(function* environmentFunctions() {
      const root = yield* copyStartFixture("environment-");
      yield* buildEnvironment(root);
      yield* verifyEnvironmentFunctions(root, "server");
      yield* verifyEnvironmentFunctions(root, "client");
    }).pipe(Effect.provide(NodeServices.layer)),
  60_000
);

it.effect("joins module evaluation before removing its relative imports", () =>
  Effect.gen(function* interruptImport() {
    const fs = yield* FileSystem.FileSystem;
    const entered = yield* Deferred.make<string>();
    const release = yield* Latch.make();
    const cleaning = yield* Latch.make();
    const late = yield* Deferred.make<string, Cause.UnknownError>();
    const runEvaluation = yield* FiberSet.makeRuntimePromise();

    const owner = yield* Effect.gen(function* evaluateFixture() {
      const root = yield* copyStartFixture("held-import-");
      yield* buildEnvironment(root);
      const directory = (yield* Path.Path).join(root, "dist/server");
      yield* fs.writeFileString(
        (yield* Path.Path).join(directory, "late.mjs"),
        'export default "loaded sibling";'
      );
      yield* fs.writeFileString(
        (yield* Path.Path).join(directory, "environment.js"),
        `\nimport { channel } from "node:diagnostics_channel"; const gate={load:()=>import("./late.mjs")}; channel(${JSON.stringify(root)}).publish(gate); await gate.pending;\n`,
        { flag: "a" }
      );

      const hold = async (load: () => Promise<{ default: string }>) =>
        await runEvaluation(
          Effect.gen(function* evaluateSibling() {
            yield* Deferred.succeed(entered, root);
            yield* release.await;

            return yield* tryNative(load).pipe(
              Effect.map((sibling) => sibling.default),
              Effect.onExit((exit) => Deferred.done(late, exit))
            );
          })
        );

      const imports = channel(root);

      const Load = Schema.declare<() => Promise<{ default: string }>>(
        (value): value is () => Promise<{ default: string }> =>
          Predicate.isFunction(value)
      );

      const onImport: Parameters<typeof imports.subscribe>[0] = (message) => {
        const { load } = Schema.decodeUnknownSync(
          Schema.Struct({ load: Load })
        )(message);

        if (Predicate.isObjectKeyword(message)) {
          Object.assign(message, { pending: hold(load) });
        }
      };

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          imports.subscribe(onImport);
        }),
        () =>
          Effect.sync(() => {
            imports.unsubscribe(onImport);
          })
      );
      yield* Effect.addFinalizer(() => cleaning.open);
      yield* verifyEnvironmentFunctions(root, "server");
    }).pipe(Effect.scoped, Effect.forkChild);

    const { root, presentBeforeRelease } = yield* Effect.gen(
      function* whileEvaluating() {
        const directory = yield* Effect.raceFirst(
          Deferred.await(entered),
          Fiber.join(owner).pipe(
            Effect.andThen(
              Effect.sync(() =>
                assert.fail("Fixture finished before entering the import gate")
              )
            )
          )
        );

        const stopping = yield* Effect.forkChild(Fiber.interrupt(owner), {
          startImmediately: true,
        });

        if (cleaning.isOpen()) {
          yield* Fiber.join(stopping);
        }

        return {
          presentBeforeRelease: yield* fs.exists(directory),
          root: directory,
        };
      }
    ).pipe(Effect.ensuring(release.open));

    expect(yield* Deferred.await(late)).toBe("loaded sibling");
    expect(presentBeforeRelease).toBe(true);
    const exit = yield* Fiber.await(owner);
    expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(
      true
    );
    expect(yield* fs.exists(root)).toBe(false);
  }).pipe(Effect.provide(NodeServices.layer))
);
