import path from "node:path";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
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
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  FiberSet,
  FileSystem,
  Latch,
} from "effect";

import { verifyEnvironmentFunctions } from "./environment-fixture.ts";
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

  const invalid = () =>
    createIsomorphicFn()
      .server(server)
      // @ts-expect-error Both implementations must accept the same arguments.
      .client((id: string) => Effect.succeed(id));

  expectTypeOf(invalid).toBeFunction();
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
    }).pipe(Effect.provide(NodeFileSystem.layer)),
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
      const directory = path.join(root, "dist/server");
      yield* fs.writeFileString(
        path.join(directory, "late.mjs"),
        'export default "loaded sibling";'
      );
      yield* fs.writeFileString(
        path.join(directory, "environment.js"),
        `\nawait globalThis[${JSON.stringify(root)}](() => import("./late.mjs"));\n`,
        { flag: "a" }
      );

      const hold = (load: () => Promise<{ default: string }>) =>
        runEvaluation(
          Effect.gen(function* evaluateSibling() {
            yield* Deferred.succeed(entered, root);
            yield* release.await;

            return yield* Effect.tryPromise(load).pipe(
              Effect.map((sibling) => sibling.default),
              Effect.onExit((exit) => Deferred.done(late, exit))
            );
          })
        );

      // Use the unique fixture path to reach this gate from the evaluated module.
      yield* Effect.acquireRelease(
        Effect.sync(() =>
          Object.defineProperty(globalThis, root, {
            configurable: true,
            value: hold,
          })
        ),
        () => Effect.sync(() => Reflect.deleteProperty(globalThis, root))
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
              Effect.die(
                new Error("Fixture finished before entering the import gate")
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
  }).pipe(Effect.provide(NodeFileSystem.layer))
);
