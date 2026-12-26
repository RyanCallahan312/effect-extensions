import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as NodePath from "@effect/platform-node/NodePath";
import { describe, expect, it } from "@effect/vitest";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  FiberSet,
  Latch,
  Scope,
} from "effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { createServer, normalizePath } from "vite";

import { compilerPlugin } from "../src/internal/vite-plugin.ts";
import { tryNative, nativeFailure } from "./native-failure.ts";
import { closeViteServer } from "./start-fixture.ts";

const id = normalizePath(
  fileURLToPath(new URL("fixtures/compiler-gate/virtual.ts", import.meta.url))
);

const viteServer = tryNative(
  async () =>
    await createServer({
      configFile: false,
      server: { middlewareMode: true, ws: false },
    })
);

const readFile: FileSystem.FileSystem["readFile"] = (path) =>
  FileSystem.FileSystem.pipe(
    Effect.flatMap((fs) => fs.readFile(path)),
    Effect.provide(NodeFileSystem.layer)
  );

const imports =
  'import { createEffectServerFn as base } from "@rc312/tss-effect-serverfn";';

const resolveFixture = (source: string) => ({ id: `${id}/${source}` });

const lower = (
  code: string,
  plugin?: ReturnType<typeof compilerPlugin>,
  resolve: (
    source: string,
    importer: string
  ) => { id: string } | null | Promise<{ id: string } | null> = () => null
) => {
  const transformPlugin = plugin ?? compilerPlugin(readFile);

  const context = {
    resolve: async (source: string, importer: string) =>
      await resolve(source, importer),
  };

  return tryNative(
    async () => await transformPlugin.transform.call(context, code, id)
  ).pipe(Effect.mapError(nativeFailure));
};

describe("binding-aware lowering", () => {
  it.live(
    "awaits Vite shutdown and preserves a rejected close as the sole defect",
    () =>
      Effect.gen(function* rejectedClose() {
        const runClose = yield* FiberSet.makeRuntimePromise();
        const entered = yield* Latch.make();
        const release = yield* Latch.make();
        const rejection = new Error("Vite close hook failed");
        const scope = yield* Scope.fork(yield* Scope.Scope);

        yield* Scope.provide(
          Effect.acquireRelease(
            viteServer.pipe(
              Effect.map((vite) => ({
                async close() {
                  await vite.close();
                  await runClose(
                    entered.open.pipe(
                      Effect.andThen(release.await),
                      Effect.andThen(Effect.fail(rejection))
                    )
                  );
                },
              }))
            ),
            closeViteServer
          ),
          scope
        );

        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        const beforeRelease = yield* Effect.raceFirst(
          entered.await,
          Fiber.await(closing)
        ).pipe(
          Effect.map(() => closing.pollUnsafe()),
          Effect.ensuring(release.open)
        );

        const exit = yield* Fiber.await(closing);
        expect(beforeRelease).toBeUndefined();
        const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
        expect(reasons).toHaveLength(1);
        expect(reasons.find(Cause.isDieReason)?.defect).toBe(rejection);
      })
  );

  it.effect(
    "keeps schema evaluation outside the handler and produces source maps",
    () =>
      Effect.gen(function* sourceMaps() {
        const source = `${imports}\nexport const call = base().validator(makeSchema()).handler(() => program);`;
        const output = yield* lower(source);

        assert.ok(output);
        expect(output.code).toContain("prepareInput(makeSchema())");
        expect(output.code).toContain("effectHandler(() => program)");
        expect(output.map).toMatchObject({
          sources: [id],
          sourcesContent: [source],
          version: 3,
        });
        expect(output.map?.mappings.length).toBeGreaterThan(0);
        expect(yield* lower(output.code)).toBeUndefined();
      })
  );

  it.effect.each([
    {
      kind: "a shadowed factory name",
      code: `${imports}\nexport const unrelated = (base) => base().handler(() => 1);`,
    },
    {
      kind: "a client assigned after its declaration",
      code: "let client: Client; export const connect = (next: Client) => { client = next }; export const listen = () => client.handler(onMessage);",
    },
  ])("leaves ordinary handlers alone for $kind", ({ code }) =>
    Effect.gen(function* unrelatedHandlers() {
      expect(yield* lower(code)).toBeUndefined();
    })
  );

  it.live(
    "recognizes namespace imports and transparent configured factory re-exports",
    () =>
      Effect.gen(function* configuredFactories() {
        const namespace = yield* lower(
          'import * as Adapter from "@rc312/tss-effect-serverfn"; export const call = Adapter.createEffectServerFn().handler(() => program);'
        );

        expect(namespace).toHaveProperty(
          "code",
          expect.stringContaining("effectHandler")
        );

        const vite = yield* Effect.acquireRelease(viteServer, closeViteServer);

        const reexport = yield* lower(
          'import { createEffectServerFn } from "./factory.js"; export const call = createEffectServerFn().handler(() => program);',
          undefined,
          async (source, importer) =>
            await vite.environments.ssr.pluginContainer.resolveId(
              source,
              importer
            )
        );

        expect(reexport).toHaveProperty(
          "code",
          expect.stringContaining("effectHandler")
        );
      })
  );

  it.effect.each([
    'base()["handler"](() => program)',
    "base().unknown().handler(() => program)",
    "wrapper().handler(() => program)",
  ])("rejects unsupported composition %s", (expression) =>
    Effect.gen(function* unsupported() {
      const failure = yield* Effect.flip(
        lower(
          `${imports}\nconst wrapper = () => base(); export const call = ${expression};`
        )
      );

      expect(failure).toBeInstanceOf(Error);
      expect(failure).toHaveProperty(
        "message",
        expect.stringMatching(/unsupported|not supported/iu)
      );
    })
  );

  it.effect(
    "keeps generic arrows in TypeScript modules distinct from JSX",
    () =>
      Effect.gen(function* genericArrow() {
        const output = yield* lower(
          `${imports}\nconst make = <A>(request: (value: A) => A) => request; export const call = base().handler(make(read));`
        );

        expect(output?.code).toContain("effectHandler(make(read))");
      })
  );

  it.effect.each([
    {
      kind: "a quoted re-export",
      declaration:
        'export { "createEffectServerFn" as configured } from "@rc312/tss-effect-serverfn";',
      binding: "configured",
    },
    {
      kind: "a local alias with a quoted export name",
      declaration: `${imports}\nconst local = base().middleware([owner]); export { local as "configured builder" };`,
      binding: '"configured builder" as configured',
    },
  ])("traces $kind to the original builder", ({ declaration, binding }) =>
    Effect.gen(function* quotedNames() {
      const plugin = compilerPlugin(() =>
        Effect.succeed(Buffer.from(declaration))
      );

      const output = yield* lower(
        `import { ${binding} } from "./exports.js"; configured().handler(() => work);`,
        plugin,
        resolveFixture
      );

      expect(output?.code).toContain("effectHandler(() => work)");
    })
  );

  it.effect("follows explicit re-exports before export stars", () =>
    Effect.gen(function* explicitReexports() {
      const plugin = compilerPlugin((file) =>
        Effect.succeed(
          Buffer.from(
            file.endsWith("exports.js")
              ? 'export * from "./factory.js"; export {createEffectServerFn as configured} from "./factory.js"; export {createServerFn as createEffectServerFn} from "@tanstack/react-start";'
              : `${imports}\nexport const createEffectServerFn = base;`
          )
        )
      );

      expect(
        yield* lower(
          'import { configured } from "./exports.js"; export const call = configured().handler(() => program);',
          plugin,
          resolveFixture
        )
      ).toHaveProperty("code", expect.stringContaining("effectHandler"));
      expect(
        yield* lower(
          'import { createEffectServerFn } from "./exports.js"; export const call = createEffectServerFn().handler(() => program);',
          plugin,
          resolveFixture
        )
      ).toBeUndefined();
    })
  );

  it.effect("skips a cyclic export star while tracing a sibling export", () =>
    Effect.gen(function* cyclicExports() {
      const plugin = compilerPlugin((path) =>
        Effect.succeed(
          Buffer.from(
            path.endsWith("/entry.js")
              ? 'export * from "./entry.js"; export * from "./factory.js";'
              : `${imports}\nexport const factory = base;`
          )
        )
      );

      const output = yield* lower(
        'import { factory } from "./entry.js"; factory().handler(() => program);',
        plugin,
        (source) => ({ id: `${id}/${source}` })
      );

      expect(output).toHaveProperty(
        "code",
        expect.stringContaining("effectHandler")
      );
    })
  );

  it.effect("bounds overlapping reads while lowering wide re-exports", () =>
    Effect.gen(function* wideReexports() {
      const leaves = Array.from({ length: 12 }, (_, i) => `leaf-${i}.js`);

      const barrel = leaves
        .map((leaf) => `export * from "./${leaf}";`)
        .join("\n");

      const candidates = Array.from({ length: 6 }, (_, i) => i);

      const entry = (prefix: string) =>
        candidates
          .map(
            (i) => `
          import { factory as f${i}, ordinary as o${i} } from "./${prefix}-${i}.barrel.js";
          f${i}().handler(() => ${i}); o${i}().handler(() => ${i});
        `
          )
          .join("\n");

      const firstWave = yield* Latch.make();
      let active = 0;
      let peak = 0;

      const plugin = compilerPlugin(
        Effect.fnUntraced(function* read(path: string) {
          active += 1;
          peak = Math.max(peak, active);

          if (active === 4) {
            yield* firstWave.open;
          }

          yield* firstWave.await;
          yield* Effect.yieldNow;
          active -= 1;

          if (path.endsWith(".barrel.js")) {
            return Buffer.from(barrel);
          }

          if (path.endsWith("/leaf-0.js")) {
            return Buffer.from("export const ordinary = () => other;");
          }

          if (path.endsWith("/leaf-11.js")) {
            return Buffer.from(`${imports}\nexport const factory = base;`);
          }

          return Buffer.from("export {};");
        })
      );

      const transform = (prefix: string) =>
        lower(entry(prefix), plugin, (source, importer) => ({
          id: `${importer}/${source}`,
        }));

      const outputs = yield* Effect.all(
        [transform("first"), transform("second")],
        { concurrency: 2 }
      );

      expect(peak).toBe(4);

      for (const output of outputs) {
        for (const i of candidates) {
          expect(output).toHaveProperty(
            "code",
            expect.stringContaining(
              `f${i}().handler(_effectHandler(() => ${i}))`
            )
          );
          expect(output).toHaveProperty(
            "code",
            expect.stringContaining(`o${i}().handler(() => ${i})`)
          );
        }
      }
    })
  );

  it.effect.each(["base as Factory", "base satisfies Factory", "base!"])(
    "traces TypeScript aliases: %s",
    (expression) =>
      Effect.gen(function* factoryAlias() {
        expect(
          yield* lower(
            `${imports}\nconst configured = (${expression}); export const call = configured().handler(() => program);`
          )
        ).toHaveProperty("code", expect.stringContaining("effectHandler"));
      })
  );

  it.effect("rejects reassigned factories", () =>
    Effect.gen(function* reassignedFactory() {
      const failure = yield* Effect.flip(
        lower(
          `${imports}\nlet configured = base(); configured = other; export const call = configured.handler(() => program);`
        )
      );

      expect(failure).toBeInstanceOf(Error);
      expect(failure).toHaveProperty(
        "message",
        expect.stringContaining("Mutable Effect factory")
      );
    })
  );

  it.effect("returns the original Vite resolver rejection", () =>
    Effect.gen(function* resolverRejection() {
      const error = new Error("Vite resolution failed");

      expect(
        yield* Effect.flip(
          lower(
            'import { factory } from "./local.js"; factory().handler(() => program);',
            undefined,
            () => {
              throw error;
            }
          )
        )
      ).toBe(error);
    })
  );

  it.effect("preserves the Babel parse error and source location", () =>
    Effect.gen(function* parseFailure() {
      expect(yield* Effect.flip(lower("const handler = ;"))).toMatchObject({
        code: "BABEL_PARSE_ERROR",
        loc: { column: 16, line: 1 },
      });
    })
  );

  it.effect(
    "returns a virtual filesystem error when there is no underlying Node exception",
    () =>
      Effect.gen(function* virtualFileError() {
        const fs = FileSystem.makeNoop({});
        const missing = yield* Effect.flip(fs.readFile("/src/absent.ts"));
        const plugin = compilerPlugin(() => Effect.fail(missing));

        const failure = yield* Effect.flip(
          lower(
            'import { factory } from "./absent.js"; factory().handler(() => program);',
            plugin,
            resolveFixture
          )
        );

        expect(failure).toBe(missing);
      })
  );

  it.live("returns Node's ENOENT when a resolved module is missing", () =>
    Effect.gen(function* missingFile() {
      const resolvedId = `${id}.missing.ts`;

      const failure = yield* Effect.flip(
        lower(
          'import { factory } from "./missing.js"; factory().handler(() => program);',
          undefined,
          () => ({ id: resolvedId })
        )
      );

      expect(failure).toMatchObject({
        code: "ENOENT",
        path: (yield* Effect.provide(Path.Path, NodePath.layer)).normalize(
          resolvedId
        ),
        syscall: "open",
      });
    })
  );

  it.effect(
    "retries a failed dependency parse without another watch event",
    () =>
      Effect.gen(function* recoverModule() {
        const code =
          'import { factory } from "./factory.js"; factory().handler(() => program);';

        let reads = 0;

        const plugin = compilerPlugin(() =>
          Effect.sync(() => {
            reads += 1;

            return Buffer.from(
              reads === 1
                ? "export const factory = ;"
                : `${imports}\nexport const factory = base;`
            );
          })
        );

        expect(
          yield* Effect.flip(lower(code, plugin, resolveFixture))
        ).toMatchObject({
          code: "BABEL_PARSE_ERROR",
        });

        for (const input of [code, `${code}\n`]) {
          expect(yield* lower(input, plugin, resolveFixture)).toHaveProperty(
            "code",
            expect.stringContaining("effectHandler(() => program)")
          );
        }

        expect(reads).toBe(2);
      })
  );

  it.effect(
    "resolves a repeated dependency once per transform and honors each Vite environment",
    () =>
      Effect.gen(function* resolveRepeated() {
        const code = `import { factory } from "./factory.js";
        factory().validator(input).handler(read);
        factory().validator(input).handler(write);`;

        const plugin = compilerPlugin((file) =>
          Effect.succeed(
            Buffer.from(
              file.endsWith("/server.ts")
                ? `${imports}\nexport const factory = base;`
                : "export const factory = () => other;"
            )
          )
        );

        const resolutions: string[] = [];

        const transform = (environment: string) =>
          lower(code, plugin, (source, importer) => {
            resolutions.push(`${environment}:${source}`);

            return { id: `${importer}/${environment}.ts` };
          });

        const output = yield* transform("server");
        expect(output?.code.match(/effectHandler\(/gu)).toHaveLength(2);
        expect(output?.code.match(/prepareInput\(/gu)).toHaveLength(2);
        expect(yield* transform("client")).toBeUndefined();
        expect(resolutions).toEqual([
          "server:./factory.js",
          "client:./factory.js",
        ]);
      })
  );

  it.effect.each([
    "base().handler()",
    "base().handler(a, b)",
    "base().validator(...args)",
  ])(
    "fails before Start compilation for invalid builder arguments in %s",
    (expression) =>
      Effect.gen(function* invalidArguments() {
        const failure = yield* Effect.flip(lower(`${imports}\n${expression};`));
        expect(failure).toHaveProperty(
          "message",
          expect.stringContaining("one schema or handler expression")
        );
      })
  );

  it.effect.each(["at read dispatch", "while the read is suspended"])(
    "retains the updated module when watchChange fires %s",
    (timing) =>
      Effect.gen(function* invalidateDuringRead() {
        const moduleId = `${id}.watch-factory.ts`;

        const code = `import { factory } from "./watch-factory.js";
      factory().handler(() => first);`;

        const parallel = `${code}\nfactory().handler(() => second);`;
        const resolve = () => ({ id: moduleId });
        const started = yield* Deferred.make<true>();
        const pending = yield* Latch.make();

        const reads: string[] = [];

        const load: FileSystem.FileSystem["readFile"] = Effect.fnUntraced(
          function* read(file: string) {
            reads.push(file);

            if (reads.length === 1) {
              yield* Deferred.succeed(started, true);
              yield* pending.await;

              return Buffer.from("export const factory = () => ordinary;");
            }

            return Buffer.from(`${imports}\nexport const factory = base;`);
          }
        );

        const plugin = compilerPlugin(load);

        const transform = (input: string) => lower(input, plugin, resolve);

        const original = yield* Effect.forkScoped(transform(code));

        yield* Effect.gen(function* invalidate() {
          yield* Deferred.await(started);

          if (timing === "while the read is suspended") {
            yield* Effect.yieldNow;
          }

          plugin.watchChange();
          expect(yield* transform(parallel)).toHaveProperty(
            "code",
            expect.stringContaining("effectHandler(() => second)")
          );
          expect(original.pollUnsafe()).toBeUndefined();
          expect(reads).toEqual([moduleId, moduleId]);
        }).pipe(Effect.ensuring(pending.open));

        expect(yield* Fiber.join(original)).toBeUndefined();
        expect(yield* transform(code)).toHaveProperty(
          "code",
          expect.stringContaining("effectHandler(() => first)")
        );
        expect(reads).toEqual([moduleId, moduleId]);
      })
  );
});
