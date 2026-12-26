import assert from "node:assert/strict";

import * as Adapter from "@rc312/tss-effect-serverfn";
import * as Compiler from "@rc312/tss-effect-serverfn/compiler-runtime";
import * as Hooks from "@rc312/tss-effect-serverfn/server";
import * as Plugin from "@rc312/tss-effect-serverfn/vite";
import "@tanstack/react-router";
import { Effect, Schema } from "effect";
import { build, normalizePath } from "vite";

const base = new URL(
  "node_modules/@rc312/tss-effect-serverfn/dist/",
  import.meta.url
);

for (const [specifier, file] of [
  ["@rc312/tss-effect-serverfn", "index.js"],
  ["@rc312/tss-effect-serverfn/compiler-runtime", "compiler-runtime.js"],
  ["@rc312/tss-effect-serverfn/server", "server.js"],
  ["@rc312/tss-effect-serverfn/vite", "vite.js"],
] as const) {
  assert.equal(import.meta.resolve(specifier), new URL(file, base).href);
}

assert.deepEqual(Object.keys(Adapter), [
  "createEffectMiddleware",
  "createEffectServerFn",
]);

assert.deepEqual(Object.keys(Compiler), ["effectHandler", "prepareInput"]);

assert.deepEqual(Object.keys(Hooks), [
  "acceptServerFnErrorEvent",
  "getServerFnFailureCause",
  "getServerFnFailureDisposition",
]);

assert.deepEqual(Object.keys(Plugin), ["effectServerFns"]);

const entry = normalizePath(import.meta.filename);
let emitted = "";

await build({
  configFile: false,
  build: {
    lib: { entry, formats: ["es"] },
    minify: false,
    rolldownOptions: {
      external: [
        "@rc312/tss-effect-serverfn",
        "@rc312/tss-effect-serverfn/compiler-runtime",
      ],
    },
    write: false,
  },
  plugins: [
    Plugin.effectServerFns(),
    {
      name: "consumer-entry",
      load(id) {
        return id === entry
          ? `
          import { createEffectServerFn } from "@rc312/tss-effect-serverfn";
          export const save = createEffectServerFn().validator(input).handler(saveHandler);
        `
          : null;
      },
      generateBundle(_options, bundle) {
        for (const output of Object.values(bundle)) {
          if (output.type === "chunk") {
            emitted += output.code;
          }
        }
      },
    },
  ],
});

assert.match(emitted, /prepareInput\(input\)/u);

assert.match(emitted, /effectHandler\(saveHandler\)/u);

export const declareEndpoint = (
  configuration: Adapter.EffectConfiguration<never, never, never>
) => {
  const owner = Adapter.createEffectMiddleware({
    fallbackFailure: { code: "INTERNAL" },
    resolve: () => configuration,
  });

  const factory = Adapter.createEffectServerFn().middleware([owner]);

  return factory({ method: "POST" })
    .validator(Schema.Struct({ count: Schema.FiniteFromString }))
    .handler(({ data }) => Effect.succeed(data.count + 1));
};

type Endpoint = ReturnType<typeof declareEndpoint>;

export const clientCall = async (endpoint: Endpoint): Promise<number> =>
  await endpoint({ data: { count: "41" } });
