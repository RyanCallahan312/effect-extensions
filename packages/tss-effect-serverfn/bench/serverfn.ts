import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";

import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import { createEffectMiddleware } from "@rc312/tss-effect-serverfn";
import {
  effectHandler,
  prepareInput,
} from "@rc312/tss-effect-serverfn/compiler-runtime";
import { effectServerFns } from "@rc312/tss-effect-serverfn/vite";
import { createMiddleware, executeMiddleware } from "@tanstack/react-start";
import { createServerEntry } from "@tanstack/react-start/server";
import { runWithStartContext } from "@tanstack/start-storage-context";
import {
  Array as Arr,
  Cause,
  Clock,
  Console,
  Effect,
  Layer,
  ManagedRuntime,
  Order,
  Schema,
} from "effect";
import { createServer, normalizePath } from "vite";

const foreign = <A>(run: () => PromiseLike<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) => new Cause.UnknownError(cause),
  });

const measure = Effect.fn("Benchmark.measure")(function* measure(
  label: string,
  operations: number,
  run: Effect.Effect<void, Cause.UnknownError>
) {
  const batch = Effect.forEach(Array.from({ length: operations }), () => run, {
    concurrency: 1,
    discard: true,
  });

  yield* batch;
  yield* batch;

  const samples = yield* Effect.forEach(
    Array.from({ length: 11 }),
    () =>
      Effect.gen(function* sample() {
        const start = yield* Clock.currentTimeNanos;
        yield* batch;
        const end = yield* Clock.currentTimeNanos;

        return Number(end - start) / operations / 1000;
      }),
    { concurrency: 1 }
  );

  const sorted = Arr.sort(samples, Order.Number);
  const median = sorted.at(5);
  assert.ok(median !== undefined && median > 0);
  yield* Console.log(
    `${label}: ${median.toFixed(2)} us/op median (${Math.round(1_000_000 / median)} ops/s), batches [${samples.map((n) => n.toFixed(1)).join(", ")}]`
  );
});

const endpoint = (
  chain: Parameters<typeof executeMiddleware>[0],
  value: string,
  expected: Schema.Json
) => {
  const serverFnMeta = {
    filename: "bench.ts",
    id: "operation",
    name: "operation",
  };

  const server = createServerEntry({
    fetch: async (request) =>
      await runWithStartContext(
        {
          contextAfterGlobalMiddlewares: {},
          executedRequestMiddlewares: new Set(),
          getRouter: () => {
            throw new Error("unexpected router access");
          },
          handlerType: "serverFn",
          request,
          startOptions: {},
        },
        async () => {
          const output = await executeMiddleware(chain, "server", {
            context: {},
            data: value,
            method: "POST",
            serverFnMeta,
            signal: request.signal,
          });

          assert.deepEqual(output.error ?? output.result, expected);

          return new Response(null);
        }
      ),
  });

  return foreign(async () => {
    await server.fetch(
      new Request("http://localhost/bench", { method: "POST" })
    );
  });
};

const requests = Effect.gen(function* requests() {
  const runtime = yield* Effect.acquireRelease(
    Effect.sync(() => ManagedRuntime.make(Layer.empty)),
    (owned) => owned.disposeEffect
  );

  const config = {
    runPromiseExit: runtime.runPromiseExit,
    publicError: Schema.Struct({ code: Schema.Literal("MISSING") }),
  };

  const owner = createEffectMiddleware({
    fallbackFailure: { code: "INTERNAL" },
    resolve: () => config,
  });

  const native = createMiddleware({ type: "function" }).server(
    async ({ next }) => ({ ...(await next()), result: 42 })
  );

  const noInput = effectHandler(() => Effect.succeed(42));

  const plain = createMiddleware({ type: "function" })
    .middleware([owner])
    .server(async (ctx) => {
      const result = await noInput(ctx);

      return { ...(await ctx.next()), result };
    });

  const handler = effectHandler(({ data }) =>
    data === 0
      ? Effect.fail({ code: "MISSING", details: "private" })
      : Effect.succeed(data)
  );

  const decoded = createMiddleware({ type: "function" })
    .middleware([owner])
    .validator(prepareInput(Schema.FiniteFromString))
    .server(async (ctx) => {
      const result = await handler(ctx);

      return { ...(await ctx.next()), result };
    });

  yield* measure("Native Start", 1000, endpoint([native], "42", 42));
  yield* measure("Effect success", 1000, endpoint([owner, plain], "42", 42));
  yield* measure("Decoded success", 1000, endpoint([owner, decoded], "42", 42));
  yield* measure(
    "Public failure",
    1000,
    endpoint([owner, decoded], "0", { code: "MISSING" })
  );
  yield* measure(
    "Rejected input",
    1000,
    endpoint([owner, decoded], "invalid", {
      code: "INVALID_INPUT",
      message: "Invalid input",
    })
  );
});

const compiler = Effect.gen(function* compiler() {
  const vite = yield* Effect.acquireRelease(
    foreign(
      async () =>
        await createServer({
          configFile: false,
          plugins: [effectServerFns()],
          server: { middlewareMode: true, ws: false },
        })
    ),
    (server) =>
      foreign(async () => {
        await server.close();
      }).pipe(Effect.orDie)
  );

  const id = normalizePath(
    fileURLToPath(new URL("operations.js", import.meta.url))
  );

  const container = vite.environments.ssr.pluginContainer;
  yield* foreign(
    async () => await vite.environments.ssr.moduleGraph.ensureEntryFromUrl(id)
  );

  const content = Array.from(
    { length: 20 },
    (_, i) =>
      `export const f${i} = base().validator(input).handler(() => work);`
  ).join("\n");

  const source = `import { createEffectServerFn as base } from "@rc312/tss-effect-serverfn";\n${content}`;
  yield* measure(
    "Vite module with 20 endpoints",
    30,
    foreign(async () => {
      const output = await container.transform(source, id);
      assert.equal(output?.code.match(/effectHandler\(/gu)?.length, 20);
    })
  );
});

NodeRuntime.runMain(
  Effect.gen(function* benchmark() {
    yield* Console.log(
      `Node ${process.version}, median of 11 sequential batches after two warmup batches`
    );
    yield* Effect.scoped(requests);
    yield* Effect.scoped(compiler);
  })
);
