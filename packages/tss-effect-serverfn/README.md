# @rc312/tss-effect-serverfn

Write TanStack React Start server functions with **Effect Schemas and Effect handlers**, while keeping Start's standard Promise API on the client.

## Requirements

| Dependency | Supported range |
| --- | --- |
| Node.js | `>=22.19.0` (22.19+ on the 22.x line or 24.11+ with Babel 8) |
| Effect | `effect@^4.2.2` |
| TanStack React Start | `@tanstack/react-start@^1.169.0` |
| TanStack Router Core | `@tanstack/router-core@^1.171.36` |
| Vite | `vite@^8.0.0` when using the compiler plugin |

The plugin supports Babel 7.29.7 and later 7.x releases as well as Babel 8. Vite is optional for projects that import only the runtime and reporting hooks. Register the plugin in the app that compiles your endpoints.

Use compatible Start and React Router releases. The tested pairs are Start 1.169.0 with React Router 1.170.43 and Start 1.170.3 with React Router 1.172.1. Both pass strict typechecking with React 19. React Router 1.172.1's `CatchBoundary` declarations fail against React 18 types even when imported on their own.

With Start 1.169.0, TypeScript needs React Router's history declarations. Most apps already import `@tanstack/react-router` in their router module. In a standalone server project, include `import "@tanstack/react-router";` in a `.d.ts` file covered by your TypeScript config. This supplies the types without a runtime import.

## Quick start

In an existing TanStack React Start app, install the adapter and Effect. The [package manifest](package.json) lists the peer requirements.

```sh
bun add @rc312/tss-effect-serverfn 'effect@^4.2.2'
```

### 1. Register the Vite plugin

Place `effectServerFns()` **before** `tanstackStart()` in `vite.config.ts`, keeping your React and other plugins as usual. Restart the dev server after changing Vite config.

```ts
// vite.config.ts
import { effectServerFns } from "@rc312/tss-effect-serverfn/vite";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [effectServerFns(), tanstackStart(), react()],
});
```

### 2. Create a shared factory

Define one configured factory for your app. `createEffectMiddleware` supplies the Effect runner, manages per-request `Scope` and cancellation, and enforces safe failure boundaries.

```ts
// src/effect-server-fn.ts
import {
  createEffectMiddleware,
  createEffectServerFn as base,
} from "@rc312/tss-effect-serverfn";
import { createServerOnlyFn } from "@tanstack/react-start";
import { Effect } from "effect";

export const createEffectServerFn = base().middleware([
  createEffectMiddleware({
    fallbackFailure: { code: "INTERNAL", message: "Internal error" },
    resolve: createServerOnlyFn(() => ({
      runPromiseExit: Effect.runPromiseExit,
    })),
  }),
]);
```

Using a `ManagedRuntime` for application services? Export `runPromiseExit` (and optional `publicError` / `reportFailure`) from a server module and load it inside `resolve`; see [application services](docs/usage.md#application-services).

### 3. Define a server function

Import **your app's configured factory**, pass an Effect `Schema` directly to `.validator(...)`, and return an `Effect` from `.handler(...)`:

```ts
// src/greeting.functions.ts
import { Effect, Schema } from "effect";

import { createEffectServerFn } from "./effect-server-fn";

export const getGreeting = createEffectServerFn({ method: "GET" })
  .validator(Schema.Struct({ name: Schema.NonEmptyString }))
  .handler(({ data }) =>
    Effect.gen(function* greet() {
      yield* Effect.logInfo("Greeting requested");
      return { message: `Hello, ${data.name}!` };
    }).pipe(Effect.annotateLogs({ feature: "greeting" }))
  );
```

### 4. Call it

Call the endpoint from route loaders, components, or other server functions with Start's normal Promise API:

```ts
import { getGreeting } from "./greeting.functions";

const greeting = await getGreeting({ data: { name: "Ada" } });
// { message: "Hello, Ada!" }
```

In a route loader, forward TanStack Router's `abortController.signal` so superseding navigation cancels in-flight Effect work:

```ts
loader: ({ abortController }) =>
  getGreeting({ data: { name: "Ada" }, signal: abortController.signal }),
```

For a request you start yourself, keep the controller and pass its signal alongside `data`. Calling `abort()` cancels the pending call. You need a fresh controller for the next request.

```ts
const controller = new AbortController();
const pending = getGreeting({
  data: { name: "Ada" },
  signal: controller.signal,
});

// For example, the user closed the dialog before the response arrived.
controller.abort();
await pending.catch((error) => {
  if (error instanceof Error && error.name === "AbortError") return;
  throw error;
});
```

When the server receives the disconnect, the middleware interrupts the handler and waits for request-scope finalizers. The browser's Promise can reject before cleanup finishes.

See [how abort signals work](docs/usage.md#forwarding-cancellation) for React, TanStack Router, TanStack Query and server-side fetch examples. Try the [interactive cancellation demo](docs/usage.md#try-it-locally) to watch both sides of a request.

## Exported entry points

| Entry point | Exports | Purpose |
| --- | --- | --- |
| `@rc312/tss-effect-serverfn` | `createEffectServerFn`, `createEffectMiddleware`, and types (`CreateEffectServerFn`, `EffectServerFnBuilder`, `EffectConfiguration`, `EffectMiddlewareOptions`, `FailureReport`) | Configure a shared factory and define Effect server functions |
| `@rc312/tss-effect-serverfn/vite` | `effectServerFns` | Vite pre-transform plugin that adapts Effect Schemas and handlers before `tanstackStart()` extracts RPCs |
| `@rc312/tss-effect-serverfn/server` | `getServerFnFailureCause`, `getServerFnFailureDisposition`, `acceptServerFnErrorEvent` | Server-only provenance hooks for outer framework error reporting ([details](docs/usage.md#reporting-and-observability)) |
| `@rc312/tss-effect-serverfn/compiler-runtime` | Internal generated-code bridge | Used by compiled output; do not import directly |

## Everyday patterns

| Need | Approach |
| --- | --- |
| Validate and transform input | `.validator(schema)` — callers pass `Encoded`, handlers receive decoded `Type` |
| Inject application services | Return a shared `ManagedRuntime`'s `runPromiseExit` from `resolve` ([usage](docs/usage.md#application-services)) |
| Add auth or request context | Chain Start's native `.middleware([...])` and read `context` in `.handler` ([usage](docs/usage.md#middleware-and-request-services)) |
| Acquire per-request resources | `Effect.acquireRelease` or `Effect.forkScoped` — `Scope.Scope` and `HttpServerRequest` are provided per request |
| Expose selected business errors | Return a `publicError` Schema from `resolve` ([usage](docs/usage.md#public-errors)) |
| Compose handlers | `Effect.gen`, `pipe`, `flow`, `Effect.fn`, `Effect.Do`, `Effect.catchTag` ([composition](docs/composition.md)) |
| Handle redirects and not-found | Return `Effect.fail(redirect(...))` or `Effect.fail(notFound())`; handle with `useServerFn` or inside a scoped fiber when unmount must cancel navigation |

### Failure & cancellation boundaries

- **Invalid input**: endpoint Schema failures reject with `{ code: "INVALID_INPUT", message: "Invalid input" }` and HTTP 400 before the handler runs.
- **Unapproved failures & defects**: unapproved business errors, defects, mixed `Cause`s, and cleanup defects reject with `fallbackFailure`. Full `Cause`s stay server-local.
- **Cancellation & cleanup**: request aborts interrupt Effect work and await request-`Scope` finalizers before the handler Promise settles. See [execution and cancellation](docs/usage.md#execution-and-cancellation) for resolver signals, middleware revocation, and `Effect.ensuring` vs. `Scope` finalizers.

### Common setup pitfalls

- Register `effectServerFns()` **before** `tanstackStart()` in `vite.config.ts`.
- Import your configured factory in endpoints (or install `createEffectMiddleware` via Start's global function middleware). The bare package factory cannot execute without it.
- Export configured builders directly and keep factory calls and method chains static so the compiler plugin can rewrite them ([compiler support](docs/usage.md#compiler-support)).
- Keep runtime construction and private server imports inside `createServerOnlyFn`.

## Other Start function utilities

Import Start's environment helpers directly from `@tanstack/react-start` — their generic signatures preserve whatever your callback returns (plain values, Promises, or `Effect`s):

| Utility | Behavior when returning an `Effect` |
| --- | --- |
| `createServerFn` | Keeps Start's standard value/Promise API; works alongside `createEffectServerFn` |
| `createServerOnlyFn` | Preserves an Effect-returning callback on the server; throws synchronously if called on the client |
| `createClientOnlyFn` | Preserves an Effect-returning callback on the client; throws synchronously if called on the server |
| `createIsomorphicFn` | Picks `.server()` or `.client()` at build time, strips the other branch, and preserves the Effect union type |

When a callback returns an `Effect`, these three helpers return it lazily without executing it — compose it with `yield*` inside your Effect handlers or run it at a client event boundary. See [Start function utilities](docs/usage.md#start-function-utilities).

## Documentation

- [Usage reference](docs/usage.md) — `ManagedRuntime`, middleware, cancellation, public errors, reporting, and compiler rules
- [Composition guide](docs/composition.md) — `pipe`, `flow`, `Effect.fn`, do notation, and `catchTag` recovery
- [Runnable examples](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/examples/README.md) — `basic` and `services` TanStack Start apps
- [Browser E2E tests](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/e2e/README.md) — Playwright dev/preview test matrix and debugging
- [Package development](docs/development.md) — test coverage, performance benchmarks, TypeScript setup, and releases
