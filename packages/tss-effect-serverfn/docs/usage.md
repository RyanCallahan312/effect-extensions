# Usage reference

Start with the [quick start](../README.md#quick-start). The options below build on its shared `src/effect-server-fn.ts` factory.

For `pipe`, `flow`, `Effect.fn`, do notation, service composition, and typed recovery, see the [composition examples](composition.md).

## Application services

Build one `ManagedRuntime` from your application's Layer. Here is a complete small example:

```ts
// src/runtime.server.ts
import { Context, Effect, Layer, ManagedRuntime } from "effect";

export class Messages extends Context.Service<
  Messages,
  { readonly greet: (name: string) => Effect.Effect<string> }
>()("app/Messages") {}

export const runtime = ManagedRuntime.make(
  Layer.succeed(Messages, {
    greet: (name) => Effect.succeed(`Hello, ${name}!`),
  })
);
export const { runPromiseExit } = runtime;
```

Replace the quick start's `resolve` option with:

```ts
resolve: createServerOnlyFn(() => import("./runtime.server")),
```

Your endpoints can now use those services directly:

```ts
// src/greeting.functions.ts
import { Effect, Schema } from "effect";

import { createEffectServerFn } from "./effect-server-fn";
import { Messages } from "./runtime.server";

export const getGreeting = createEffectServerFn({ method: "GET" })
  .validator(Schema.Struct({ name: Schema.NonEmptyString }))
  .handler(({ data }) =>
    Effect.gen(function* greet() {
      const messages = yield* Messages;
      return { message: yield* messages.greet(data.name) };
    })
  );
```

The compiler removes the handler and its private imports from browser output. Missing handler, decoder, encoder, or reporter services produce type errors.

Reuse the runtime across requests. Your application owns `runtime.dispose()` at shutdown and when replacing the runtime during HMR. The adapter owns each request's Scope.

For Vite HMR, add this to `runtime.server.ts`:

```ts
if (import.meta.hot) {
  import.meta.hot.dispose(() => runtime.dispose());
}
```

In production, await `runtime.dispose()` in your server host's shutdown hook after draining active requests. The shutdown hook depends on your deployment adapter.

## Start function utilities

All four of Start's public `create…Fn` utilities work with this integration. Import `createServerOnlyFn`, `createClientOnlyFn`, and `createIsomorphicFn` directly from `@tanstack/react-start`. Their generic signatures already preserve Effect success, error, and service types.

```ts
// src/environment.ts
import {
  createClientOnlyFn,
  createIsomorphicFn,
  createServerOnlyFn,
} from "@tanstack/react-start";
import { Config, Effect } from "effect";

export const readRegion = createServerOnlyFn(() => Config.string("APP_REGION"));

export const readBrowserLanguage = createClientOnlyFn(() =>
  Effect.sync(() => navigator.language)
);

export const readLanguage = createIsomorphicFn()
  .server(() => Effect.succeed("en"))
  .client(readBrowserLanguage);
```

Set `APP_REGION` in your server environment, then compose the utilities in an endpoint using the configured factory:

```ts
// src/details.functions.ts
import { Effect } from "effect";

import { createEffectServerFn } from "./effect-server-fn";
import { readLanguage, readRegion } from "./environment";

export const getDetails = createEffectServerFn().handler(() =>
  Effect.gen(function* details() {
    return {
      region: yield* readRegion(),
      language: yield* readLanguage(),
    };
  })
);
```

Start selects the implementation at build time and removes the other environment's implementation and unused imports. Both `.server(...).client(...)` and `.client(...).server(...)` work.

### Execution rules

- **Effect RPC handlers:** `createEffectServerFn` runs the returned Effect in the configured runtime and request Scope. Utilities composed with `yield*` share that execution, cancellation, and cleanup.
- **Environment utilities:** calling a helper creates an Effect; it does not run it. Compose it with other Effects, or execute it with your application runtime at a loader/event-handler boundary. These helpers do not perform RPC or create a request Scope.
- **Wrong environment:** `createServerOnlyFn` and `createClientOnlyFn` throw synchronously when called on the wrong side, before returning an Effect. Calling them inside `Effect.gen` turns that throw into a defect.
- **Missing isomorphic branch:** Start returns `undefined` in that environment. Supply both branches when callers will `yield*` the result; use `() => Effect.void` for an intentionally empty branch.
- **Types:** isomorphic implementations share argument types and retain a union of their return types, including Effect errors and required services. Supply the inferred services when executing the result.
- **Ordinary RPC handlers:** native `createServerFn` retains Start's normal value/Promise API. Use the configured `createEffectServerFn` when returning an Effect from an RPC handler.

## Middleware and request services

Add native middleware to the configured factory or individual endpoints:

```ts
createEffectServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(Input)
  .handler(({ data, context }) => program(data, context.user));
```

Here `authMiddleware`, `Input`, and `program` are application code. Install `createEffectMiddleware` before auth and native validators so it can sanitize their unexpected failures. Provision request-specific Effect services explicitly with `Effect.provideService` in the handler.

Native global function middleware via `createStart` is also supported; register its config with TanStack's `Register` interface for context inference.

The adapter supplies:

- `Scope.Scope` for input decoding and business execution.
- `HttpServerRequest.HttpServerRequest` from `effect/http`, backed by the actual Start request. Use it for metadata; Start has already consumed the RPC body.

## Forwarding cancellation

An `AbortController` lets the caller cancel work. Its `signal` lets the work observe cancellation. Calling `controller.abort()` sets `signal.aborted` to `true`, records a reason and fires the `abort` event. A signal stays aborted. Create a new controller for a retry. Share one signal across calls only if you want to cancel them together.

Use Start's native Promise API with `fn({ data, signal })`. The signal is a call option, so it sits alongside `data` and stays out of your input Schema. No Effect imports are needed in the client.

### How cancellation reaches the handler

| Stage | What happens |
| --- | --- |
| Browser | Start forwards the caller's signal to fetch. Aborting a pending request usually rejects the Promise with an `AbortError`. |
| HTTP server | The host detects the disconnect and aborts its own `Request.signal`. The browser's signal object and custom reason do not travel over HTTP. |
| Effect middleware | An already-aborted request skips the handler. During execution, the middleware interrupts the request's Effect work. |
| Downstream I/O | Interruptible Effect operations stop. For Promise-based I/O, pass the signal supplied by `Effect.tryPromise` to the underlying operation. |
| Cleanup | The server waits for request-scope finalizers before the adapted handler Promise settles. The browser may have stopped waiting earlier. |

The following client examples use the [quick start's `getGreeting`](../README.md#3-define-a-server-function).

### React Cancel button and unmount

Keep the controller in a ref so the Cancel button and effect cleanup can reach the same request. This component allows one pending call at a time. It also checks the signal before displaying a late success.

```tsx
import { useEffect, useRef, useState } from "react";

import { getGreeting } from "./greeting.functions";

export function Greeting() {
  const active = useRef<AbortController | null>(null);
  const [status, setStatus] = useState("Ready");

  useEffect(
    () => () => {
      active.current?.abort();
      active.current = null;
    },
    []
  );

  async function start() {
    if (active.current) return;
    const controller = new AbortController();
    active.current = controller;
    setStatus("Loading");

    try {
      const greeting = await getGreeting({
        data: { name: "Ada" },
        signal: controller.signal,
      });
      if (!controller.signal.aborted) setStatus(greeting.message);
    } catch (error) {
      if (active.current !== controller) return;
      const cancelled =
        controller.signal.aborted &&
        error instanceof Error &&
        error.name === "AbortError";
      setStatus(cancelled ? "Cancelled" : "Request failed");
    } finally {
      if (active.current === controller) active.current = null;
    }
  }

  return (
    <>
      <button type="button" onClick={start}>
        Load
      </button>
      <button
        type="button"
        onClick={() => {
          if (active.current) {
            active.current.abort();
            setStatus("Cancelled");
          }
        }}
      >
        Cancel
      </button>
      <output>{status}</output>
    </>
  );
}
```

The default `abort()` reason is an `AbortError`. If you supply a custom reason or use a timeout signal, handle that reason explicitly. Avoid treating every rejected call as cancellation.

### TanStack Router loader

Router owns the loader's lifetime. Forward its signal so superseding navigation can cancel a pending browser RPC. A separate controller would miss Router's cancellation.

```ts
import { createFileRoute } from "@tanstack/react-router";

import { getGreeting } from "./greeting.functions";

export const Route = createFileRoute("/hello/$name")({
  loader: ({ params, abortController }) =>
    getGreeting({
      data: { name: params.name },
      signal: abortController.signal,
    }),
});
```

### TanStack Query

Use the signal passed to `queryFn`. Calling `cancelQueries` on the same Query client then cancels the matching in-flight request.

```ts
import { queryOptions, type QueryClient } from "@tanstack/react-query";

import { getGreeting } from "./greeting.functions";

export const greetingQuery = (name: string) =>
  queryOptions({
    queryKey: ["greeting", name],
    queryFn: ({ signal }) => getGreeting({ data: { name }, signal }),
  });

export const cancelGreeting = (client: QueryClient, name: string) =>
  client.cancelQueries({ queryKey: greetingQuery(name).queryKey, exact: true });
```

### Server-side fetch and cleanup

The handler runs inside the middleware's request scope. Register cleanup there and pass the signal from `Effect.tryPromise` into fetch. Keep the body read inside the callback so cancellation also covers a slow response body. Replace the example upstream URL with your service's URL.

```ts
import { Effect, Schema } from "effect";

import { createEffectServerFn } from "./effect-server-fn";

export const getGreeting = createEffectServerFn({ method: "GET" })
  .validator(Schema.Struct({ name: Schema.NonEmptyString }))
  .handler(({ data }) =>
    Effect.gen(function* () {
      yield* Effect.addFinalizer(() => Effect.logInfo("Greeting scope closed"));

      const url = new URL("https://example.com/greeting");
      url.searchParams.set("name", data.name);
      const message = yield* Effect.tryPromise(async (signal) => {
        const response = await fetch(url, { signal });
        if (!response.ok) throw new Error(`Upstream HTTP ${response.status}`);
        return response.text();
      });
      return { message };
    })
  );
```

The finalizer runs on success, failure and interruption. A cleanup log alone cannot tell you which happened. If your middleware's `resolve` performs request-specific I/O before the handler starts, forward its own [resolver signal](#execution-and-cancellation) as well.

### Try it locally

1. [Run the basic example](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/examples/basic/README.md#run) and open [the cancellation page](http://localhost:3000/cancellation).
2. Choose **Start request**, then **Check server**. Wait for `aborted: false`, `disconnected: false` and `finalizers: 0`. The handler is waiting on a simulated downstream operation.
3. Choose **Cancel request** before the 30-second timeout. The page should show **Cancelled**.
4. Choose **Check server** again. Once cleanup finishes, `disconnected: true` confirms the HTTP disconnect, `aborted: true` confirms downstream cancellation, and `finalizers: 1` confirms one cleanup run.

Compare the [client component](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/examples/basic/src/routes/cancellation.tsx) with the [server observations](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/examples/basic/src/cancellation.functions.ts). If the browser cancels but the server keeps running, check whether the HTTP host and proxies forward disconnects to `Request.signal`. If the server stops but an upstream call continues, check that the upstream client accepts and honors the signal.

Omitting the signal leaves the browser request running when a component unmounts. Cancellation cannot undo committed writes.

### Vite preview

Vite 8's compression middleware can delay the response close listener until the first write. The `effectServerFns()` plugin bypasses preview compression for requests marked by Start with `x-tsr-serverfn: true`, including native Start RPCs. It restores the original `Accept-Encoding` header before Start handles the call. This workaround only affects Vite preview. Test disconnect forwarding separately on your deployed host.

## Execution and cancellation

1. Native middleware runs in its usual order.
2. The endpoint Schema decodes once with `Schema.decodeUnknownEffect` in the application runtime.
3. The handler's Effect executes in that same request Scope.
4. Finalizers finish before native middleware unwinds. Post-handler middleware sees decoded data.

Async and serviceful schemas retain Effect's defect and interruption semantics. Native middleware validator exceptions receive the safe fallback; ordinary endpoint schema failures receive the fixed `INVALID_INPUT` response.

If the request disconnects while `resolve` is pending, the call rejects with interruption without waiting for configuration or acquiring the application runtime. Forward the resolver's `signal` to request-specific I/O: disconnect or revocation aborts it. A resolver that ignores the signal (for example, a dynamic import) can still settle later; its result is ignored.

Once execution starts, request abort interrupts Effect work and waits for finalizers. If cleanup succeeds, the interruption is not reported. If cleanup dies, the call rejects with `fallbackFailure`; the reporter and the server-local cause retain the defect. Pass `Effect.tryPromise`'s signal to cancellation-aware foreign APIs. Native preparation Promises cannot be forcibly cancelled; an aborted request does not start subsequent Effect work.

If native middleware returns without awaiting a handler call, the call loses permission to run. A call still waiting for configuration or runtime acquisition rejects with `fallbackFailure`; other requests can still use the shared runtime. A running handler is interrupted and its call rejects after cleanup. If the Request disconnects during that cleanup, the call still rejects with `fallbackFailure`. The revocation and any cleanup defect remain in the server-local cause.

An inline `Effect.ensuring` is part of the handler: it finishes, but the handler has not yet produced its result. Once the handler Effect has exited, middleware return no longer changes its outcome. Register cleanup with `Effect.addFinalizer` or `Effect.acquireRelease` on the request Scope to run it after that cutoff. A cleanup defect still counts as a failure.

Scope closes before the adapted handler Promise settles. Self-contained Responses work, but resources acquired in the handler cannot escape in a streaming body or deferred value. The adapter does not dispose your application runtime.

Native `method`, `strict`, FormData POST constraints, and success serialization apply. Use `Schema.encodeEffect` inside the handler when success values need transformation.

## Public errors

Without a `publicError` schema, business failures use `fallbackFailure`. To expose selected failures, define an ordinary native error:

```ts
// src/errors.ts
import { Schema } from "effect";

export class NameUnavailable extends Schema.TaggedError<NameUnavailable>()(
  "NameUnavailable",
  { message: Schema.String }
) {}
```

Export the approved error from the same server module the factory already loads:

```ts
// src/runtime.server.ts
export { NameUnavailable as publicError } from "./errors";
```

Fail in application code with `yield* new NameUnavailable({ message: "Choose another name" })`. The Promise client rejects with the encoded record, containing `_tag` and `message`. For several error types, configure a native `Schema.Union`.

Only a single typed business failure accepted by the public schema is exposed. Encoding uses `Schema.encodeUnknownEffect` and supports application services. Struct schemas strip undeclared fields. A custom encoder controls the entire public record, so return only fields approved for disclosure. Keep `fallbackFailure` a trusted serializable record available before application loading.

Defects, mixed Causes, runtime/configuration failures, encoder faults, and cleanup defects use the fallback. Original Causes remain server-local. Public records use Start's built-in serializable types; custom registered serializers remain available for successful results.

A record's `statusCode` field does not set HTTP status. Use Start's native response utilities for that policy. For native control flow, return a successful `Response` or use `Effect.fail(redirect(...))`, `Effect.fail(notFound())`, or `Effect.fail(response)`. Defects containing these values remain defects.

## Reporting and observability

Use native log/span annotations, `Effect.fn`, and `Effect.withSpan`. The adapter creates one operation span that ends with the original scoped outcome. Cause annotations preserve trace information; annotations are not copied into a custom attribute accumulator.

The default reporting action is `ErrorReporter.report` in the application environment. Install reporters with native `ErrorReporter.layer`. Native identity deduplication, severity, attributes, and `ErrorReporter.ignore` apply. Public visibility does not imply reporting suppression. Control flow, ordinary invalid input, and pure interruption are excluded.

Optional fields returned by `resolve`:

| Option | Meaning |
| --- | --- |
| `publicError` | Schema approving and encoding public business failures |
| `reportFailure(report)` | Effect-valued replacement for the default reporting action |
| `reportTimeout` | Native `Duration.Input`; defaults to `"5 seconds"` for the override |

An override is awaited after request-scope cleanup, with application services and request metadata. Its faults/timeouts cannot replace the business rejection. Use `Effect.tryPromise` and its signal for foreign reporters. Compose `ErrorReporter.report` explicitly if the override should also invoke native reporters. ErrorReporter and the HTTP request APIs are unstable in Effect 4.1.2.

For outer framework reporting, `@rc312/tss-effect-serverfn/server` exports:

- `getServerFnFailureCause(error)` — original server-local diagnostic Cause.
- `getServerFnFailureDisposition(error)` — `{ capture, handled }`, or `undefined` for unrelated errors. Outer capture hooks should skip handled errors. Ownership does not imply guaranteed delivery.
- `acceptServerFnErrorEvent(error)` — suppresses ignored failures and repeated event acceptance by rejection identity. Use in an event delivery hook, including delivery initiated by the boundary.

If no reporter is installed or reporting fails, ownership stays with the native framework. Unrelated errors on the same request remain reportable.

## Compiler support

The Vite plugin adapts Schemas and Effects; TanStack owns extraction, RPC IDs, manifests, and transport. Supported declarations use static method chains, const aliases, namespace imports, and transparent configured-factory exports/re-exports.

Export configured builders directly. Dynamic wrapper factories, computed method calls, and mutable factory bindings are unsupported. Put `.validator(schema)` on endpoints rather than using a validated builder as middleware. `/compiler-runtime` is an internal generated-code entry point.

Clients keep Start's native Promise API. `useServerFn` handles redirects inside its Promise. When navigation must stop on component unmount, call the server function with the fiber's signal and handle the redirect inside that same fiber, as in the [basic example](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/examples/basic/src/routes/index.tsx). Route loaders can pass `abortController.signal` directly to the server function. Remote rejections are not typed as the handler's Effect error channel.
