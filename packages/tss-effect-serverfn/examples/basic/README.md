# Basic example (`@example/basic`)

A service-free TanStack React Start app demonstrating raw Effect Schema validation, five equivalent Effect handler compositions, SSR, client navigation, native Start environment utilities, and unmount/navigation cancellation.

## Run

From the **repository root**:

```sh
bun install --frozen-lockfile
bun run build
bun run --cwd packages/tss-effect-serverfn/examples/basic dev
```

Open http://localhost:3000.

To serve the production build on the same port (rebuild after changes):

```sh
bun run --cwd packages/tss-effect-serverfn/examples/basic preview
```

To typecheck this app alone:

```sh
bun run --cwd packages/tss-effect-serverfn/examples/basic typecheck
```

## What to try in the UI

Open `/cancellation` and choose **Start request**, then **Check server**. Once the server shows zero finalizers, choose **Cancel request** and check again. The browser reports cancellation independently of server cleanup. After cleanup, both `disconnected` and `aborted` are true and `finalizers` is 1. The example keeps the last 64 observations in memory on one server and limits the wait to 30 seconds.

- **SSR & hydration**: The `/` loader calls `getGreeting` on the server with `{ count: "1", name: "SSR" }`, rendering `Rendered on the server: Hello, SSR!` and `Hello, SSR! Count + 1 = 2` in **Server rendering & last success** before JavaScript hydrates. Interactive controls stay disabled until hydration completes.
- **Schema decoding & safe failures**: `name` requires `Schema.NonEmptyString`; `count` uses `Schema.FiniteFromString.pipe(Schema.check(Schema.isGreaterThan(0)))`. The browser sends strings, and the handler receives a decoded positive number. Invalid inputs (including `"0"`, non-numeric strings, or an empty name) reject with HTTP 400 and `{ "code": "INVALID_INPUT", "message": "Invalid input" }` without exposing private Schema diagnostics.
- **Try a scenario**: One-click presets (**Valid greeting**, **Invalid number**, **Zero count**, **Empty name**) populate the form and immediately submit using the currently selected composition.
- **Latest request panel**: Displays `Ready` / `Running…` / `Success` / `Failure`, `GET · <style>`, a snapshot of the submitted input, and the exact returned JSON or client-visible error. While a request is pending, conflicting controls are disabled and prior outcomes clear. Failed requests leave the last successful greeting in **Server rendering & last success** intact.
- **Composition selector**: Switches between five equivalent GET endpoints in [`src/greeting.functions.ts`](src/greeting.functions.ts):

  | Selection | Endpoint | Pattern |
  | --- | --- | --- |
  | `Effect.gen` | `getGreeting` | Sequential `yield*` |
  | `pipe + flatMap + map` | `getPipedGreeting` | Standalone `pipe`, `.pipe`, dependent Effects, pure `map` |
  | `flow + Effect.all` | `getFlowGreeting` | Composed handler function with bounded concurrency (`concurrency: 2`) |
  | `Effect.fn` | `getFnGreeting` | Named traced handler with `Effect.annotateLogs` |
  | `Effect.all + let` | `getDoGreeting` | Named results from `Effect.all` with pure `Effect.let` |

  See the [composition guide](../../docs/composition.md) for annotated snippets and guidance on choosing operators.

- **Native framework utilities**:
  - **Check browser utilities** composes `environment()` (`createIsomorphicFn`) and `browserPath()` (`createClientOnlyFn`) inside a browser Effect with no RPC, outputting `browser /`.
  - **Server redirect** calls `visitAbout({ signal })` and resolves Start's native `redirect({ to: "/about" })` inside the mounted component's Effect rather than via `useServerFn`, so leaving the page interrupts the RPC and prevents a buffered redirect from navigating later.
- **Navigation, unmount & loader cancellation**:
  - Top nav links (**Greeting** `/` and **About** `/about`) exercise client-side navigation.
  - Event-handler requests run through [`../playground/src/use-component-runner.ts`](../playground/src/use-component-runner.ts), which closes its `Scope` on unmount. Leaving `/` interrupts any pending greeting or redirect RPC; a late response arriving after unmount cannot update the greeting, update **Latest request**, or trigger navigation.
  - The `/` route loader passes `abortController.signal` to `getGreeting`, so superseding navigation cancels an in-flight loader RPC.

## Code walkthrough

1. [`vite.config.ts`](vite.config.ts) — registers `effectServerFns()` before `tanstackStart()` and sets dev/preview port `3000`.
2. [`src/effect-server-fn.ts`](src/effect-server-fn.ts) — shared factory using `Effect.runPromiseExit` and `fallbackFailure`.
3. [`src/environment.ts`](src/environment.ts) — native `createServerOnlyFn`, `createIsomorphicFn`, and `createClientOnlyFn` helpers returning lazy Effects.
4. [`src/greeting.functions.ts`](src/greeting.functions.ts) — shared input Schema, all five greeting endpoints, and `visitAbout`.
5. [`src/routes/index.tsx`](src/routes/index.tsx) — SSR loader, presets, request inspector, and unmount-scoped browser Effects.
6. [`src/routes/about.tsx`](src/routes/about.tsx) — secondary route for client navigation and redirect target.

For full API and execution details, see the [usage reference](../../docs/usage.md).
