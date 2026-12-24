# Services example (`@example/services`)

An in-memory notes app backed by one application-owned `ManagedRuntime` and a `Context.Service` / `Layer` backed by `Ref`, demonstrating stateful mutations, loader invalidation, approved public errors, sanitized defects, `catchTag` recovery, and request cancellation.

## Run

From the **repository root**:

```sh
bun install --frozen-lockfile
bun run build
bun run --cwd packages/tss-effect-serverfn/examples/services dev
```

Open http://localhost:3001. No database or credentials are required.

To serve the production build on the same port (rebuild after changes):

```sh
bun run --cwd packages/tss-effect-serverfn/examples/services preview
```

To typecheck this app alone:

```sh
bun run --cwd packages/tss-effect-serverfn/examples/services typecheck
```

## What to try in the UI

- **In-memory service state & SSR**: The `/` loader reads note `1` (initially `"First note"`) via `getNote`. Saving a new title mutates the `Ref` in `Notes.layer` and calls `router.invalidate({ sync: true })`. The updated title persists across page reloads and fresh SSR requests to the same server process, and resets on server restart or HMR runtime replacement.
- **Try a scenario**: One-click buttons fill **Note ID** and **Title**, set **Recover missing notes with catchTag** explicitly, and send a real POST RPC:

  | Preset | Input | Recovery | Endpoint | Client-visible result |
  | --- | --- | --- | --- | --- |
  | **Successful save** | `id: "1"`, `title: "Saved from a preset"` | Off | `renameNote` | `{ "saved": true, "title": "Saved from a preset" }`; updates saved title |
  | **Invalid input** | `id: "1"`, `title: ""` | Off | `renameNote` | HTTP 400, `{ "code": "INVALID_INPUT", "message": "Invalid input" }` |
  | **Missing note** | `id: "missing"`, `title: "Missing note example"` | Off | `renameNote` | Approved `NoteMissing`: `{ "_tag": "NoteMissing", "message": "Note does not exist" }` |
  | **Server defect** | `id: "1"`, `title: "crash"` | Off | `renameNote` | Deliberate defect sanitized to `{ "code": "INTERNAL", "message": "Something went wrong" }` |
  | **Recover missing note** | `id: "missing"`, `title: "Recovery example"` | On | `renameNoteIfPresent` | Success `{ "saved": false, "title": null }` (`Skipped missing note`) |

- **Typed recovery with `catchTag`**: Enabling **Recover missing notes with catchTag** routes the form to `renameNoteIfPresent`, which turns `NoteMissing` into a successful `{ saved: false, title: null }` response. Schema rejections (empty title) and defects (`"crash"`) still reject. See [pipe service work and recover a business error](../../docs/composition.md#pipe-service-work-and-recover-a-business-error).
- **Latest request vs. saved state**: **Current service state** displays the persisted title separately from **Latest request** (which shows `Ready` / `Running…` / `Success` / `Failure`, `POST · renameNote` or `POST · renameNoteIfPresent`, submitted input, and exact client-visible JSON), so failed or skipped requests are never mistaken for mutations. Private diagnostics (such as `services-private-diagnostic`) never reach the browser.
- **Unmount & loader cancellation**:
  - Mutations run through [`../playground/src/use-component-runner.ts`](../playground/src/use-component-runner.ts). Leaving the page interrupts a pending rename so a late reply cannot refresh the router or update **Latest request**; a rename already applied on the server is not rolled back.
  - The `/` loader passes `abortController.signal` to `getNote`, so a superseding navigation cancels a pending read.

## Runtime lifecycle

[`src/runtime.server.ts`](src/runtime.server.ts) creates one `ManagedRuntime` from `Notes.layer`, re-exports `NoteMissing as publicError`, and disposes the runtime on Vite HMR (`import.meta.hot.dispose(() => runtime.dispose())`). Production apps with resourceful Layers should also await `runtime.dispose()` in their deployment host's shutdown hook after draining active requests.

## Code walkthrough

1. [`src/notes.server.ts`](src/notes.server.ts) — `Notes` `Context.Service`, `Layer.effect`, `Ref` state, `NoteMissing`, and the deliberate `"crash"` defect.
2. [`src/errors.ts`](src/errors.ts) — `Schema.TaggedError` definition for `NoteMissing`.
3. [`src/runtime.server.ts`](src/runtime.server.ts) — shared `ManagedRuntime`, `publicError` export, and HMR disposal.
4. [`src/effect-server-fn.ts`](src/effect-server-fn.ts) — `createEffectMiddleware` lazily loading `runtime.server.ts` via `createServerOnlyFn`.
5. [`src/notes.functions.ts`](src/notes.functions.ts) — `getNote`, `renameNote` (`flow` + `Effect.fn` with `tap` / `flatMap` / `map`), and `renameNoteIfPresent` (`catchTag`).
6. [`src/routes/index.tsx`](src/routes/index.tsx) — loader with `abortController.signal`, presets, mutation flow, and loader invalidation.
7. [`vite.config.ts`](vite.config.ts) — `effectServerFns()` before `tanstackStart()` on port `3001`.

See [application services](../../docs/usage.md#application-services) and [public errors](../../docs/usage.md#public-errors) in the usage reference for more detail.
