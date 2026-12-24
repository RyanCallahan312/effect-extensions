# Browser end-to-end tests

Playwright tests for `@rc312/tss-effect-serverfn` run in Chromium against both [example apps](../examples/README.md) in Vite dev and production preview modes.

## Run

From the **repository root**:

```sh
bun install --frozen-lockfile
bun run --cwd packages/tss-effect-serverfn playwright install chromium
bun run test:e2e
```

Root `bun run test:e2e` builds `@rc312/tss-effect-serverfn`, `@example/basic`, and `@example/services` via Turbo, then runs `playwright test` from `packages/tss-effect-serverfn`.

Playwright manages four isolated servers (`reuseExistingServer: false`, configured in [`../playwright.config.ts`](../playwright.config.ts)). If ports `4310`–`4313` are already in use, startup fails fast instead of testing another server.

| Project | App | Server command | Base URL | Specs |
| --- | --- | --- | --- | --- |
| `basic-dev` | `examples/basic` | `vite dev` | `http://127.0.0.1:4310` | `basic.spec.ts`, `request-lifetime.spec.ts` |
| `basic-preview` | `examples/basic` | `vite preview` | `http://127.0.0.1:4311` | `basic.spec.ts`, `request-lifetime.spec.ts` |
| `services-dev` | `examples/services` | `vite dev` | `http://127.0.0.1:4312` | `services.spec.ts`, `request-lifetime.spec.ts` |
| `services-preview` | `examples/services` | `vite preview` | `http://127.0.0.1:4313` | `services.spec.ts`, `request-lifetime.spec.ts` |

## What the suite covers

- **[`basic.spec.ts`](basic.spec.ts)**:
  - A live POST cancelled through Start's Promise API. A separate GET checks the original encoding header, request disconnect, downstream abort and one completed scope finalizer without intercepting the POST.
  - Initial SSR with JavaScript disabled (server-rendered greeting and disabled controls pre-hydration).
  - Hydration, real GET RPCs, encoded string-to-number decoding, and all five composition styles (`gen`, `pipe`, `flow`, `fn`, `do`) including piped Schema rejection and recovery.
  - Preset scenarios, pending UI state (disabling conflicting controls and hiding prior outcomes), mobile viewport visibility without horizontal overflow.
  - Invalid-input HTTP 400, sanitized `INVALID_INPUT` payloads (no private diagnostics), and recovery on subsequent valid calls.
  - Client-side navigation, native server redirect, and proof that an unmounted redirect cannot navigate after a late response arrives.
  - Browser-only `createClientOnlyFn` and `createIsomorphicFn` Effects executing with zero RPCs.
  - Test-probe and fixture cleanup invariants.
- **[`services.spec.ts`](services.spec.ts)**:
  - Scenario presets and manual mutations covering successful saves, invalid input (HTTP 400 / `INVALID_INPUT`), approved `NoteMissing` errors, sanitized defects (`INTERNAL` / `Something went wrong`), and `catchTag` recovery (`Skipped missing note`).
  - `ManagedRuntime` state persistence across loader invalidation, fresh SSR GET, and page reload; failed and skipped requests leave saved state unchanged.
  - `catchTag` does not swallow Schema rejections or defects.
  - Mobile viewport visibility without horizontal overflow.
  - Private service code (`example/Notes`, `services-private-diagnostic`) is absent from JavaScript delivered to the browser.
- **[`request-lifetime.spec.ts`](request-lifetime.spec.ts)** (runs on all four projects):
  - Unmounting `/` interrupts pending greeting/rename RPCs before a late response can update the route or invalidate the router.
  - Superseding navigation aborts the `/` route loader RPC (`net::ERR_ABORTED`).
  - Scoped RPC probe teardown, response-body draining, and handle disposal semantics.
- **[`fixtures.ts`](fixtures.ts) & [`hold-next-rpc.ts`](hold-next-rpc.ts)**:
  - Auto-enabled `browserErrors` fixture fails any test on unhandled `pageerror` events or console hydration mismatches.
  - Scoped Effect `run` fixture interrupts pending test fibers on teardown.
  - Playwright runs two workers with no retries. Each services project uses one worker because its two spec files mutate the same note. Tests use fresh browser contexts against real servers with no fixed sleeps.

These browser tests complement the package unit, compiler-lowering, boundary, observability, and type tests described in [`docs/development.md`](../docs/development.md).

## Debugging

Pass Playwright flags through the root script (or run directly inside `packages/tss-effect-serverfn` after building to skip the Turbo build step):

```sh
# From repository root (rebuilds examples first)
bun run test:e2e --project=basic-dev
bun run test:e2e --project=services-preview --headed

# Use existing builds
bun run --cwd packages/tss-effect-serverfn test:e2e --project=basic-dev -g "unmount"
bun run --cwd packages/tss-effect-serverfn playwright show-report
```

Failures retain screenshots (`only-on-failure`) and traces (`retain-on-failure`) in `packages/tss-effect-serverfn/test-results/`, and the HTML report is written to `packages/tss-effect-serverfn/playwright-report/`. Generated artifacts are ignored by Git.
