# Browser end-to-end tests

Playwright tests for `@rc312/tss-effect-serverfn` run in Chromium against both [example apps](../examples/README.md) in Vite dev and production preview modes.

## Run

From the **repository root**:

```sh
bun install --frozen-lockfile
bun run --cwd packages/tss-effect-serverfn playwright install chromium
bun run test:e2e
```

The root script builds the adapter and both examples through Turbo. The [launcher](run.ts) forwards CLI flags to Playwright and returns its exit status. Run `bun run test:full` for the browser projects alongside coverage, isolated npm consumers, lint, type checking and package builds.

Each of the four [projects](../playwright.config.ts) has one worker. Its [Effect fixture](application.ts) starts Vite on loopback, reads the actual listening address and closes the server at worker teardown. Vite selects an available port. No fixed ports or pre-existing servers are required.

| Project | App | Mode | Specs |
| --- | --- | --- | --- |
| `basic-dev` | `examples/basic` | Development | `basic.spec.ts`, `request-lifetime.spec.ts` |
| `basic-preview` | `examples/basic` | Production preview | `basic.spec.ts`, `request-lifetime.spec.ts` |
| `services-dev` | `examples/services` | Development | `services.spec.ts`, `request-lifetime.spec.ts` |
| `services-preview` | `examples/services` | Production preview | `services.spec.ts`, `request-lifetime.spec.ts` |

## What the suite covers

- **[`basic.spec.ts`](basic.spec.ts)**:
  - A live POST cancelled through Start's Promise API. A separate GET checks the original encoding header, request disconnect, downstream abort and one completed scope finalizer without intercepting the POST. The test also verifies that Start reports exactly one server-side abort.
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
  - Tests within a project run serially against the same app in fresh browser contexts. Each services project owns its own note. Retries are disabled. The [diagnostics reporter](diagnostics.ts) fails the run for a skipped test or unexpected worker stderr.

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
