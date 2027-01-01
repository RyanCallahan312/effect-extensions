# @rc312/tss-effect-serverfn

## 0.3.5

### Patch Changes

- 004ffa4: Update the Node platform integration shipped with the Vite plugin to 4.2.3 and align the minimum supported Effect version with it.

## 0.3.4

### Patch Changes

- 593a44e: Support Babel 8 in the Vite plugin and retain compatibility with Babel 7.29.7 and later 7.x releases. Resolve quoted factory re-exports and parse generic TypeScript functions without treating them as JSX. Reassigned builder bindings still fail compilation. Resolve each dependency once per transform, retry failed parses, and bound the plugin's cache of parsed modules. Use Babel's own syntax tree helpers to keep compiler types aligned. Support React Start 1.169.0, Router Core 1.171.36, and Vite 8.0.0 or later in their respective major versions.
- bc0ecaa: Build both libraries against Effect 4.2.2 and resolve internal imports through each package's published JavaScript and declarations. The existing public entry points are unchanged.
- 02c44da: Reduce per-request work by reusing schema decoders and guards, sharing successful server module imports outside hot reload, and releasing the disconnect listener directly when middleware finishes. Runtime lookup, input decoding, cancellation, and failure reporting remain request-local. Keep the server's diagnostic schema out of generated browser bundles.
- 8f1e497: Verify that cancellation in development and preview closes the request scope exactly once. Concurrent RPCs preserve each caller’s original `Accept-Encoding` header and ordinary preview requests retain their compression behavior.
- ffeee66: Use Effect 4.2.2 or later in the 4.x series to match the Node platform integration shipped with the Vite plugin.

## 0.3.3

### Patch Changes

- 8f1e497: Fix cancellation of pending Start server functions in Vite preview by bypassing response compression for RPCs. The native Promise API is unchanged.

## 0.3.2

### Patch Changes

- 5586e25: Raise the minimum supported Effect version to 4.2.1 and update the Effect Node platform and Vitest integrations to 4.2.1.

## 0.3.1

### Patch Changes

- 81894ec: Raise the minimum supported Effect version to 4.2.0 and update the Effect Node platform and Vitest integrations to 4.2.0.

## 0.3.0

### Minor Changes

- 5ba34b7: Improve request-lifetime handling, revocation guarantees, and Vite compiler execution:

  - Pass an optional `AbortSignal` to `EffectMiddlewareOptions.resolve` that aborts on client disconnect or middleware revocation; requests that disconnect while `resolve` is pending now reject with interruption without waiting for configuration or acquiring the application runtime.
  - Enforce handler revocation when native middleware returns without awaiting a handler call: waiting calls reject with `fallbackFailure` without cancelling the shared runtime build, and in-flight handlers are interrupted and reject with `fallbackFailure` after cleanup while preserving revocation and cleanup defects in the server-local cause.
  - Track input vs. execution failure phases per invocation instead of mutating shared middleware state.
  - Reimplement the `effectServerFns()` Vite plugin on Effect (`@effect/platform-node-shared` is now a runtime dependency) with cached module parsing, bounded concurrency, and preserved leading UTF-8 BOMs for accurate source offsets.

## 0.2.1

### Patch Changes

- 56e4c81: Raise the minimum supported Effect version to 4.1.7 and update Effect's Vitest integration to 4.1.7.

## 0.2.0

### Minor Changes

- Upgrade Effect support to 4.1.2 and require Node.js 22.19 or newer to match Effect's runtime requirements.

  Effect 4.1 promotes typed failures to defects when combined with cleanup defects.

## 0.1.0

### Minor Changes

- e732bfc: Implement typed TanStack Start Effect handlers, runner middleware, safe failure boundaries, validation and observation helpers, and server-only failure provenance hooks.

  Guard failure inspection, align composed runner inference with execution order, bound request-owned reporting, and expose original setup causes through server-only diagnostics.
