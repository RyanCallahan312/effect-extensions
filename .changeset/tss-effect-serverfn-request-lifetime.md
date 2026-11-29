---
"@rc312/tss-effect-serverfn": minor
---

Improve request-lifetime handling, revocation guarantees, and Vite compiler execution:

- Pass an optional `AbortSignal` to `EffectMiddlewareOptions.resolve` that aborts on client disconnect or middleware revocation; requests that disconnect while `resolve` is pending now reject with interruption without waiting for configuration or acquiring the application runtime.
- Enforce handler revocation when native middleware returns without awaiting a handler call: waiting calls reject with `fallbackFailure` without cancelling the shared runtime build, and in-flight handlers are interrupted and reject with `fallbackFailure` after cleanup while preserving revocation and cleanup defects in the server-local cause.
- Track input vs. execution failure phases per invocation instead of mutating shared middleware state.
- Reimplement the `effectServerFns()` Vite plugin on Effect (`@effect/platform-node-shared` is now a runtime dependency) with cached module parsing, bounded concurrency, and preserved leading UTF-8 BOMs for accurate source offsets.
