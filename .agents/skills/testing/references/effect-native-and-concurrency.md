# Effect-Native, Concurrency & Capability Testing

## Runner and enforcement

Use workspace Vitest configurations and the package entry-point contracts. Run Playwright through the owning package after building the examples.

- **Runner choice:** Use `it.effect` by default (provides `Scope.Scope`, `TestClock`, and `TestConsole`), `it.live` only when real OS/process/filesystem/git I/O is the contract under test, and plain `it` / `test` for synchronous pure logic.
- **Built-in scopes:** Both `it.effect` and `it.live` already provide `Scope.Scope`; open an inner `Effect.scoped` only when closing that narrower lifetime mid-test is itself an observed event (such as proving temp-file cleanup or handle teardown before test exit).
- **Per-test layers:** Use `it.layer(..., { buildPerTest: true })` instead of repeating `.pipe(Effect.provide(runtime))` in every test.
- **Package test rules:** [oxlint-package-tests](../../../../tools/oxlint-package-tests.ts) covers `packages/*/test/**`, including helpers. Avoid `vi` patching (spies, mocks, hoisting, environment stubs, timer controls) and writes to `process.env`, including in `*.oracle.ts`.
- **Runner and scope:** Outside `*.oracle.ts`, return effects to the runner. Manual `Effect` and `ManagedRuntime` runners, including aliases and `run*With` variants, and redundant outer `Effect.scoped` or `Effect.scopedWith` are rejected.
- **Replayable properties:** Outside `*.oracle.ts`, supply a static `{ arbitrary: { seed: 42 } }` as the fourth argument to Vitest property registrations (including `it.effect.prop` and `it.live.prop`), or `{ seed: 42 }` as the third argument to `checkProperty` or `Arbitrary.checkEffect`. For reproducible samples, pass `{ seed: 42 }` as the second argument to `Arbitrary.sampleEffect`.
- **Error-channel assertions:** Assert the specific tagged error class/tag (`Predicate.isTagged`), structured fields, and `Redacted.isRedacted(error.cause)` for sensitive causes rather than generic failure or `.message` checks.


## Shared test harness

Use the owning package's fixtures and the injected runtime. Capture intentional log
events with a test logger and assert their exact contents. Unexpected diagnostics,
stderr and skipped tests fail the completion criteria.

## Schemas and properties

Use `TestSchema.Asserts` to check decoding and encoding independently. Generate
inputs with Effect Arbitrary and record the seed and shrunk failure for replay.
Check the wire representation as well as the decoded type.

## Deterministic concurrency and timers

Coordinate admission and teardown with Deferred, Latch and scoped fibers.
Wait for the operation to register its timer before advancing TestClock.
Assert interruption and finalization separately, including a late completion.

## Capability boundaries

Use Layer doubles for capabilities. Scope temporary directories, runtimes and
listeners with acquire/release. Bind loopback servers to port zero and await
readiness before sending the first request. Use the real client for transport,
abort and response-body tests.

## Module graph tests

Run `bun run boundaries` and the package entry-point contracts. Check that built
exports resolve in Node and that browser chunks exclude server implementations.
