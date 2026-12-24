---
name: testing
description: Effect testing methodology for this workspace. Use whenever designing, writing, debugging, or reviewing tests, reproducing bugs, testing concurrency/timers/schemas/capabilities, or choosing verification gates before handoff. Do not use for copy-only edits or pure Effect refactors with no test changes (use effect-ts).
---

# Testing Methodology

Prove caller-visible behavior at the smallest layer capable of rejecting a plausible wrong implementation:

- **Independent expectations:** Derive expected outcomes from domain rules or an independent reference model, not production helpers or mirrored branches.
- **Reproduce before fixing:** Confirm a failing assertion on unchanged production first (a deterministic barrier for a race, or a targeted property/boundary check).
- **Regression value:** Keep a test only when it guards a realistic regression that types, Effect Schemas, Oxlint (zero suppressions), and existing properties miss. Extend an existing property or table before adding another example test, and avoid brittle snapshots or tautological assertions.

## Proof-Layer Router

| Promise or risk | Start with | Reference |
| --- | --- | --- |
| Wire formats, schema validation, domain invariants | `TestSchema.Asserts`, seeded properties | [Schemas and properties](./references/effect-native-and-concurrency.md#schemas-and-properties) |
| Admission races, retries, timers, cancellation | `Deferred`, `Latch` and `TestClock` | [Concurrency and timers](./references/effect-native-and-concurrency.md#deterministic-concurrency-and-timers) |
| Capability failures and isolation | `Layer` doubles and scoped temporary directories | [Capability boundaries](./references/effect-native-and-concurrency.md#capability-boundaries) |
| Real client/server integration and parallel listeners | Ephemeral loopback ports and scope-owned servers | [Capability boundaries](./references/effect-native-and-concurrency.md#capability-boundaries) |
| Module cycles and slice isolation | `bun run boundaries` and built package imports | [Module graph](./references/effect-native-and-concurrency.md#module-graph-tests) |

See the [shared harness](./references/effect-native-and-concurrency.md#shared-test-harness) for intentional warnings and scope-owned log capture.

## Verification boundaries

Use the [workspace verification commands](../../../AGENTS.md#verification--completion-criteria), starting with the narrowest proof. Build before package contracts that read `dist/`. Keep Turbo's cache warm during iteration and run the cached `bun run check` for final verification.

Reserve Turbo `--force` (or `TURBO_FORCE=true`) for build-graph changes or cache invalidation; it is not routine verification. When defining or reporting verification benchmarks, name the mode explicitly and do not mix them: forced (`--force`, ignores cache), cold (empty cache and no existing build outputs), existing builds (build outputs present), or cached check (`bun run check` reusing cache hits). A forced run can still have warm compiler artifacts. Record the exact command, initial outputs, cache hits and concurrency so repeated runs are comparable.

Type-aware Oxlint (`tsrs-lint` from `tsrs`) runs alongside the [package test rules](../../../tools/oxlint-package-tests.ts). Check [runner and enforcement](./references/effect-native-and-concurrency.md#runner-and-enforcement) before changing fixtures.
