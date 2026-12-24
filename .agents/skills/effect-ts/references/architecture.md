# Workspace architecture

Contents: [Workspaces](#workspaces-and-dependency-direction) · [Generated slice](#generated-slice) · [Enforced conventions](#enforced-conventions) · [Module boundaries](#verify-module-boundaries)

## Workspaces and dependency direction

The [workspace](../../../../README.md#workspace-structure) has publishable libraries under
`packages/*` and private example workspaces under `packages/*/examples/*`.
Libraries own their public exports, declarations, package tests and release metadata.
Use public exports across workspace boundaries. Keep the Playwright configuration and
specs with the server-function adapter. Both Vite examples depend on the private
playground package for shared styles and the component runner. Tag executable
examples as `app` so no workspace can depend on them.

Pin tool versions in the root Bun catalogs (`effect`, `typescript`, `quality`,
`tooling`, `testing`). Declare imports in the consuming workspace. Preserve
published peer ranges separately from development pins. Add buildable libraries
to the root project references and run `bun install` after manifest changes.

## Generated slice

Use this layout when adding a capability by hand. The starter generators are
not installed in Effect Extensions.

```text
src/
  index.ts             public package facade; exports from #billing/billing
  billing/
    model.ts           Invoice and InvalidInvoice schemas, pure transitions
    service.ts         make, InvoiceService and its layer
    billing.ts         named exports and currentInvoice accessor
test/
  architecture.test.ts package graph check for the slice
  billing.test.ts      replacement behavior and seeded property
```

- Use source-rooted `#billing/model.ts` and `#billing/service.ts` inside `src/`
  (`strict/prefer-source-imports`). Import `../src/billing/billing.ts` from
  the package test. Keep leaves independent of their own public entry.
- `strict/no-incidental-facade` lists package `src/index.ts` entries and deliberate entry points in
  `allowedFacades`. Keep exports selective. A slice entry owns its public
  accessors; avoid extra files that only forward imports.
- Keep schema values and pure predicates in the model. Add internal modules
  when a distinct lifetime or dependency warrants the split. For a dependency
  cycle, move the needed contract to its consumer and supply the implementation
  at the app boundary. A single callback can suffice for a narrow port.
- For a shared record, give one service authority over admission and persistence.
  Expose named transitions, rebuild validated field groups through their owners,
  and serialize the read/check/write sequence. A layer-local lock only protects
  callers sharing that instance; use storage-level concurrency control across
  processes. Never expose arbitrary partial updates. See [Domain and Slice Design](./domain-design.md) for the graduation ladder, subdomain organization, guarded field groups, and port-inversion patterns.

## Enforced conventions

- Derive shapes from schemas or factories (`strict/no-handwritten-object-type`).
  Follow the [service factory and operation naming rules](./services-layers.md).
- `strictEffectProvide` applies to `packages/*/src/**`. Return requirements to
  consumers, compose layers with `Layer.provide`, and provide the application
  graph at the runtime boundary.
- In `src/`, `strict/no-node-builtins`, `no-console`, `node/no-process-env`
  and restricted imports exclude Node built-ins, global console calls,
  direct environment reads and test dependencies. Use platform services,
  Effect logging and `Config`. For line comments, `strict/no-comment` requires
  rationale: `// Why:`, `// Invariant:`, `// Safety:` or `// Compat:`.
- The `src/` compiler rules ban `JSON.parse` and `JSON.stringify` (`globalJson`,
  `globalJsonInEffect`), `async` functions (`asyncFunction`), and `Effect.Do`
  (`effectDoNotation`). Use `Schema.fromJsonString` for JSON codecs and
  `Effect.gen` or `Effect.fn` for composition.
- When translating an error, retain the original as `cause`
  (`require-cause-when-narrowing`). Bound retries (`no-unbounded-retry`).
- Use decoded domain types, or `Schema.Json` for arbitrary JSON, rather than
  `unknown` parameters or results (`no-unknown-parameters`, `no-unknown-returns`).
  Model finite names with `Schema.Literals` and match exhaustively
  (`no-name-comparison`). Use `Duration` for intervals and `DateTime.Utc` for
  instants (`no-raw-time`).
- Yield services from context instead of passing them as arguments
  (`no-service-parameters`). Stream large inputs with `fs.stream(path)`
  rather than buffering the whole file (`stream-large-files`).
- At app entrypoints prefer structured logs (`Logger.consoleJson` with
  `Logger.layer`) and, when exporting telemetry, the built-in OTLP modules in
  `effect/observability`. The generated starter wires Bun services only;
  configure exporters and their shutdown in the app, not a library.
  See [runtime and observability](./runtime-observability.md).

## Verify module boundaries

Run `bun run boundaries` after workspace changes and check the built entry points
with `bun run test`. See [module graph checks](../../testing/references/effect-native-and-concurrency.md#module-graph-tests).
