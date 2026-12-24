# Runtime and Observability

Run effects at process or framework boundaries, not in domain logic or services.

## Choose

- Use `BunRuntime.runMain(program)` from `@effect/platform-bun` for process
  entrypoints, including the skill validators.
- Use `BunRuntime.runMain(Layer.launch(AppLive))` for a long-running Layer
  application whose scope should live for the process.
- Use one `ManagedRuntime.make(AppLive)` for repeated framework callbacks;
  execute requests through it and dispose it during framework shutdown.
- In workspace package tests, return the effect to `it.effect` or `it.live`.
  See the [testing skill](../../testing/SKILL.md) for runner boundaries.

## Rules

- [Compose layers](./services-layers.md#build-and-compose-layers) once and follow the [repository rules](../SKILL.md#repository-rules) for platform services and randomness.
- Pair named `Effect.fn` operations with `Stream.withSpan("Domain.stream")` on lazy pipelines at tracing boundaries.
- Annotate spans and logs with stable, bounded domain identifiers. Redact
  credentials, tokens, personal data, and unbounded request or response bodies.

## Do not

- Do not impose application tracing or runtime ownership on library consumers.

Use `effect/observability` for built-in Otlp modules. `@effect/opentelemetry`
is not installed here; do not assume its exporter Layers are available. Verify
existing application setup before introducing a second telemetry pipeline.

Pinned starting points:

- `node_modules/effect/src/ManagedRuntime.ts`
- `node_modules/effect/src/observability/`
