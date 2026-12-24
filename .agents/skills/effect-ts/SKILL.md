---
name: effect-ts
description: Write, refactor, and review Effect 4 (4.2.2) TypeScript code—schemas, services, layers, domain modeling, module layout, streams, fibers, schedules, caching, config, platform I/O, HTTP, SQL, workflows, clusters, AI, MCP, RPC, CLI, Effect UI and tests—avoiding stale v3/beta APIs. Do not use for Effect v3 codebases, non-Effect TypeScript, or unrelated UI/build/linter configuration.
license: MIT
---

# Effect v4

Use installed Effect 4 patterns and the target repository's conventions.
Established package guidance still takes precedence unless the task changes it.

## Source Rule

Before guessing about an unfamiliar or unstable API, read in this order:

1. The nearest `AGENTS.md` and package-local guidance.
2. [Installed version and API changes](./references/installed-version.md).
3. `node_modules/effect/AGENTS.md` and its linked
   `ai-docs/src/` examples.
4. Source and declarations in that installed package (`src/` and `dist/`).

The root Bun catalog pins `effect@4.2.2`. Check [migration names and optional integrations](./references/installed-version.md#replace-beta-era-names) before adapting v3 or beta examples (including catchAll, either, Layer.scoped and Context.Tag).

## Implementation Order

1. **Model the domain with Effect Schema first.** Define branded `Schema.Class`
   values, tagged unions (`Schema.TaggedClass` +
   `Schema.toTaggedUnion("_tag")`), and `Schema.TaggedError` failures before
   writing behavior—even when no external parsing is needed yet. Derive types
   from schemas instead of maintaining parallel `interface` or union types.
2. **Use a service for owned I/O or state.** Follow the [factory and layer pattern](./references/services-layers.md#colocate-a-capability) to keep method requirements `R = never`.
3. **Colocate by capability.** Follow the [generated layout](./references/architecture.md#generated-slice).
4. **Decode at ingress; don't wait for ingress to model the domain.** Boundary
   decoding and domain modeling are separate decisions.

## Branch Chooser

Read only the references matching the task. Read every matching branch when a
change crosses concerns.

| Task | Reference |
|---|---|
| Version checks, beta-to-stable API names, package exports | [Effect 4.2.2 export-path map](./references/installed-version.md#effect-422-export-path-map) |
| Sorting, instant cutoffs, uniqueness, indexes and random selection | [Collections, order and time](./references/collections-order-time.md) |
| Schemas, brands, variants, errors, codecs, recursion, evolution | [Schema](./references/schema-advanced.md) |
| Services, `make` factories, Layers, colocation, `Effect.fn`, scoped workers | [Services and Layers](./references/services-layers.md) |
| Workspace boundaries, slice layout, generators, dependency direction | [Architecture](./references/architecture.md) |
| Graduation ladder, subdomains, guarded records, ports and pattern glossary | [Domain and Slice Design](./references/domain-design.md) |
| Environment or runtime configuration, `ConfigProvider` | [Config](./references/config.md) |
| Retry, repeat, polling, backoff, jitter, timeout policy | [Scheduling](./references/scheduling.md) |
| TTL caches, memoization, concurrent dedupe, request batching | [Caching](./references/caching.md) |
| Scope, resources, fibers, synchronization, bounded concurrency | [Resources and Concurrency](./references/resources-concurrency.md) |
| Streams, event sources, pagination, backpressure, consumers | [Streams](./references/streams.md) |
| Promises, callbacks, events, async iterables, native streams | [Foreign APIs](./references/foreign-apis.md) |
| `FileSystem`, `Path`, child processes, encoding, platform Layers | [Platform I/O](./references/platform.md) |
| Effect tests, virtual time, service doubles, synchronization | [Workspace testing skill](../testing/SKILL.md) · [Dual-tag test layer](./references/testing.md#stateful-test-services) |
| Effect SQL, Postgres, or Effect-native Drizzle | [SQL](./references/sql.md) |
| SQLite under Bun and Node, WAL, transactions and recovery | [SQLite](./references/sqlite.md) |
| Multiplexed subprocess requests, duplicate replies and EOF | [Subprocess protocols](./references/subprocess-protocols.md) |
| Shared RPC contracts, HTTP and WebSocket clients and servers | [RPC over HTTP](./references/rpc-http.md) |
| Contract-derived commands, flags and structured output | [CLI](./references/cli.md) |
| MCP stdio transport and tool permissions | [MCP](./references/mcp.md) |
| Browser components, kit controls, persistence and responsive layout | [Effect UI](./references/ui.md) |
| HTTP clients, Bun servers, Workers, and provider adapters | [HTTP](./references/http.md) |
| Bun entrypoints, `ManagedRuntime`, shutdown, telemetry | [Runtime and Observability](./references/runtime-observability.md) |
| Durable workflows and activities | [Workflows](./references/workflows.md) |
| Entities, sharding, cluster transport and storage | [Clustering](./references/clustering.md) |
| AI, CLI, GraphQL, RPC, HTTP API, OpenAPI, other specialized modules | [Specialized Modules](./references/specialized.md) |
| Service families, plugins, optional capabilities, stored callbacks | [Service composition and scope](./references/composition.md) |
| Atomic writes, storage and wire schemas, shared settings, HTTP errors | [Data boundaries](./references/data-boundaries.md) |
| Chat isolation, typed decisions, generated schemas, browser RPC | [AI and RPC](./references/ai-and-rpc.md) |

These last three references adapt patterns from Harry Solovay’s Effect Miami
talk ([slides](https://github.com/harrysolovay/effect-miami/blob/main/slides.md),
[recording](https://www.youtube.com/watch?v=_tSGby_q890)). Each describes what
to test at the caller's boundary. In review, identify the triggering input or
event order and the observable failure.

## Core Defaults

- Use `Effect.fn("Namespace.method")` for every Effect-returning service
  operation and exported generator operation, including zero-argument reads.
  Keep plain `Effect.gen` for local composition and factories.
- Keep decisions over known values pure; use generators to obtain inputs and
  coordinate effects, and attach timeout, retry, tracing, provisioning, and
  interruption policy with combinators.
- Compose bottom-up: schema primitives -> concrete values and `make` factories
  -> pure policies and layers. Wire cross-slice dependencies only at the
  composition root.
- For reusable policy, prefer a canonical pipeable value; treat options objects
  as convenience syntax that normalizes to it rather than as the policy algebra.
- Build and provide Layers near the runtime boundary; run Effects only at
  application, framework, script, or test edges.
- Decode unknown input once at ingress and pass validated values inward.
- Never inspect, compare, switch on, destructure, or index `_tag` at runtime.
  Use generated union matchers/predicates (`Union.match`, `Union.isAnyOf`,
  `Match.tag` + `Match.exhaustive`) or Effect's domain helpers.
- Keep expected failures in `E`. Preserve defects and interruption unless a
  named supervision boundary has a truthful policy for them.
- Make resource, Scope, and fiber ownership explicit.

## Quick Selection

| Need | Default |
|---|---|
| Named domain concept | Branded `Schema.Class` (`Schema.Class<Self, { readonly brand: unique symbol }>("id")(fields)`) |
| Anonymous shape, tool input, or fragment | `Schema.Struct` |
| Scalar identity | Checked schema, then `Schema.brand` |
| Nominal plain object (no methods) | `Schema.Opaque` |
| Domain variant | Branded `Schema.TaggedClass` in `Schema.Union([...]).pipe(Schema.toTaggedUnion("_tag"))` |
| Tagged-union membership | `Union.isAnyOf` (decoded) / `Union.guards.Tag` (unknown) |
| Tagged-union branching | `Union.match`, or `Match.tag` with `Match.exhaustive` |
| Expected failure | Branded `Schema.TaggedError` |
| Fold success and typed failure into a value | `Effect.match` |
| Branch into effects on success or typed failure | `Effect.matchEffect` |
| Keep a typed outcome as data for later decisions | `Effect.result` (defects and interruption still propagate) |
| Translate only the typed error channel | `Effect.mapError` |
| Forward a call or add tracing only | Compose directly; add `Effect.withSpan` for a tracing boundary instead of a forwarding-only `Effect.gen` |
| Unknown payload | `Schema.decodeUnknownEffect` |
| Trusted construction | `schema.make` |
| Fallible Effect construction | `schema.makeEffect` |
| Existing value | `Effect.succeed` |
| Non-throwing synchronous work | `Effect.sync` |
| Throwing synchronous API | `Effect.try` |
| Promise API | `Effect.tryPromise` with immediate error normalization |
| One callback result | `Effect.callback` |
| Many time-ordered values | `Stream` |
| Runtime settings | `Config`, installed with `ConfigProvider` at a boundary |
| Retry or polling policy | `Schedule` |
| Keyed TTL lookup dedupe | `Cache` |
| One memoized Effect | `Effect.cached` / `cachedWithTTL` |

## Repository Rules

- Use package-private source-rooted `#` imports inside `src/` (for example,
  `#billing/model`) and relative `../src/billing/billing.ts` from `test/`.
  Import other packages through their public exports.
- Add definition-site `Stream.withSpan` when the stream is a useful tracing boundary.
- Inside Effect operations, use services instead of ambient globals:
  `Config` instead of `process.env`, `HttpClient` instead of global `fetch`,
  `Clock` / `DateTime` instead of global time, and Effect sleep/delay instead of
  global timers.
- Follow [source diagnostics](./references/architecture.md#enforced-conventions) for JSON codecs, generators, imports and service boundaries.
- Use `Random` only for non-security-sensitive randomness. Use the
  `SecureRandom` service from `effect/crypto` for secure bytes, UUIDs, and
  tokens; use its `Digest` service for digests.
- Follow [foreign adapter rules](./references/foreign-apis.md) for cancellation and error normalization.
- Yield Effect-native Drizzle builders directly. Do not wrap them in Promise
  adapters.
- Use result types and typed errors for expected control flow. Do not throw from
  Effect-native domain code.

## Boundary Rules

- For boundary errors, declare `cause: Schema.Redacted(Schema.Unknown)` and
  wrap the original failure with `Redacted.make(cause)` before construction.
- Keep HTTP/framework handlers thin: decode, read context, call a service, and
  translate typed outcomes.
- Keep network/provider calls outside authoritative database transactions.
- Retry only classified transient failures and only with proven idempotency.
- Keep exhausted failures visible unless the current boundary has a real
  fallback.
- Treat persisted and remote schemas as compatibility contracts.
- Do not claim exactly-once external effects from workflow, activity, cluster,
  queue, or persistence semantics; design idempotency and reconciliation.

## Do Not

- Do not silence Effect typing with `as any`, non-null assertions, or unchecked
  casts.
- Do not split capabilities into horizontal kind folders (`schemas/`,
  `services/`, `layers/`, `types.ts`, `utils.ts`) or put pattern words
  (`*Aggregate`, `*ValueObject`, `*Specification`) in domain names.
- Do not expose open write paths (`update(id, patch: Partial<X>)` or a public
  `save(entity)`) on shared records; expose domain verbs or a guarded
  transition door.
- Do not bypass class validation with plain object spreads (`{ ...entity, x }`);
  construct a new instance (`new Entity({ id: entity.id, x })` or `Entity.make(...)`).
- Do not use cause-level recovery when typed-error recovery is sufficient.
- Do not convert interruption into an ordinary success or failure.
- Do not use `Layer.mergeAll` or `provideMerge` as blind compile fixes.
- Do not hide required credentials, persistence, transport, or authority behind
  defaulted references.
- Synchronize tests with [explicit signals](../testing/references/effect-native-and-concurrency.md#deterministic-concurrency-and-timers), not sleeps.
- Do not hand-roll TTL/in-flight caches when `Cache` fits.

## Error Recovery

| Failure | Fix |
|---|---|
| Missing or renamed Effect API (v3/beta name) | Read [Installed Version](./references/installed-version.md) and check `node_modules/effect/src/` before retrying. |
| `Schema.make` type/runtime mismatch | Module-level `Schema.make` builds a schema from an AST; construct values with `MyClass.make(...)`, `new MyClass(...)`, or `.makeEffect(...)`. |
| Scoped resource closes before service use | Remove inner `Effect.scoped` inside `Layer.effect`; the layer already owns the `Scope`. |
| `TestClock` test hangs on sleep or retry | Use `sleepWitness` to confirm registration before advancing time. See [deterministic timers](../testing/references/effect-native-and-concurrency.md#deterministic-concurrency-and-timers). |
| Effect language-service diagnostic or suggestion (`schemaNumber`, `schemaClassMissingBrand`, `floatingEffect`) | Read the typecheck output and fix the cause: use `Schema.Finite`, add the schema brand, or compose/yield the Effect. `ignoreEffectSuggestionsInTscExitCode: false` makes suggestions fail typecheck in this workspace. |
| Unstable Effect APIs | This workspace permits public APIs marked unstable in `effect` and `@effect/*`. Check the installed package exports and declarations, and use the current public subpath. |

## Validate Skill Changes

Each TypeScript fence compiles in isolation and must pass workspace Oxlint.
Ordinary examples use `src/` diagnostics and generated-library types (ES2022,
no ambient types). Explicit Bun or Node platform imports enable Bun types;
`ts test` examples live in `test/` and also have Bun types.

Mark a fence `ts test` when it contains a Vitest `it.effect` regression case alongside
the implementation it exercises. Use deterministic providers and resource
signals so tests can run without network credentials or sleeps.

From the repository root, run:

```sh
bun run check:effect-skill
```

This check typechecks and lints every fence before running the marked ones.
