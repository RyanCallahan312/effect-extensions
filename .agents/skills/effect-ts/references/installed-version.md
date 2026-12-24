# Installed Effect 4 API Reference

Read this before version-sensitive work or adapting beta examples. Resolve paths
below from the repository root, not from this reference directory.

## Effect 4.2.2 Export-Path Map

| Need | Public import |
| --- | --- |
| Ordinary schema constructors and codecs | `import { Schema } from "effect"` or `import * as Schema from "effect/Schema"` |
| Variants, models and compilers | `effect/schema` exports `VariantSchema`, `Model`, `SchemaCompiler`, `SchemaAOTCompiler` and `SchemaJITCompiler`. Lowercase is valid here; it is a different entry point. |
| Database statements and row codecs | `SqlClient`, `SqlSchema` from `effect/sql` |
| Shared procedure contracts and transports | `Rpc`, `RpcGroup`, `RpcClient`, `RpcServer`, `RpcSerialization` from `effect/rpc` |
| HTTP request, client and server adapters | `HttpClient`, `HttpRouter`, `HttpServer` from `effect/http` |
| CLI parsing and dispatch | `Command`, `Flag` from `effect/cli` |
| AI tools and MCP | `Tool`, `Toolkit`, `McpProtocol`, `McpServer` from `effect/ai` |
| UI logic | `Component`, `Command`, `Subscription`, `UiSchema` from `effect/ui` |
| HTML host and subscriptions | `Html`, `BrowserHost`, `HtmlSubscription` from `effect/ui/html` |
| Headless controls | `Button`, `Dialog`, `ToggleGroup` from `effect/ui/kit` |

## Verify the Target

- Installed and locked: `effect@4.2.2`, `@effect/vitest@4.2.2`, `@effect/platform-bun@4.2.2`.
- The root installs `@effect/platform-bun` for Bun apps and scripts. Declare it
  in apps that import it; keep pure libraries dependent on `effect` alone.
- Runtime and test runner: `bun@1.5.0` and `vitest@5.1.2`.
- Lint, parse, and format: `oxlint@1.99.0` (type-aware via `tsrs-lint` from `tsrs@7.1.0`),
  `@rc312/oxlint-rules@0.4.0`, `oxc-parser@0.164.0`, `ultracite@8.4.1`, and `oxfmt@0.84.0`.
- The libraries use `catalog:effect` for development and retain published peer ranges.
  The root `package.json` pins it to exactly `4.2.2`.
- Source root: `node_modules/effect/src/`.
- Documentation index: installed `effect/AGENTS.md`; examples: `effect/ai-docs/src/`.
- Public exports: installed `effect/package.json`; declarations: `effect/dist/`.
- Compiler: `tsrs@7.1.0` with `@effect/tsgo@0.79.0`. Installation runs
  `effect-tsgo patch --tsrs --no-typescript` via the root `prepare` script.
  Use `bun run typecheck` to select the patched compiler.

```sh
bun -e 'console.log((await Bun.file("node_modules/effect/package.json").json()).version)'
```

Follow the [source priority](../SKILL.md#source-rule): package guidance can be stricter than installed examples, and upstream main may describe a different release.

## Replace Beta-Era Names

| Earlier API names | Installed 4.2.2 equivalents |
| --- | --- |
| Schema.TaggedErrorClass | `Schema.TaggedError<Self, { readonly brand: unique symbol }>()("Tag", fields)` |
| SchemaTransformation.transformOrFail | `SchemaTransformation.transformEffect` |
| Schedule.both / Schedule.either | `Schedule.max([...])` / `Schedule.min([...])` |
| Schedule.take(n) | `Schedule.upTo({ times: n })` |
| Config.string / Config.boolean / Config.redacted | `Config.String` / `Config.Boolean` / `Config.Redacted` |
| Config.mapOrFail | `Config.mapEffect` (return a `ConfigError` on failure) |
| effect/unstable/http | `effect/http` |
| effect/unstable/httpapi | `effect/http-api` |
| effect/unstable/sql | `effect/sql` |
| effect/unstable/rpc | `effect/rpc` |
| effect/unstable/workflow | `effect/workflow` |
| effect/unstable/cluster | `effect/cluster` |
| effect/unstable/ai | `effect/ai` |

Use this table for migration only; do not copy the old column into new code.
`Schedule.max` continues while all schedules continue and uses the slowest
delay; `min` continues while any continues and uses the fastest. They accept an
array, not the old binary pipeable shape. Schedule callbacks such as `map`,
`modifyDelay`, `tap`, and `while` receive metadata. Read `input`, `output`, and
`duration` from it rather than using old positional callback arguments.

```ts
import { Effect, Schema } from "effect"

export class InvalidName extends Schema.TaggedError<InvalidName, {
  readonly brand: unique symbol
}>()("InvalidName", {
  message: Schema.String
}) {}

export const validateName = Effect.fn("User.validateName")(function* validateName(name: string) {
  if (name.length === 0) {
    return yield* new InvalidName({ message: "Name must not be empty" })
  }

  return name
})
```

## Optional Integrations

Optional platform, SQL-driver, Drizzle, AI-provider, and OpenTelemetry packages
are not implied by installing `effect`. Check their presence and compatible
versions before recommending imports or Layers.
