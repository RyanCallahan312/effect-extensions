# Config

Contents: [Secrets](#secret-injection-and-error-masking) · [Recipes](#define-typed-recipes) · [Providers](#install-providers-at-the-boundary)

Read settings through `Config` and `ConfigProvider`, not `process.env`.

## Secret injection and error masking

Bun automatic environment loading is disabled. Pass settings explicitly to the process.

Read credentials with `Config.Redacted` and keep them wrapped in
`Schema.Redacted(Schema.String)` until the consuming adapter. Parse errors can
contain input even when the **success** value is redacted. Apply a final per-key mask after defaults or optional handling. Fail with the
key alone; never interpolate input or the provider error. If a separate typed
boundary error must retain a cause, use `Schema.Redacted(Schema.Unknown)` and
`Redacted.make(cause)`.

## Define Typed Recipes

Treat configuration as an ingress boundary: parse it near startup, then provide
a domain configuration service to business code when that improves the seam.

```ts
import { Config, ConfigProvider, Effect } from "effect"

const invalidSetting = (key: string) =>
  Config.orElse(() =>
    Config.fail(new ConfigProvider.SourceError({
      message: `Invalid configuration: ${key}`
    }))
  )

export const loadSettings = Effect.fn("Configuration.loadSettings")(function* loadSettings() {
  const apiKey = yield* Config.Redacted("API_KEY").pipe(invalidSetting("API_KEY"))

  const enabled = yield* Config.Boolean("FEATURE_ENABLED").pipe(
    Config.withDefault(false),
    invalidSetting("FEATURE_ENABLED")
  )

  return { apiKey, enabled }
})
```

Use `Config.schema` for refined values and `Config.mapEffect` for effectful
validation returning `ConfigError`. Use `Config.Redacted` for credentials and
`Config.option` when absence has domain meaning. `Config.orElse` in the example
turns parse failures into sanitized failures.

`Config.withDefault` supplies a fallback when the recipe fails because the
provider has no relevant representation. For `Config.Boolean`, this can include
empty strings normalized to absence by default, or `{}` and `[]` from
`ConfigProvider.fromUnknown`.
A relevant but invalid value such as `"bad"` still fails. If incompatible
shapes must fail, validate the structured input separately with Schema.

## Install Providers at the Boundary

The default provider reads the environment. Install or compose providers at an
application or test boundary:

- Use `ConfigProvider.fromEnv` for environment variables.
- Use `ConfigProvider.fromUnknown` for deterministic tests or parsed data.
- Pipe a provider through `ConfigProvider.constantCase` to map camelCase keys to
  `SCREAMING_SNAKE_CASE` variables.
- Use `ConfigProvider.nested` to scope a provider under a prefix.
- Use `ConfigProvider.layer` to replace the active provider.
- Use `ConfigProvider.layerAdd` for fallbacks; pass `{ asPrimary: true }` only
  when the added provider must override the current source.

```ts
import { ConfigProvider } from "effect"

const testProvider = ConfigProvider.fromUnknown({ PORT: "4000" })
export const TestConfig = ConfigProvider.layer(testProvider)

const defaults = ConfigProvider.fromUnknown({ PORT: "3000" })
export const ConfigDefaults = ConfigProvider.layerAdd(defaults)

const overrides = ConfigProvider.fromUnknown({ PORT: "5000" })

export const ConfigOverrides = ConfigProvider.layerAdd(overrides, {
  asPrimary: true
})
```

Test provider precedence explicitly rather than inferring it from Layer composition order.

Use `Config.Wrap<T>` with `Config.unwrap` for a library-style `layerConfig`
helper. Otherwise prefer a concrete layer or a domain configuration service so
tests can provide known values without exercising parsing.
