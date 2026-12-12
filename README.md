# Effect Extensions

A Bun and Turborepo workspace of Effect 4 packages.

## Packages

| Package | What it does | Guides |
| --- | --- | --- |
| [`@rc312/snowflake`](packages/snowflake) | Snowflake driver for Effect SQL and plain JavaScript, with a SQL API client and experimental Arrow connector sessions, transactions and pooling. Effect is its only peer. | [Account-free quickstart](packages/snowflake/README.md#run-the-account-free-examples) · [API](packages/snowflake/API.md) · [Roadmap](packages/snowflake/ROADMAP.md) · [Benchmarks](packages/snowflake/bench/PERFORMANCE.md) |
| [`@rc312/effect-aws-imds`](packages/effect-aws-imds) | Effect-native client for the AWS EC2 Instance Metadata Service (IMDSv2). | [Usage & API](packages/effect-aws-imds/README.md) · [Mocked CLI example](packages/effect-aws-imds/examples/instance-info/README.md) · [Changelog](packages/effect-aws-imds/CHANGELOG.md) |
| [`@rc312/effect-snowflake`](packages/effect-snowflake) | Effect 4 `effect/sql` `SqlClient` for Snowflake over Apache Arrow ADBC, with connection pooling, lossless type mapping, migrations, and an Arrow surface. | [Usage & API](packages/effect-snowflake/README.md) · [Examples & live E2E](packages/effect-snowflake/examples/README.md) · [Changelog](packages/effect-snowflake/CHANGELOG.md) |
| [`@rc312/tss-effect-serverfn`](packages/tss-effect-serverfn) | Typed Effect execution and safe failure boundaries for TanStack Start server functions. | [Quick start](packages/tss-effect-serverfn/README.md) · [Usage](packages/tss-effect-serverfn/docs/usage.md) · [Composition](packages/tss-effect-serverfn/docs/composition.md) · [Examples](packages/tss-effect-serverfn/examples/README.md) · [Browser E2E](packages/tss-effect-serverfn/e2e/README.md) · [Development](packages/tss-effect-serverfn/docs/development.md) · [Changelog](packages/tss-effect-serverfn/CHANGELOG.md) |

Package-specific docs, examples, and tests live inside each package directory.

## Requirements

- **Bun** `1.3.13` (`packageManager` in `package.json`)
- **Node.js** `22.19.0` or newer

## Credential-free local workflow

Default workspace checks run locally without AWS or Snowflake credentials (unit tests and example harnesses use fakes and local mocks):

```sh
bun install          # installs dependencies and runs the Effect tsgo TypeScript patch
bun run check        # lint, typecheck, and test all workspaces
bun run build        # build all workspaces via Turbo
bun run dev          # run workspace watchers and example dev servers
bun run format       # apply formatting and safe lint fixes (alias: bun run fix)
```

You can also run individual stages with `bun run lint`, `bun run typecheck`, and `bun run test`.

### Opt-in E2E suites

- **TanStack Start browser E2E (local, credential-free):** builds the `@rc312/tss-effect-serverfn` examples and runs Playwright against Vite dev and preview servers. Requires installing Chromium once; see [`packages/tss-effect-serverfn/e2e/README.md`](packages/tss-effect-serverfn/e2e/README.md).
  ```sh
  bun run test:e2e
  ```
- **Snowflake live E2E (opt-in, requires credentials & native driver):** runs against a real Snowflake account, database, schema, and warehouse. Ordinary `bun run test` never connects. See [Snowflake live E2E setup](packages/effect-snowflake/examples/README.md#live-e2e-checks).
  ```sh
  bun run test:e2e:snowflake
  ```

## Workspace structure

- `packages/*` — published libraries.
- `packages/*/examples/*` — private Bun workspaces exercising built package exports.
- Root config — shared linting/formatting (`ultracite`, `oxlint`, `oxfmt`), Turbo pipeline, and TypeScript solution config. Add a project reference to [`tsconfig.json`](tsconfig.json) when adding a new package.

### Codex worktrees

[`.codex/environments/environment.toml`](.codex/environments/environment.toml) defines the shared Codex worktree environment. Its setup script runs `bun install --frozen-lockfile` (including the `prepare` hook) and exposes **Dev**, **Check**, and **Build** actions. Bun and Node.js must be installed on the host at the versions above.

## Releases

Packages are versioned and published manually with Changesets (nothing publishes automatically on push):

1. `bun run changeset` — record a changeset and commit it with your change.
2. `bun run version-packages` — consume changesets, bump versions, and update changelogs, then run `bun install` to refresh `bun.lock`.
3. `bun run release` — checks and builds the workspace, tests the packed Snowflake driver with its exact minimum peer versions, then publishes through Changesets.

See [`.changeset/README.md`](.changeset/README.md) for the full authoring, check, versioning, and publishing workflow.
