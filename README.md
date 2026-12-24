# Effect Extensions

A Bun and Turborepo workspace of Effect 4 packages.

## Packages

| Package | What it does | Guides |
| --- | --- | --- |
| [`@rc312/effect-aws-imds`](packages/effect-aws-imds) | Effect-native client for the AWS EC2 Instance Metadata Service (IMDSv2). | [Usage & API](packages/effect-aws-imds/README.md) · [Mocked CLI example](packages/effect-aws-imds/examples/instance-info/README.md) · [Changelog](packages/effect-aws-imds/CHANGELOG.md) |
| [`@rc312/tss-effect-serverfn`](packages/tss-effect-serverfn) | Typed Effect execution and safe failure boundaries for TanStack Start server functions. | [Quick start](packages/tss-effect-serverfn/README.md) · [Usage](packages/tss-effect-serverfn/docs/usage.md) · [Composition](packages/tss-effect-serverfn/docs/composition.md) · [Examples](packages/tss-effect-serverfn/examples/README.md) · [Browser E2E](packages/tss-effect-serverfn/e2e/README.md) · [Development](packages/tss-effect-serverfn/docs/development.md) · [Changelog](packages/tss-effect-serverfn/CHANGELOG.md) |

The Snowflake JavaScript and ADBC drivers, examples, and benchmarks moved to the standalone `snowflake-ts` repository.

## Requirements

- **Bun** `1.5.0` (`packageManager` in `package.json`)
- **Node.js** `22.19.0` or newer

## Credential-free local workflow

Default workspace checks use local mocks and require no AWS credentials.

```sh
bun install --frozen-lockfile  # installs dependencies and patches tsrs
bun run check        # lint, typecheck, validate skills and boundaries, and test
bun run build        # build all workspaces via Turbo
bun run dev          # run workspace watchers and example dev servers
bun run format       # apply formatting and safe lint fixes (alias: bun run fix)
```

You can also run individual stages with `bun run lint`, `bun run typecheck`, `bun run check:effect-skill`, `bun run boundaries`, and `bun run test`.

### Browser E2E

After [installing Chromium](packages/tss-effect-serverfn/e2e/README.md), run `bun run test:e2e` to build the TanStack Start examples and exercise them with Playwright against local Vite development and preview servers.

## Workspace structure

- `packages/*` — published libraries.
- `packages/*/examples/*` — private Bun workspaces exercising built package exports.
- `tools/` — private `@extensions/tooling` workspace for lint, skill verification and integration fixture loading.
- Root config — shared linting/formatting (`ultracite`, `oxlint`, `oxfmt`), Turbo pipeline, and TypeScript solution config. Add a project reference to [`tsconfig.json`](tsconfig.json) when adding a new package.

### Codex worktrees

[`.codex/environments/environment.toml`](.codex/environments/environment.toml) defines the shared Codex worktree environment. Its setup script runs `bun install --frozen-lockfile` (including the `prepare` hook) and exposes **Dev**, **Check**, and **Build** actions. Bun and Node.js must be installed on the host at the versions above.

## Releases

Packages are versioned and published manually with Changesets (nothing publishes automatically on push):

1. `bun run changeset` — record a changeset and commit it with your change.
2. `bun run version-packages` — consume changesets, bump versions, and update changelogs, then run `bun install` to refresh `bun.lock`.
3. `bun run release` — check and build the workspace, then publish through Changesets.

See [`.changeset/README.md`](.changeset/README.md) for the full authoring, check, versioning, and publishing workflow.
