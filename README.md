# Effect Extensions

A Bun and Turborepo workspace of Effect 4 packages.

## Packages

| Package | What it does | Guides |
| --- | --- | --- |
| [`@rc312/effect-aws-imds`](packages/effect-aws-imds) | Effect-native client for the AWS EC2 Instance Metadata Service (IMDSv2). | [Usage & API](packages/effect-aws-imds/README.md) · [Mocked CLI example](packages/effect-aws-imds/examples/instance-info/README.md) · [Changelog](packages/effect-aws-imds/CHANGELOG.md) |
| [`@rc312/tss-effect-serverfn`](packages/tss-effect-serverfn) | Typed Effect execution and safe failure boundaries for TanStack Start server functions. | [Quick start](packages/tss-effect-serverfn/README.md) · [Usage](packages/tss-effect-serverfn/docs/usage.md) · [Composition](packages/tss-effect-serverfn/docs/composition.md) · [Examples](packages/tss-effect-serverfn/examples/README.md) · [Browser E2E](packages/tss-effect-serverfn/e2e/README.md) · [Development](packages/tss-effect-serverfn/docs/development.md) · [Changelog](packages/tss-effect-serverfn/CHANGELOG.md) |

The Snowflake JavaScript and ADBC drivers, examples, and benchmarks moved to the standalone `snowflake-ts` repository.

## Requirements

Use Bun 1.5.0, Node.js 22.19+ on the 22.x line or Node.js 24.11+, npm, and `tar`. These development versions follow the Babel 8 engine requirements. The [IMDS client](packages/effect-aws-imds/README.md) has its own runtime requirements.

## Verify a checkout

Run from the repository root. Installation patches the TypeScript compiler. The browser install is a one-time step per Playwright version.

```sh
bun install --frozen-lockfile
bun run --cwd packages/tss-effect-serverfn playwright install chromium
bun run test:full
```

The full suite runs builds, lint, type checks, skill tests and examples, package and CLI tests, Chromium, and workspace boundary checks. It needs no AWS credentials. After setup, HTTP tests use in-memory clients or local servers and package checks use installed dependencies. Turbo can reuse unchanged build outputs. Test tasks always execute.

| Command | What it runs |
| --- | --- |
| `bun run check` | Full verification except Chromium |
| `bun run test` | Package tests with V8 coverage, packed consumers and the loopback CLI |
| `bun run test:e2e` | Both [Start apps](packages/tss-effect-serverfn/e2e/README.md) in development and production preview |
| `bun run bench` | [Middleware and Vite benchmarks](packages/tss-effect-serverfn/docs/development.md#performance) against the built adapter |
| `bun run build` | Both libraries and examples |
| `bun run dev` | Workspace watchers and example dev servers |
| `bun run format` | Formatting and safe lint fixes |

### What the package tests verify

Each package builds an npm tarball, checks its public exports, declarations, maps and documentation, and runs isolated Node and strict TypeScript consumers with minimum and current dependencies. Both Start profiles also import the runtime without Vite. The `minimum` catalog pins older releases intentionally. Keep those fixtures aligned with the ranges in the published manifests when updating dependencies.

Open `packages/<name>/.cache/coverage/index.html` for source coverage. The IMDS suite requires 100% of lines, statements, functions and branches. The Start suite requires 99% of lines, statements and functions and 94% of branches. Coverage complements the [browser checks](packages/tss-effect-serverfn/e2e/README.md) for real requests, cancellation and client bundle contents.

For focused checks, run `bun run lint`, `bun run typecheck`, `bun run check:effect-skill`, or `bun run boundaries`. After a build, run one file with `bun run --cwd packages/effect-aws-imds vitest run test/token.test.ts` or `bun run --cwd packages/tss-effect-serverfn vitest run test/lowering.test.ts`.

## Workspace structure

- `packages/*` — published libraries.
- `packages/*/examples/*` — private Bun workspaces exercising built package exports.
- `packages/*/test/minimum/` — private fixtures for minimum dependency checks.
- `tools/` — private `@extensions/tooling` workspace for lint, skill verification and integration fixture loading.
- Root config — shared linting/formatting (`ultracite`, `oxlint`, `oxfmt`), Turbo pipeline, and TypeScript solution config. Add a project reference to [`tsconfig.json`](tsconfig.json) when adding a new package.

### Codex worktrees

[`.codex/environments/environment.toml`](.codex/environments/environment.toml) defines the shared Codex worktree environment. Its setup script runs `bun install --frozen-lockfile` (including the `prepare` hook) and exposes **Dev**, **Check**, and **Build** actions. Bun and Node.js must be installed on the host at the versions above.

## Releases

Packages are versioned and published manually with Changesets (nothing publishes automatically on push):

1. `bun run changeset` — record a changeset and commit it with your change.
2. `bun run version-packages` — consume changesets, bump versions, and update changelogs, then run `bun install` to refresh `bun.lock`.
3. Run `bun run test:full` on the versioned tree. Review the generated changelogs and the packed contents before publishing.
4. `bun run release` — rerun the full suite and build before Changesets publishes the new versions.

See [`.changeset/README.md`](.changeset/README.md) for the full authoring, check, versioning, and publishing workflow.
