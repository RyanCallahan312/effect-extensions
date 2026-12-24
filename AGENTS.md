# Agent Context

<!-- intent-skills:start -->

## Skill Loading

Before substantial edits, run `bun run intent list` at the workspace root to discover dependency-shipped skills. Load the most specific match with `bun run intent load <package>#<skill>`. If Intent is unavailable, report the missing dependency instead of downloading a replacement.

<!-- intent-skills:end -->

Workspace skills live in `.agents/skills/`: use [effect-ts](.agents/skills/effect-ts/SKILL.md) for Effect code and [testing](.agents/skills/testing/SKILL.md) for tests and harnesses.

## Environment & Tooling

- Install dependencies with `bun install --frozen-lockfile`. Run project scripts and installed binaries from the repository root with `bun run` rather than `bun x` or hardcoded `node_modules/.bin` paths.
- Prefer installed `node_modules/effect` source and declarations over upstream examples when APIs differ. Public APIs exported by installed `effect` and `@effect/*` packages—including APIs marked unstable—are permitted by the shared TypeScript config across app code, tests, tools, and skill examples. The integrated `tsconfig.base.json` also permits experimental UI APIs via `"allowedExperimentalApis": ["effect/ui"]` in the Effect plugin.
- Follow the [workspace and slice conventions](.agents/skills/effect-ts/references/architecture.md) for Bun catalogs, library peers, app entrypoints, `allowedFacades` and `#` imports.

- Bun 1.5.0 installs isolated dependencies and patches tsrs 7.1.0 with @effect/tsgo. Oxlint uses the bundled tsrs-lint. Keep Node available for package contracts, the IMDS CLI and the Vite and Playwright toolchain.
- Preserve the two published libraries, their exports, peer ranges, changesets and private examples. Use public package exports across workspaces and keep new pins in the root catalogs. Changesets publishes through npm, so keep the shipped `@effect/platform-node-shared` dependency on the matching literal version.

### Parallel-Worktree Single-Writer Integration Protocol

Use one integrator for catalogs, root references, shared configuration and the lockfile. Agree on disjoint package ownership before parallel work. Run `bun install` after membership or dependency changes, review the lockfile and verify the combined tree.

## Before the First Edit: Model / Own / Bound / Prove

- **Model:** Give each domain concept an Effect Schema and derive its type.
- **Own:** Identify the owning slice/module, its authorized writer, and the `Scope` that owns its resources.
- **Bound:** Trace the normal entry point and use its existing capability seam for I/O, waits, and writes.
- **Prove:** Choose the smallest check that observes the actual promise.

For lifecycle, ownership, or authority changes, record five lines in the plan or handoff note: entry point, owner, wait/cancellation protocol, vulnerable sequence, and proof test case. Keep this record out of `src/`; `strict/no-comment` reserves comments for rationale (`// Why:`, `// Invariant:`, `// Safety:`, `// Compat:`).

## Verification & Completion Criteria

- Start with `bun run oxfmt <path>` and `bun run oxlint <path>`. Run individual Vitest files with `bun run --cwd packages/<name> vitest run test/<file>`.
- For package changes run `bun run build` and exercise the built public entries. For browser or transport work run `bun run test:e2e` against both examples in development and preview. Install Chromium with `bun run --cwd packages/tss-effect-serverfn playwright install chromium`.
- Run `bun run check` for lint, typecheck, `check:effect-skill`, `boundaries` and tests. Reserve Turbo `--force` for graph or cache changes.

**Zero-diagnostic invariant:** Lint, formatting, typecheck, builds, and tests must exit `0` with zero errors, warnings, hints, Vitest stderr, skipped tests, or unexpected Effect `Warn`/`Error`/`Fatal` logs. `ignoreEffectSuggestionsInTscExitCode: false` causes Effect language-service suggestions to fail `tsrs`. Fix causes without suppressions or relaxed configuration.
