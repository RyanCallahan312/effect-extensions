# Changesets

This repository uses [Changesets](https://github.com/changesets/changesets) for manual versioning and npm publishing across `packages/*`. Nothing publishes automatically on push.

Configuration lives in [`config.json`](config.json): `baseBranch` is `main`, `access` is `public`, `commit` is `false` (all commits are manual), `updateInternalDependencies` is `patch`, and changelogs use `@changesets/cli/changelog`.

## Authoring

Run from the repository root whenever a change affects a published package:

```sh
bun run changeset
```

Select the affected package(s), choose the semver bump (`patch`, `minor`, or `major`), and write a concise user-facing summary. Commit the generated `.changeset/<name>.md` file with your change.

Skip creating a changeset for internal-only changes (root tooling, CI, or private examples) that do not change any published package.

## Checking pending changesets

Inspect queued changesets and planned version bumps against `main` without modifying files:

```sh
bun run changeset status --since=main
```

## Versioning

When ready to prepare a release on `main`:

```sh
bun run version-packages
bun install
```

`bun run version-packages` (`changeset version`) consumes pending `.changeset/*.md` files, bumps `package.json` versions, and prepends entries to each affected package's `CHANGELOG.md`. Running `bun install` refreshes `bun.lock` for the updated workspace versions.

Install Chromium with `bun run --cwd packages/tss-effect-serverfn playwright install chromium` once per Playwright version. Run `bun run test:full` on the versioned tree before committing the bump.

- Review the updated `package.json` and `CHANGELOG.md` diffs.
- If any package `CHANGELOG.md` contains a pending `Unreleased` section, reconcile and merge those notes into the newly generated version section so no stale or duplicate `Unreleased` entries remain.
- Commit the version bumps, changelogs, removed changeset files, and updated `bun.lock` to `main`.

## Publishing

Optionally inspect the packed tarball for each package being released (for example, `npm pack --dry-run` inside the package directory).

Authenticate with npm (`npm login`), then publish from the repository root:

```sh
bun run release
```

`bun run release` runs the full suite, including Chromium and isolated consumers of both versioned tarballs, then verifies the workspace build. Changesets publishes only packages whose current version is not yet on npm and creates git tags for the released versions. Push the commits and tags to `main` after publishing.
