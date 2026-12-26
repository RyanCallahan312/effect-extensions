# Package development

Run the following commands from the repository root unless noted otherwise.

## Run the checks

Use Bun 1.5.0, npm, `tar`, and a Node.js release supported by the development toolchain. The Babel 8 build uses Node.js 22.19 or newer in the 22.x line, or Node.js 24.11 and later.

```sh
bun install --frozen-lockfile
bun run --cwd packages/tss-effect-serverfn playwright install chromium
bun run test:full
```

Use `bun run check` for verification without Chromium. `bun run build` builds the libraries and examples. `bun run dev` starts package watchers and example servers. To run one file after building, use `bun run --cwd packages/tss-effect-serverfn vitest run test/native-boundary.test.ts`.

### What each check exercises

- **Effect tests** control admission, timeouts, shutdown and concurrent calls with `Deferred`, `Latch` and `TestClock`. Seeded inputs exercise nested error projection and report ownership.
- **Compiler and transport tests** transform real modules, check TypeScript inference and failures, run generated Start handlers from source and built imports, and disconnect loopback requests.
- **Package tests** unpack the npm archive outside the repository. The minimum and current consumers typecheck under strict NodeNext resolution and compile an endpoint through Vite. Both profiles also load the runtime and reporting hooks without Vite.
- **Browser tests** run both apps against Vite development servers and production previews. Use `bun run test:e2e` for just the [Chromium matrix](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/e2e/README.md). Failures retain screenshots and traces.

The V8 coverage report is at `packages/tss-effect-serverfn/.cache/coverage/index.html`. The test command enforces 99% of statements, lines and functions and 94% of branches. Skipped tests and unexpected stderr fail verification.

## Performance

Run `bun run bench` from the repository root. It builds the adapter and runs [the benchmark](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/tss-effect-serverfn/bench/serverfn.ts) in Node. To use existing build outputs, run `bun run --cwd packages/tss-effect-serverfn bench`. Run it separately from the test suite to avoid CPU contention.

Each middleware operation creates a fresh request through Start's server entry and checks the result. The Effect cases share an application-owned `ManagedRuntime`. The compiler case invokes Vite's SSR plugin container on one module with 20 endpoints. It checks the generated handler count on every transform. These measurements exclude network, browser, and application I/O.

### Local comparison

Times are microseconds per operation. Each row uses the median of five fresh Node processes. The order of the two builds alternated each round. Each process ran two warm-up batches followed by 11 measured batches and reported the median. Each batch contained 1,000 sequential middleware calls or 30 Vite transforms.

| Operation                     | Before (µs) | After (µs) | Time saved |
| ----------------------------- | ----------: | ---------: | ---------: |
| Native Start                  |        5.08 |       5.17 |    Control |
| Effect success                |       69.43 |      43.91 |      36.8% |
| Decoded success               |       63.65 |      37.33 |      41.4% |
| Public failure                |       89.58 |      47.11 |      47.4% |
| Rejected input                |       85.36 |      45.35 |      46.9% |
| Vite module with 20 endpoints |     2346.69 |    1305.07 |      44.4% |

The [baseline](https://github.com/RyanCallahan312/effect-extensions/commit/6217ebe9aa00357c35e6a698e84081c68eb65567) and [optimized build](https://github.com/RyanCallahan312/effect-extensions/commit/ed7ea3f8e91fae157518ef99e8465de87b38df0b) used identical benchmark code on Windows with an AMD Ryzen 9 7950X, Node.js 24.24.0, Effect 4.2.2, Start 1.170.3, Vite 8.4.6 and Babel 8.1.9. The unchanged native middleware row shows run-to-run variation. Results depend on hardware and workload.

The adapter reuses successful server module imports outside hot reload and releases the request listener when the handler scope closes. Each invocation still resolves its own runtime configuration. The Vite plugin shares resolution work within one transform and invalidates cached modules on build and watch events. Failed imports and parses are retried on subsequent calls.

## TypeScript configuration

`tsconfig.base.json` holds shared strict compiler settings and Effect diagnostics. Each package extends it with its own source include. The root `tsconfig.json` is a solution config. Add a project reference there when adding a package and package-level references for workspace dependencies.

`bun run tsrs -b` builds the package solution. Examples use Vite-oriented TypeScript configs and `noEmit`. `bun run typecheck` builds first so generated route types and package exports exist, then checks the package, both apps, and E2E code. Package builds emit JavaScript, declarations, and maps into `dist/`. The published package includes `src/` so map navigation works.

## Releases

The package is published as `@rc312/tss-effect-serverfn` under the MIT license. Nothing is published automatically on push.

1. Run `bun run changeset` and commit the generated changeset with your changes.
2. Run `bun run version-packages`, then `bun install` to refresh the lockfile. Commit the version changes, changelog, and lockfile to `main`.
3. Verify the versioned tarball locally.

   ```sh
   bun run test:full
   bun run --cwd packages/tss-effect-serverfn npm pack --dry-run
   ```

4. To publish locally, authenticate with `npm login`, then run `bun run release` from the repository root. The command runs the full suite and build before Changesets publishes unreleased package versions. Push any generated version tags if you want them recorded on GitHub.
