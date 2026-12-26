import assert from "node:assert/strict";
import { symlink } from "node:fs/promises";

import { Effect, FileSystem, Path, Schema, Stream } from "effect";
import { ChildProcess } from "effect/process";

import { childOutput } from "./child-output.ts";

const Package = Schema.Struct({
  name: Schema.String,
  version: Schema.String,
  exports: Schema.Record(Schema.String, Schema.String),
  dependencies: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  peerDependencies: Schema.Record(Schema.String, Schema.String),
  peerDependenciesMeta: Schema.optionalKey(
    Schema.Record(Schema.String, Schema.Struct({ optional: Schema.Boolean }))
  ),
});

const unpack = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Tuple([
      Schema.Struct({
        filename: Schema.String,
        files: Schema.Array(Schema.Struct({ path: Schema.String })),
      }),
    ])
  )
);

const readPackage = Schema.decodeUnknownEffect(Schema.fromJsonString(Package));

const readMap = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      sources: Schema.Array(Schema.String),
    })
  )
);

const run = Effect.fn("Consumer.run")(function* run(
  cwd: string,
  executable: string,
  args: readonly string[]
) {
  const result = yield* childOutput(
    ChildProcess.make(executable, args, { cwd, stdin: "ignore" })
  );

  assert.equal(
    result.code,
    0,
    [[executable, ...args].join(" "), result.stdout, result.stderr].join("\n")
  );
  assert.equal(result.stderr, "");

  return result.stdout;
});

const tsconfig = `{
  "compilerOptions": {
    "target": "ESNext",
    "module": "NodeNext",
    "strict": true,
    "exactOptionalPropertyTypes": true,
    "noUncheckedIndexedAccess": true,
    "noEmit": true,
    "types": ["node"]
  },
  "files": ["consumer.ts"]
}`;

const readVersion = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      version: Schema.String,
    })
  )
);

const extract = Effect.fn("Consumer.extract")(function* extract(
  directory: string,
  name: string,
  archive: string
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const installed = path.join(directory, "node_modules", name);
  yield* fs.makeDirectory(installed, { recursive: true });
  yield* run(directory, "tar", [
    "-xzf",
    archive,
    "-C",
    installed,
    "--strip-components",
    "1",
  ]);

  return installed;
});

class JunctionError extends Schema.TaggedError<
  JunctionError,
  { readonly brand: unique symbol }
>()("JunctionError", {
  target: Schema.String,
  cause: Schema.Defect(),
}) {}

// Compat: FileSystem.symlink cannot request a Windows junction. Directory symlinks require extra privileges there.
const junction = (source: string, target: string) =>
  Effect.tryPromise({
    try: symlink.bind(undefined, source, target, "junction"),
    catch: (cause) => new JunctionError({ target, cause }),
  });

const checkDocumentation = Effect.fn("Consumer.checkDocumentation")(
  function* checkDocumentation(
    installed: string,
    paths: ReadonlySet<string>,
    peers: typeof Package.Type.peerDependencies
  ) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    assert.ok(paths.has("README.md"), "Missing README.md");
    assert.ok(paths.has("LICENSE"), "Missing license");
    const origin = "https://package.invalid/";

    const pending = new Set(
      Object.entries(peers).map(([name, range]) => `${name}@${range}`)
    );

    for (const file of paths) {
      if (!file.endsWith(".md")) {
        continue;
      }

      const base = new URL(file, origin);
      yield* fs.stream(path.join(installed, file)).pipe(
        Stream.decodeText(),
        Stream.splitLines,
        Stream.runForEach((line) =>
          Effect.sync(() => {
            if (file === "README.md") {
              for (const peer of pending) {
                if (line.includes(peer)) {
                  pending.delete(peer);
                }
              }
            }

            for (const match of line.matchAll(/\]\((?<target>[^\s)]+)\)/gu)) {
              const target = match.groups?.["target"];

              if (target === undefined) {
                continue;
              }

              const url = new URL(target, base);

              if (url.href.startsWith(origin)) {
                assert.ok(
                  paths.has(decodeURIComponent(url.pathname.slice(1))),
                  `${file} links to ${target} outside the tarball`
                );
              }
            }
          })
        )
      );
    }

    assert.deepEqual(
      [...pending],
      [],
      "Document published peer ranges in README.md"
    );
  }
);

const checkConsumer = Effect.fn("Consumer.checkConsumer")(
  function* checkConsumer(
    root: string,
    cwd: string,
    from: string,
    dependencies: readonly string[],
    fixture: string
  ) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* Effect.forEach(
      dependencies,
      (dependency) =>
        Effect.gen(function* linkDependency() {
          const source = yield* fs.realPath(
            path.join(from, "node_modules", dependency)
          );

          const target = path.join(cwd, "node_modules", dependency);
          yield* fs.makeDirectory(path.dirname(target), { recursive: true });
          yield* path.sep === "\\"
            ? junction(source, target)
            : fs.symlink(source, target);
        }),
      { concurrency: 4, discard: true }
    );

    yield* fs.writeFileString(
      path.join(cwd, "package.json"),
      '{"type":"module","private":true}'
    );
    yield* fs.writeFileString(path.join(cwd, "tsconfig.json"), tsconfig);
    yield* fs.copyFile(
      path.join(root, "test", fixture),
      path.join(cwd, "consumer.ts")
    );

    yield* run(root, "bun", [
      "run",
      "tsrs",
      "-p",
      path.join(cwd, "tsconfig.json"),
    ]);
    yield* run(cwd, process.execPath, ["consumer.ts"]);
  }
);

// Why: Run outside the repository so Node cannot find an undeclared dependency in the workspace.
export const packedConsumer = Effect.fn("Consumer.packedConsumer")(
  function* packedConsumer(
    root: string,
    name: string,
    applicationDependencies: readonly string[] = []
  ) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;

    const temporary = (profile: string) =>
      fs.makeTempDirectoryScoped({
        prefix: `packed-consumer-${profile}-`,
      });

    const cwd = yield* temporary("current");

    const packed = yield* run(root, "bun", [
      "run",
      "npm",
      "pack",
      "--ignore-scripts",
      "--json",
      "--pack-destination",
      cwd,
    ]);

    const [{ filename, files }] = yield* unpack(packed);
    const archive = path.join(cwd, filename);
    const installed = yield* extract(cwd, name, archive);

    const manifest = yield* readPackage(
      yield* fs.readFileString(path.join(installed, "package.json"))
    );

    assert.equal(manifest.name, name);
    assert.equal(manifest.exports["./package.json"], "./package.json");

    const paths = new Set(files.map((item) => item.path));

    yield* checkDocumentation(installed, paths, manifest.peerDependencies);

    for (const entry of Object.values(manifest.exports)) {
      assert.ok(paths.has(entry.slice(2)), `Missing export ${entry}`);
    }

    const modules = [...paths].filter(
      (file) => file.startsWith("dist/") && file.endsWith(".js")
    );

    assert.ok(modules.length > 0);
    yield* Effect.forEach(
      modules,
      (file) =>
        Effect.gen(function* checkSource() {
          const declaration = file.replace(/\.js$/u, ".d.ts");

          const source = file
            .replace(/^dist\//u, "src/")
            .replace(/\.js$/u, ".ts");

          assert.ok(paths.has(declaration), `Missing declaration for ${file}`);
          assert.ok(paths.has(source), `Missing source for ${file}`);

          for (const target of [file, declaration]) {
            const location = path.join(installed, `${target}.map`);
            const map = yield* readMap(yield* fs.readFileString(location));

            assert.deepEqual(
              map.sources.map((item) =>
                path.resolve(path.dirname(location), item)
              ),
              [path.join(installed, source)]
            );
          }
        }),
      { concurrency: 4, discard: true }
    );

    const minimum = path.join(root, "test", "minimum");
    const oldest = yield* temporary("minimum");
    yield* extract(oldest, name, archive);

    const dependencies = [
      ...new Set([
        ...Object.keys(manifest.dependencies ?? {}),
        ...Object.keys(manifest.peerDependencies),
        "@types/node",
        ...applicationDependencies,
      ]),
    ];

    const checks = [
      checkConsumer(root, cwd, root, dependencies, "consumer.ts"),
      checkConsumer(root, oldest, minimum, dependencies, "consumer.ts"),
    ];

    const required = dependencies.filter(
      (key) => manifest.peerDependenciesMeta?.[key]?.optional !== true
    );

    if (required.length !== dependencies.length) {
      for (const [label, from] of [
        ["current", root],
        ["minimum", minimum],
      ] as const) {
        const withoutOptional = yield* temporary(`${label}-required-only`);
        yield* extract(withoutOptional, name, archive);
        checks.push(
          checkConsumer(
            root,
            withoutOptional,
            from,
            required,
            "without-optional.ts"
          )
        );
      }
    }

    yield* Effect.all(checks, { concurrency: 3, discard: true });

    for (const [peer, range] of Object.entries({
      ...manifest.dependencies,
      ...manifest.peerDependencies,
    })) {
      const location = path.join(minimum, "node_modules", peer, "package.json");

      const installedPeer = yield* readVersion(
        yield* fs.readFileString(location)
      );

      const [minimumRange] = range.split(" || ");

      assert.equal(
        minimumRange,
        range.startsWith("^")
          ? `^${installedPeer.version}`
          : installedPeer.version,
        `Test the declared minimum for ${peer}`
      );
    }

    return manifest;
  }
);
