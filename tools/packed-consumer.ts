import assert from "node:assert/strict";

import { Effect, FileSystem, Path, Schema } from "effect";
import { ChildProcess } from "effect/process";

import { childOutput } from "./child-output.ts";

const Package = Schema.Struct({
  name: Schema.String,
  version: Schema.String,
  exports: Schema.Record(Schema.String, Schema.String),
  dependencies: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  peerDependencies: Schema.Record(Schema.String, Schema.String),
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
    [executable, result.stdout, result.stderr].join("\n")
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

const checkConsumer = Effect.fn("Consumer.checkConsumer")(
  function* checkConsumer(root: string, cwd: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fs.writeFileString(
      path.join(cwd, "package.json"),
      '{"type":"module","private":true}'
    );
    yield* fs.writeFileString(path.join(cwd, "tsconfig.json"), tsconfig);
    yield* fs.copyFile(
      path.join(root, "test", "consumer.ts"),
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

// Why: A separate package scope prevents Node self-reference from resolving to the workspace.
export const packedConsumer = Effect.fn("Consumer.packedConsumer")(
  function* packedConsumer(root: string, name: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cache = path.join(root, ".cache");

    yield* fs.makeDirectory(cache, { recursive: true });

    const cwd = yield* fs.makeTempDirectoryScoped({
      directory: cache,
      prefix: "consumer-",
    });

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
    const minimumCache = path.join(minimum, ".cache");
    yield* fs.makeDirectory(minimumCache, { recursive: true });

    const oldest = yield* fs.makeTempDirectoryScoped({
      directory: minimumCache,
      prefix: "consumer-",
    });

    yield* extract(oldest, name, archive);

    yield* Effect.all([checkConsumer(root, cwd), checkConsumer(root, oldest)], {
      concurrency: 2,
      discard: true,
    });

    for (const [peer, range] of Object.entries({
      ...manifest.dependencies,
      ...manifest.peerDependencies,
    })) {
      const location = path.join(minimum, "node_modules", peer, "package.json");

      const installedPeer = yield* readVersion(
        yield* fs.readFileString(location)
      );

      assert.equal(
        range,
        range.startsWith("^")
          ? `^${installedPeer.version}`
          : installedPeer.version,
        `Test the declared minimum for ${peer}`
      );
    }

    return manifest;
  }
);
