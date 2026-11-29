#!/usr/bin/env bun

import { extname, join, relative, resolve } from "node:path";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { Config, Console, Effect, FileSystem, Stream } from "effect";
import type { PlatformError } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as ts from "typescript/unstable/ast";

const defaultSkillRoot = resolve(import.meta.dir, "..");
const repoRoot = resolve(defaultSkillRoot, "../../..");
const packageRoot = join(repoRoot, "packages/tss-effect-serverfn");
const compiler = join(
  repoRoot,
  process.platform === "win32" ? "node_modules/.bin/tsc.exe" : "node_modules/.bin/tsc"
);
const fence = /^\s*(`{3,}|~{3,})(ts|tsx|typescript|mts)(?:\s+.*)?$/i;
const suppression = /@ts-(?:ignore|nocheck|expect-error)|@effect-diagnostics/;

const containsSuppressionComment = (code: string) => {
  const scanner = ts.createScanner(
    false,
    ts.LanguageVariant.JSX,
    code
  );
  for (
    let token = scanner.scan();
    token !== ts.SyntaxKind.EndOfFile;
    token = scanner.scan()
  ) {
    if (
      (token === ts.SyntaxKind.SingleLineCommentTrivia ||
        token === ts.SyntaxKind.MultiLineCommentTrivia) &&
      suppression.test(scanner.getTokenText())
    ) {
      return true;
    }
  }
  return false;
};

const checkExamples = Effect.gen(function* checkExamples() {
  const skillRoot = resolve(
    yield* Config.String("EFFECT_SKILL_ROOT").pipe(Config.withDefault(defaultSkillRoot))
  );
  const fs = yield* FileSystem.FileSystem;
  const examples: Array<{
    readonly source: string;
    readonly line: number;
    readonly code: string;
    readonly extension: ".ts" | ".tsx";
  }> = [];
  const extractionFailures: string[] = [];

  const extract = (source: string, markdown: string) => {
    const lines = markdown.split("\n");
    for (let index = 0; index < lines.length; index++) {
      const opening = (lines[index] ?? "").match(fence);
      const marker = opening?.[1];
      if (!marker) {
        continue;
      }
      const closing = new RegExp(`^\\s*${marker[0]}{${marker.length},}\\s*$`);
      const start = index + 2;
      const body: string[] = [];
      for (
        index++;
        index < lines.length && !closing.test(lines[index] ?? "");
        index++
      ) {
        body.push(lines[index] ?? "");
      }
      if (index >= lines.length) {
        extractionFailures.push(`${source}:${start - 1} unclosed TypeScript fence`);
        continue;
      }
      const code = body.join("\n");
      if (containsSuppressionComment(code)) {
        extractionFailures.push(
          `${source}:${start} suppression directive in TypeScript example`
        );
      }
      examples.push({
        source,
        line: start,
        code,
        extension: opening[2]?.toLowerCase() === "tsx" ? ".tsx" : ".ts",
      });
    }
  };

  const visit = Effect.fnUntraced(function* visitDirectory(
    directory: string
  ): Effect.fn.Return<void, PlatformError.PlatformError> {
    for (const entry of yield* fs.readDirectory(directory)) {
      const path = join(directory, entry);
      if ((yield* fs.stat(path)).type === "Directory") {
        yield* visit(path);
      } else if (extname(path) === ".md") {
        extract(relative(skillRoot, path), yield* fs.readFileString(path));
      }
    }
  });
  yield* visit(skillRoot);

  if (extractionFailures.length > 0) {
    return yield* Effect.fail(
      `typecheck-examples: ${extractionFailures.length} invalid example(s)\n${extractionFailures.join("\n")}`
    );
  }
  if (examples.length === 0) {
    return yield* Effect.fail("typecheck-examples: no TypeScript examples found");
  }

  const lockfile = yield* fs.readFileString(join(repoRoot, "bun.lock"));
  const expectedVersion = yield* Effect.try(() =>
    Bun.JSONC.parse(lockfile).packages.effect[0].replace(/^effect@/, "")
  );
  const manifest = yield* fs.readFileString(
    join(packageRoot, "node_modules/effect/package.json")
  );
  const installedVersion = yield* Effect.try(() => JSON.parse(manifest).version);
  if (installedVersion !== expectedVersion) {
    return yield* Effect.fail(
      `typecheck-examples: expected effect@${expectedVersion}, found effect@${installedVersion}`
    );
  }

  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  // Let TypeScript resolve the package's dependencies without a symlink or junction.
  const cache = join(packageRoot, ".cache");
  yield* fs.makeDirectory(cache, { recursive: true });
  const directory = yield* fs.makeTempDirectoryScoped({
    directory: cache,
    prefix: "effect-skill-examples-",
  });
  yield* fs.writeFileString(join(directory, "package.json"), '{"type":"module"}\n');
  for (const [index, example] of examples.entries()) {
    yield* fs.writeFileString(
      join(directory, `example-${index}${example.extension}`),
      `// ${example.source}:${example.line}\nexport {}\n${example.code}\n`
    );
  }
  const writeTsconfig = (path: string, files: string[]) =>
    fs.writeFileString(
      path,
      JSON.stringify(
        {
          extends: join(repoRoot, "tsconfig.base.json"),
          compilerOptions: {
            composite: false,
            incremental: false,
            noEmit: true,
            rootDir: directory,
            noUnusedLocals: false,
            noUnusedParameters: false,
            jsx: "preserve",
            types: [],
          },
          files,
        },
        null,
        2
      )
    );
  const sentinelConfig = join(directory, "tsconfig-sentinel.json");
  yield* writeTsconfig(sentinelConfig, ["diagnostics-sentinel.ts"]);

  yield* fs.writeFileString(
    join(directory, "diagnostics-sentinel.ts"),
    'import { Effect } from "effect"\nEffect.succeed(1)\n'
  );
  const sentinel = yield* spawner.spawn(
    ChildProcess.make(compiler, ["--project", sentinelConfig], { cwd: repoRoot })
  );
  const [status, output] = yield* Effect.all(
    [sentinel.exitCode, Stream.mkString(Stream.decodeText(sentinel.all))],
    { concurrency: 2 }
  );
  if (status === 0 || !output.includes("floatingEffect")) {
    return yield* Effect.fail(
      `typecheck-examples: Effect diagnostics are not active\n${output}`
    );
  }
  yield* fs.remove(join(directory, "diagnostics-sentinel.ts"));
  yield* fs.remove(sentinelConfig);

  const results = yield* Effect.forEach(
    examples,
    (example, index) => {
      const source = `example-${index}${example.extension}`;
      const config = join(directory, `tsconfig-${index}.json`);
      return Effect.andThen(
        writeTsconfig(config, [source]),
        spawner.exitCode(
          ChildProcess.make(compiler, ["--project", config], {
            cwd: repoRoot,
            stdout: "inherit",
            stderr: "inherit",
          })
        )
      );
    },
    { concurrency: 4 }
  );
  const exitCode = results.findLast((code) => code !== 0) ?? 0;
  if (exitCode === 0) {
    yield* Console.log(
      `typecheck-examples: ${examples.length} isolated TypeScript example(s) compile`
    );
  }
  return exitCode;
});

NodeRuntime.runMain(
  checkExamples.pipe(
    Effect.scoped,
    Effect.provide(NodeServices.layer),
    Effect.catch((error) => Console.error(error).pipe(Effect.as(1))),
    Effect.flatMap((code) =>
      Effect.sync(() => {
        process.exitCode = code;
      })
    )
  )
);
