import { symlinkSync } from "node:fs";
import nodePath from "node:path";

import * as BunServices from "@effect/platform-bun/BunServices";
import { describe, expect, it } from "@effect/vitest";
import { Effect, FileSystem, Path } from "effect";
import { ChildProcess } from "effect/process";

import { childOutput } from "../../../../tools/child-output.ts";
import { repoRoot } from "./_shared.ts";

// Compat: FileSystem.symlink cannot request a Windows junction without symlink privileges.
const linkDirectory = (target: string, link: string) => {
  symlinkSync(target, link, process.platform === "win32" ? "junction" : "dir");
};

const runScript = Effect.fnUntraced(function* runScript(
  name: string,
  files: Record<string, string>,
  args: string[] = []
) {
  const { join, dirname } = yield* Path.Path;
  const fs = yield* FileSystem.FileSystem;

  const directory = yield* fs.makeTempDirectoryScoped({
    prefix: "effect-skill-test-",
  });

  for (const [path, content] of Object.entries(files)) {
    const target = join(directory, path);
    yield* fs.makeDirectory(dirname(target), { recursive: true });
    yield* fs.writeFileString(target, content);
  }

  const { code, stdout, stderr } = yield* childOutput(
    ChildProcess.make(
      process.execPath,
      [join(import.meta.dirname, name), ...args],
      {
        cwd: repoRoot,
        env: { EFFECT_SKILL_ROOT: directory },
        extendEnv: true,
      }
    )
  );

  return { exitCode: code, output: `${stdout}${stderr}` };
}, Effect.provide(BunServices.layer));

const testScript = (
  title: string,
  script: string,
  files: Record<string, string>,
  check: (result: { exitCode: number; output: string }) => void
) => {
  it.live(title, () => Effect.map(runScript(script, files), check));
};

describe("effect skill validators", () => {
  it.live("executes only marked tests on request", () =>
    Effect.gen(function* checkExamples() {
      const files = {
        "sample.md": [
          "```ts",
          'throw new Error("unmarked fence executed")',
          "```",
          "```ts test",
          'import { expect, test } from "vitest"',
          "",
          'test("observable output", () => { expect("private").toBe("public") })',
          "```",
        ].join("\n"),
      };

      const compiled = yield* runScript("typecheck-examples.ts", files);
      expect(compiled.exitCode, compiled.output).toBe(0);

      const checked = yield* runScript("typecheck-examples.ts", files, [
        "--test",
      ]);

      expect(checked.exitCode).toBe(1);
      expect(checked.output).toContain("observable output");
      expect(checked.output).not.toContain("unmarked fence executed");
    })
  );

  it.live("stages examples under .cache and sweeps only stale owned runs", () =>
    Effect.gen(function* staging() {
      const fs = yield* FileSystem.FileSystem;
      const { join, basename } = yield* Path.Path;
      const root = join(repoRoot, ".cache", "effect-skill-examples");

      const linkTarget = yield* fs.makeTempDirectoryScoped({
        prefix: "effect-skill-link-",
      });

      const id = basename(linkTarget);
      const ownedStale = join(root, `owned-stale-${id}`);
      const ownedFresh = join(root, `owned-fresh-${id}`);
      const unownedOld = join(root, `unowned-old-${id}`);
      const wrongMarkerOld = join(root, `wrong-marker-old-${id}`);
      const linkedOld = join(root, `linked-old-${id}`);

      const cleanupPaths = [
        ownedStale,
        ownedFresh,
        unownedOld,
        wrongMarkerOld,
        linkedOld,
      ];

      yield* Effect.acquireRelease(Effect.void, () =>
        Effect.gen(function* cleanup() {
          for (const path of cleanupPaths) {
            yield* fs
              .remove(path, { recursive: true, force: true })
              .pipe(Effect.ignore);
          }
        })
      );

      const markerName = ".effect-skill-examples-owner";
      const markerContent = "effect-skill-examples\n";
      const oldDate = new Date(Date.now() - 48 * 60 * 60 * 1000);

      const writeOwner = (directory: string, content = markerContent) =>
        fs.writeFileString(join(directory, markerName), content);

      const markOld = Effect.fnUntraced(function* markOld(directory: string) {
        yield* fs.utimes(join(directory, markerName), oldDate, oldDate);
        yield* fs.utimes(directory, oldDate, oldDate);
      });

      yield* fs.makeDirectory(root, { recursive: true });
      yield* fs.makeDirectory(ownedStale);
      yield* fs.makeDirectory(ownedFresh);
      yield* fs.makeDirectory(unownedOld);
      yield* fs.makeDirectory(wrongMarkerOld);
      yield* writeOwner(ownedStale);
      yield* writeOwner(ownedFresh);
      yield* writeOwner(wrongMarkerOld, "unrelated\n");
      yield* writeOwner(linkTarget);
      yield* Effect.sync(() => {
        linkDirectory(linkTarget, linkedOld);
      });
      yield* markOld(ownedStale);
      yield* markOld(wrongMarkerOld);
      yield* markOld(linkTarget);
      yield* fs.utimes(unownedOld, oldDate, oldDate);

      const compiled = yield* runScript("typecheck-examples.ts", {
        "sample.md": ["```ts", "export const value = 1", "```"].join("\n"),
      });

      expect(compiled.exitCode, compiled.output).toBe(0);
      expect(yield* fs.exists(ownedStale)).toBe(false);
      expect(yield* fs.exists(ownedFresh)).toBe(true);
      expect(yield* fs.exists(unownedOld)).toBe(true);
      expect(yield* fs.exists(wrongMarkerOld)).toBe(true);
      expect(yield* fs.exists(linkedOld)).toBe(true);
      expect(yield* fs.exists(join(linkTarget, markerName))).toBe(true);

      const failed = yield* runScript("typecheck-examples.ts", {
        "invalid.md": [
          "```ts",
          "// @ts-ignore",
          "export const value: string = 1",
          "```",
        ].join("\n"),
      });

      expect(failed.exitCode).not.toBe(0);
      expect(yield* fs.exists(ownedFresh)).toBe(true);
      expect(yield* fs.exists(unownedOld)).toBe(true);
      expect(yield* fs.exists(wrongMarkerOld)).toBe(true);
      expect(yield* fs.exists(linkedOld)).toBe(true);
    }).pipe(Effect.provide(BunServices.layer))
  );

  const rejects = (
    title: string,
    script: string,
    markdown: string,
    ...diagnostics: string[]
  ) => {
    testScript(
      title,
      script,
      { "references/sample.md": markdown },
      ({ exitCode, output }) => {
        expect(exitCode, output).not.toBe(0);

        for (const diagnostic of diagnostics) {
          expect(output).toContain(diagnostic);
        }
      }
    );
  };

  const examples = "typecheck-examples.ts";
  rejects(
    "isolates modules and platform types across batched fences",
    examples,
    [
      "```ts",
      "const privateValue = 1",
      "```",
      "```ts",
      "privateValue.toFixed()",
      "export type Signal = AbortSignal",
      "```",
      "```ts",
      'import { BunServices } from "@effect/platform-bun"',
      "export const platform = BunServices.layer",
      "```",
    ].join("\r\n"),
    "Cannot find name 'privateValue'",
    "Cannot find name 'AbortSignal'"
  );
  testScript(
    "allows installed unstable Effect and Bun platform APIs without per-example configuration",
    "typecheck-examples.ts",
    {
      "examples.md": [
        "```ts",
        'import { VariantSchema } from "effect/schema"',
        "",
        'export const views = VariantSchema.make({ variants: ["row"], defaultVariant: "row" })',
        "```",
        "",
        "```ts",
        'import { BunServices } from "@effect/platform-bun"',
        'import { Layer } from "effect"',
        "",
        "export const installed = Layer.isLayer(BunServices.layer)",
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode, result.output).toBe(0);
      expect(result.output).toContain(
        "2 isolated TypeScript example(s) compile"
      );
    }
  );

  rejects(
    "enforces source Effect diagnostics",
    examples,
    '```ts\nimport { Effect } from "effect"\nexport const draw = Effect.sync(() => Math.random())\n```',
    "effect(globalRandomInEffect)"
  );
  rejects(
    "enforces source and test Oxlint rules",
    examples,
    '```ts\nexport const show = (input: unknown) => String(input)\n```\n```ts test\nimport { Effect } from "effect"\nexport const value = Effect.runSync(Effect.succeed(1))\n```',
    "no-unknown-parameters",
    "no-manual-runner"
  );
  rejects(
    "uses the workspace suppression parser",
    examples,
    "```ts\n// @ts-ignore\nexport const value: string = 1\n```",
    "prohibited suppression"
  );
  rejects(
    "reports unclosed fences",
    examples,
    "~~~ts\nconst value = 1",
    "sample.md:1 unclosed TypeScript fence"
  );
  testScript(
    "reports missing fragments and files with their nested Markdown source lines",
    "check-links.ts",
    {
      "guides/page.md":
        "# Guide\n[missing anchor](../reference.md#does-not-exist)\n[missing file](./absent.md)\n",
      "reference.md": "# Existing heading\n",
    },
    (result) => {
      expect(result.exitCode).toBe(1);
      expect(result.output.trim()).toBe(
        [
          "check-links: 2 broken link(s)",
          `${nodePath.join("guides", "page.md")}:2 -> ../reference.md#does-not-exist`,
          `${nodePath.join("guides", "page.md")}:3 -> ./absent.md`,
        ].join("\n")
      );
    }
  );

  rejects(
    "rejects paths outside the skill override",
    "check-links.ts",
    "[parent](../..)",
    "sample.md:1 -> ../.."
  );
  testScript(
    "ignores markdown links and headings inside code fences",
    "check-links.ts",
    {
      "SKILL.md": [
        "```md",
        "# Not a rendered heading",
        "[example](./missing.md)",
        "```",
        "",
        "## `Effect<A>`",
        "## <em>`Effect<A>`</em>",
        "[generic](#effecta)",
        "[duplicate](#effecta-1)",
        "# Real heading",
        "",
        "[self](#real-heading)",
        "[reference](./references/guide.md#next_section--details)",
      ].join("\n"),
      "references/guide.md": "## `next_section` & details\n",
    },
    (result) => {
      expect(result.exitCode).toBe(0);
    }
  );

  rejects(
    "reports stale inline references against installed declarations",
    "verify-apis.ts",
    [
      "Use `Effect.catchAll` or `Either.left`.",
      "Try `LanguageModel.missing`, `VariantSchema.missing`, `Arbitrary.check`, `TestSchema.missing` and `BunServices.missing`.",
    ].join("\n"),
    "sample.md:1 Effect.catchAll -> Effect.catch",
    "Either. -> Result",
    ...[
      "LanguageModel.missing",
      "VariantSchema.missing",
      "Arbitrary.check",
      "TestSchema.missing",
      "BunServices.missing",
    ].map((name) => `${name} is not exported`)
  );
  rejects(
    "rejects obsolete constructors and module paths",
    "verify-apis.ts",
    '`@effect/platform/HttpClient`\n```ts\nimport * as Http from "effect/unstable/http"\nSchema.TaggedErrorClass()\n```',
    "@effect/platform ->",
    "effect/unstable/ ->",
    "Schema.TaggedErrorClass -> Schema.TaggedError"
  );
  testScript(
    "accepts installed types, shorthand exports and Bun APIs",
    "verify-apis.ts",
    {
      "SKILL.md":
        "`Effect.Effect` `Effect.catch` `TestSchema.Asserts` `Arbitrary.checkEffect` `BunRuntime.runMain` `BunServices.layer`\n~~~md\n`Effect.catchAll`\n~~~",
    },
    ({ exitCode, output }) => {
      expect(exitCode, output).toBe(0);
    }
  );
});
