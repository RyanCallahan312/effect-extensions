import { describe, expect, it } from "bun:test";
import { dirname, join } from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { Effect, FileSystem, Stream } from "effect";
import { ChildProcess } from "effect/process";

const repoRoot = join(import.meta.dir, "../../../../");
const runScript = Effect.fnUntraced(function* runScript(
  name: string,
  files: Record<string, string>
) {
  const fs = yield* FileSystem.FileSystem;
  const directory = yield* fs.makeTempDirectoryScoped({
    prefix: "effect-skill-test-",
  });
  for (const [path, content] of Object.entries(files)) {
    const target = join(directory, path);
    yield* fs.makeDirectory(dirname(target), { recursive: true });
    yield* fs.writeFileString(target, content);
  }

  const child = yield* ChildProcess.make(
    process.execPath,
    [join(import.meta.dir, name)],
    {
      cwd: repoRoot,
      env: { EFFECT_SKILL_ROOT: directory },
      extendEnv: true,
    }
  );
  const [exitCode, output] = yield* Effect.all(
    [child.exitCode, Stream.mkString(Stream.decodeText(child.all))],
    { concurrency: 2 }
  );
  return { directory, exitCode, output };
}, Effect.scoped);

const testScript = (
  title: string,
  script: string,
  files: Record<string, string>,
  check: (result: { exitCode: number; output: string }) => void
) =>
  it(title, () =>
    Effect.runPromise(
      Effect.gen(function* checkValidator() {
        const fs = yield* FileSystem.FileSystem;
        const result = yield* runScript(script, files);
        expect(yield* fs.exists(result.directory)).toBe(false);
        check(result);
      }).pipe(Effect.provide(NodeServices.layer))
    )
  );

describe("effect skill validators", () => {
  testScript(
    "typechecks each markdown example as an isolated module",
    "typecheck-examples.ts",
    {
      "SKILL.md": [
        "```ts",
        "const declarationFromAnotherExample = 1",
        "```",
        "",
        "```ts",
        "declarationFromAnotherExample.toFixed()",
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).not.toBe(0);
      expect(result.output).toContain("declarationFromAnotherExample");
    }
  );

  testScript(
    "rejects compiler suppression directives in examples",
    "typecheck-examples.ts",
    {
      "SKILL.md": [
        "```ts",
        "// @ts-ignore",
        "const value: string = 1",
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).not.toBe(0);
      expect(result.output).toContain("suppression directive");
    }
  );

  testScript(
    "discovers TypeScript fence variants in nested Markdown files",
    "typecheck-examples.ts",
    {
      "references/components.md": [
        "```TSX",
        "const Component = () => null",
        "const value = <Component />",
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).toBe(0);
      expect(result.output).toContain(
        "1 isolated TypeScript example(s) compile"
      );
    }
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
          `${join("guides", "page.md")}:2 -> ../reference.md#does-not-exist`,
          `${join("guides", "page.md")}:3 -> ./absent.md`,
        ].join("\n")
      );
    }
  );

  testScript(
    "rejects a link to the existing parent of an overridden skill root",
    "check-links.ts",
    { "SKILL.md": "[parent](..)\n" },
    (result) => {
      expect(result.exitCode).toBe(1);
      expect(result.output.trim()).toBe(
        "check-links: 1 broken link(s)\nSKILL.md:1 -> .."
      );
    }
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
        "# Real heading",
        "",
        "[self](#real-heading)",
        "[reference](./references/guide.md#next-section)",
      ].join("\n"),
      "references/guide.md": "## Next section\n",
    },
    (result) => {
      expect(result.exitCode).toBe(0);
    }
  );

  testScript(
    "rejects Effect API symbols absent from the installed source",
    "verify-apis.ts",
    {
      "SKILL.md": [
        "```ts",
        'import { Effect } from "effect"',
        "Effect.thisApiDoesNotExist()",
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).not.toBe(0);
      expect(result.output).toContain("Effect.thisApiDoesNotExist");
    }
  );

  testScript(
    "rejects stale Effect APIs in inline code",
    "verify-apis.ts",
    {
      "SKILL.md": "Use `Effect.catchAll` to recover.\n",
    },
    (result) => {
      expect(result.exitCode).not.toBe(0);
      expect(result.output).toContain("Effect.catchAll");
    }
  );

  testScript(
    "accepts shorthand exports from installed Effect modules",
    "verify-apis.ts",
    {
      "SKILL.md": [
        "```ts",
        'import { Schema } from "effect"',
        "declare const error: Schema.SchemaError",
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).toBe(0);
    }
  );

  testScript(
    "accepts stable Effect 4 constructors and subpath imports",
    "verify-apis.ts",
    {
      "references/services.md": [
        "```ts",
        'import { Config, Schema, Schedule } from "effect"',
        'import { HttpClient } from "effect/http"',
        'Config.Redacted("API_KEY")',
        "Schema.TaggedError",
        "Schedule.upTo({ times: 3 })",
        "HttpClient.filterStatusOk",
        "```",
      ].join("\n"),
      "scripts/validator.ts": "Effect.catchAll()",
      "examples/ignored.test.ts": "Effect.catchAll()",
    },
    (result) => {
      expect(result.exitCode).toBe(0);
    }
  );

  testScript(
    "rejects beta constructors and old module paths",
    "verify-apis.ts",
    {
      "SKILL.md": [
        "Use `Schema.TaggedErrorClass`, `Config.string`, and `Schedule.both`.",
        "Import from `effect/unstable/http`.",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).not.toBe(0);
      for (const stale of [
        "TaggedErrorClass",
        "Config.string",
        "Schedule.both",
        "effect/unstable/",
      ]) {
        expect(result.output).toContain(stale);
      }
    }
  );

  testScript(
    "checks aliased imports and subpath API members",
    "verify-apis.ts",
    {
      "examples/aliased.tsx": [
        'import { Effect as Fx } from "effect"',
        'import { HttpClient } from "effect/http"',
        "Fx.thisApiDoesNotExist()",
        "HttpClient.thisApiDoesNotExist()",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).toBe(1);
      const file = join("examples", "aliased.tsx");
      expect(result.output.trim()).toBe(
        [
          "verify-apis: 2 stale API reference(s)",
          `${file}:3 Effect.thisApiDoesNotExist is not exported by installed Effect`,
          `${file}:4 HttpClient.thisApiDoesNotExist is not exported by installed HttpClient`,
        ].join("\n")
      );
    }
  );

  testScript(
    "typechecks examples against stable Effect 4, not beta declarations",
    "typecheck-examples.ts",
    {
      "SKILL.md": [
        "```ts",
        'import { Config } from "effect"',
        'export const key = Config.redacted("API_KEY")',
        "```",
      ].join("\n"),
    },
    (result) => {
      expect(result.exitCode).not.toBe(0);
      expect(result.output).toContain("redacted");
    }
  );
});
