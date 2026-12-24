#!/usr/bin/env bun

import { Effect, FileSystem, Option, Path } from "effect";

import {
  markdownFiles,
  proseLines,
  repoRoot,
  runCheck,
  SkillError,
} from "./_shared.ts";

const linkPattern =
  /(?:!?\[[^\]]*\]\(|^\s*\[[^\]]+\]:\s*<?)(?<target>[^>\s)]+)/gu;

const headingPattern = /^\s{0,3}#{1,6}\s+(?<heading>.+?)\s*#*\s*$/u;

const slug = (heading: string) =>
  heading
    .trim()
    .toLowerCase()
    // Why: keep the contents of code spans like `Effect<A>` before stripping HTML.
    .replaceAll(/(?<ticks>`+)(?<span>.*?)\1|<[^>]+>/gu, "$2")
    .replaceAll(/[^\p{L}\p{N}\s_-]/gu, "")
    .replaceAll(/\s/gu, "-");

export const markdownAnchors = (markdown: string) => {
  const anchors = new Set<string>();
  const duplicates = new Map<string, number>();

  for (const [, line] of proseLines(markdown)) {
    const heading = headingPattern.exec(line)?.[1];

    if (heading === undefined) {
      continue;
    }

    const base = slug(heading);
    const count = duplicates.get(base) ?? 0;
    duplicates.set(base, count + 1);
    anchors.add(count === 0 ? base : `${base}-${count}`);
  }

  return anchors;
};

export const checkMarkdownLinks = Effect.fn("Skill.checkMarkdownLinks")(
  function* checkMarkdownLinks(
    allowedRoot: string,
    files: readonly { file: string; source: string; markdown: string }[]
  ) {
    const { resolve, dirname, relative, sep, isAbsolute } = yield* Path.Path;
    const fs = yield* FileSystem.FileSystem;
    const root = yield* fs.realPath(allowedRoot);
    const failures: string[] = [];
    const headings = new Map<string, ReadonlySet<string>>();

    for (const { file, source, markdown } of files) {
      for (const [index, line] of proseLines(markdown)) {
        for (const [, rawTarget] of line.matchAll(linkPattern)) {
          if (!rawTarget || /^(?:https?:|mailto:|tel:)/iu.test(rawTarget)) {
            continue;
          }

          const diagnostic = `${source}:${index + 1} -> ${rawTarget}`;
          const [path = "", hash = ""] = rawTarget.split("#", 2);

          const [target, fragment] = yield* Effect.try({
            try: () =>
              [
                decodeURIComponent(path),
                decodeURIComponent(hash).toLowerCase(),
              ] as const,
            catch: () =>
              new SkillError({
                message: `check-links: invalid link encoding\n${diagnostic}`,
              }),
          });

          const resolved = resolve(dirname(file), target || file);
          const canonical = yield* Effect.option(fs.realPath(resolved));

          if (Option.isNone(canonical)) {
            failures.push(diagnostic);
            continue;
          }

          const local = relative(root, canonical.value);

          if (
            isAbsolute(local) ||
            local === ".." ||
            local.startsWith(`..${sep}`)
          ) {
            failures.push(diagnostic);
            continue;
          }

          if (fragment) {
            const anchors =
              headings.get(resolved) ??
              markdownAnchors(
                resolved === file
                  ? markdown
                  : yield* fs.readFileString(resolved)
              );

            headings.set(resolved, anchors);

            if (!anchors.has(fragment)) {
              failures.push(diagnostic);
            }
          }
        }
      }
    }

    if (failures.length > 0) {
      return yield* new SkillError({
        message: `check-links: ${failures.length} broken link(s)\n${failures.join("\n")}`,
      });
    }

    return "check-links: all relative markdown links resolve";
  }
);

if (import.meta.main) {
  runCheck(
    Effect.gen(function* checkSkillLinks() {
      const { resolve } = yield* Path.Path;
      const sources = Bun.argv.slice(2);

      if (sources.length > 0) {
        const fs = yield* FileSystem.FileSystem;
        const documents = [];

        for (const source of sources) {
          const file = resolve(repoRoot, source);
          documents.push({
            source,
            file,
            markdown: yield* fs.readFileString(file),
          });
        }

        return yield* checkMarkdownLinks(repoRoot, documents);
      }

      const { root, files } = yield* markdownFiles();

      const workspace = ["effect-ts", "testing"].some(
        (skill) => root === resolve(repoRoot, ".agents/skills", skill)
      );

      return yield* checkMarkdownLinks(workspace ? repoRoot : root, files);
    })
  );
}
