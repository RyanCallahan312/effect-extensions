#!/usr/bin/env bun

import {
  dirname,
  extname,
  isAbsolute,
  join,
  relative,
  resolve,
  sep,
} from "node:path";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import { Config, Console, Effect, FileSystem } from "effect";
import type { PlatformError } from "effect";

const defaultSkillRoot = resolve(import.meta.dir, "..");
const repoRoot = resolve(defaultSkillRoot, "../../..");
const linkPattern = /(?<!!)\[[^\]]+\]\(([^)]+)\)/g;
const headingPattern = /^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$/;
const fencePattern = /^\s{0,3}(`{3,}|~{3,})/;

const slug = (heading: string) =>
  heading
    .trim()
    .toLowerCase()
    .replace(/<[^>]+>/g, "")
    .replace(/[`*_~]/g, "")
    .replace(/[^\p{L}\p{N}\s-]/gu, "")
    .replace(/\s+/g, "-");

function* proseLines(markdown: string) {
  let fenceMarker: string | undefined;
  for (const entry of markdown.split("\n").entries()) {
    const [, line] = entry;
    const fence = line.match(fencePattern)?.[1];
    if (fence) {
      if (!fenceMarker) {
        fenceMarker = fence;
      } else if (
        fence[0] === fenceMarker[0] &&
        fence.length >= fenceMarker.length
      ) {
        fenceMarker = undefined;
      }
      continue;
    }
    if (!fenceMarker) yield entry;
  }
}

const markdownAnchors = (markdown: string) => {
  const anchors = new Set<string>();
  const duplicates = new Map<string, number>();
  for (const [, line] of proseLines(markdown)) {
    const heading = line.match(headingPattern)?.[1];
    if (!heading) {
      continue;
    }
    const base = slug(heading);
    const count = duplicates.get(base) ?? 0;
    duplicates.set(base, count + 1);
    anchors.add(count === 0 ? base : `${base}-${count}`);
  }
  return anchors;
};

const checkLinks = Effect.gen(function* checkLinks() {
  const override = yield* Config.String("EFFECT_SKILL_ROOT").pipe(
    Config.withDefault(undefined)
  );
  const skillRoot = resolve(override ?? defaultSkillRoot);
  const allowedRoot = override ? skillRoot : repoRoot;
  const fs = yield* FileSystem.FileSystem;
  const failures: string[] = [];
  const checkFile = Effect.fnUntraced(function* checkFile(file: string) {
    const markdown = yield* fs.readFileString(file);
    for (const [index, line] of proseLines(markdown)) {
      for (const [, rawTarget] of line.matchAll(linkPattern)) {
        if (!rawTarget || /^[a-z]+:/i.test(rawTarget)) continue;
        const [targetPath = "", encodedFragment] = rawTarget.split("#", 2);
        const resolved = resolve(dirname(file), targetPath || file);
        const fromAllowedRoot = relative(allowedRoot, resolved);
        const diagnostic = `${relative(skillRoot, file)}:${index + 1} -> ${rawTarget}`;
        if (
          isAbsolute(fromAllowedRoot) ||
          fromAllowedRoot === ".." ||
          fromAllowedRoot.startsWith(`..${sep}`) ||
          !(yield* Effect.isSuccess(fs.access(resolved)))
        ) {
          failures.push(diagnostic);
          continue;
        }
        if (encodedFragment && extname(resolved) === ".md") {
          const fragment = yield* Effect.try({
            try: () => decodeURIComponent(encodedFragment).toLowerCase(),
            catch: () =>
              `check-links: invalid fragment encoding\n${diagnostic}`,
          });
          const target =
            resolved === file ? markdown : yield* fs.readFileString(resolved);
          if (!markdownAnchors(target).has(fragment)) failures.push(diagnostic);
        }
      }
    }
  });

  const visit = Effect.fnUntraced(function* visitDirectory(
    directory: string
  ): Effect.fn.Return<void, PlatformError.PlatformError | string> {
    for (const entry of yield* fs.readDirectory(directory)) {
      const path = join(directory, entry);
      if ((yield* fs.stat(path)).type === "Directory") {
        yield* visit(path);
      } else if (extname(path) === ".md") {
        yield* checkFile(path);
      }
    }
  });
  yield* visit(skillRoot);

  if (failures.length > 0) {
    return yield* Effect.fail(
      `check-links: ${failures.length} broken link(s)\n${failures.join("\n")}`
    );
  }
});

NodeRuntime.runMain(
  checkLinks.pipe(
    Effect.provide(NodeFileSystem.layer),
    Effect.matchEffect({
      onFailure: (error) => {
        process.exitCode = 1;
        return Console.error(error);
      },
      onSuccess: () =>
        Console.log("check-links: all relative markdown links resolve"),
    })
  )
);
