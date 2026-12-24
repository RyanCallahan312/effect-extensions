import nodePath from "node:path";

import { BunServices } from "@effect/platform-bun";
import {
  Array as Arr,
  Order,
  Config,
  Console,
  Effect,
  FileSystem,
  Path,
  Runtime,
  Schema,
} from "effect";

import { runMainStderr } from "../../../../tools/runtime-stderr.ts";

export class SkillError extends Schema.TaggedError<
  SkillError,
  { readonly brand: unique symbol }
>()("SkillError", { message: Schema.String }) {
  override readonly [Runtime.errorReported] = false;
  override readonly [Runtime.errorExitCode] = 1;
}

export const runCheck = <E>(
  check: Effect.Effect<string, E, BunServices.BunServices>
) => {
  runMainStderr(
    check.pipe(
      Effect.provide(BunServices.layer),
      Effect.tap((message) => Console.log(message)),
      Effect.tapError((failure) =>
        Schema.is(SkillError)(failure)
          ? Console.error(failure.message)
          : Effect.void
      )
    )
  );
};

const defaultSkillRoot = nodePath.resolve(import.meta.dirname, "..");
export const repoRoot = nodePath.resolve(defaultSkillRoot, "../../..");

export const markdownFiles = Effect.fn("Skill.markdownFiles")(
  function* markdownFiles() {
    const { join, resolve } = yield* Path.Path;

    const root = resolve(
      yield* Config.String("EFFECT_SKILL_ROOT").pipe(
        Config.withDefault(defaultSkillRoot)
      )
    );

    const fs = yield* FileSystem.FileSystem;
    const entries = yield* fs.readDirectory(root, { recursive: true });
    const files = [];

    for (const source of Arr.sort(entries, Order.String)) {
      if (!source.endsWith(".md")) {
        continue;
      }

      const file = join(root, source);
      files.push({ source, file, markdown: yield* fs.readFileString(file) });
    }

    return { root, files };
  }
);

export const markdownBlocks = function* markdownBlocks(markdown: string) {
  const lines = markdown.split(/\r?\n/u);

  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i] ?? "";
    const opening = /^\s*(?<marker>`{3,}|~{3,})(?<info>.*)$/u.exec(line);
    const marker = opening?.[1];

    if (marker === undefined) {
      yield { kind: "prose" as const, line: i + 1, text: line };
      continue;
    }

    const closing = new RegExp(
      `^\\s*${marker[0]}{${marker.length},}\\s*$`,
      "u"
    );

    const start = i + 1;

    i = start;

    while (i < lines.length && !closing.test(lines[i] ?? "")) {
      i += 1;
    }

    yield {
      kind: "fence" as const,
      line: start + 1,
      text: lines.slice(start, i).join("\n"),
      info: opening?.[2]?.trim() ?? "",
      closed: i < lines.length,
    };
  }
};

export const proseLines = function* proseLines(markdown: string) {
  for (const block of markdownBlocks(markdown)) {
    if (block.kind === "prose") {
      yield [block.line - 1, block.text] as const;
    }
  }
};
