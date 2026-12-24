import { BunServices } from "@effect/platform-bun";
import {
  Effect,
  FileSystem,
  Path,
  Redacted,
  Runtime,
  Schema,
  Stdio,
  Stream,
} from "effect";
import { parseSync } from "oxc-parser";

import { runMainStderr } from "./runtime-stderr.ts";

const prohibited =
  /@effect-diagnostics|@ts-(?:ignore|nocheck|expect-error)\b|(?:oxlint|eslint)-disable/iu;

const ignored = new Set(["node_modules", "dist", ".cache", ".turbo", ".git"]);

const artifacts = /^(?:reports|\.stryker-tmp|turbo\/generators\/templates)$/u;

class SuppressionsFound extends Schema.TaggedError<
  SuppressionsFound,
  { readonly brand: unique symbol }
>()("SuppressionsFound", { count: Schema.Int }) {
  override readonly [Runtime.errorExitCode] = 1;
  override readonly [Runtime.errorReported] = false;
}

class SuppressionParseFailed extends Schema.TaggedError<
  SuppressionParseFailed,
  { readonly brand: unique symbol }
>()("SuppressionParseFailed", {
  file: Schema.String,
  cause: Schema.Redacted(Schema.Unknown),
}) {
  override readonly [Runtime.errorExitCode] = 1;

  override get message() {
    return `Failed to parse ${this.file} for suppression comments.`;
  }
}

const lineStarts = (source: string): readonly number[] => {
  const starts = [0];

  for (let index = 0; index < source.length; index += 1) {
    const char = source[index];

    if (char === "\n") {
      starts.push(index + 1);
    } else if (char === "\r") {
      if (source[index + 1] === "\n") {
        index += 1;
      }

      starts.push(index + 1);
    }
  }

  return starts;
};

const locationOf = (starts: readonly number[], offset: number) => {
  let low = 0;
  let high = starts.length - 1;

  while (low < high) {
    const mid = Math.ceil((low + high) / 2);

    if ((starts[mid] ?? 0) <= offset) {
      low = mid;
    } else {
      high = mid - 1;
    }
  }

  return {
    line: low + 1,
    column: offset - (starts[low] ?? 0) + 1,
  };
};

const parseSuppressions = Effect.fnUntraced(function* parseSuppressions(
  filename: string,
  code: string
) {
  if (!prohibited.test(code)) {
    return [];
  }

  const parsed = yield* Effect.try({
    try: () => parseSync(filename, code),
    catch: (cause) =>
      new SuppressionParseFailed({
        file: filename,
        cause: Redacted.make(cause),
      }),
  });

  if (parsed.errors.length > 0) {
    return yield* new SuppressionParseFailed({
      file: filename,
      cause: Redacted.make(parsed.errors.map((error) => error.message)),
    });
  }

  const matched = parsed.comments.filter((comment) =>
    prohibited.test(comment.value)
  );

  if (matched.length === 0) {
    return [];
  }

  const starts = lineStarts(code);

  return matched.map((comment) => {
    const { line, column } = locationOf(starts, comment.start);

    return `${filename}:${line}:${column}: prohibited suppression\n`;
  });
});

// Why: TypeScript 7 no longer exposes a standalone parser, and oxlint filters
// disable directives before JS rules run. oxc-parser runs natively in Bun.
export const checkSuppressions = Effect.fn("Tooling.checkSuppressions")(
  function* checkSuppressions(targets: readonly string[]) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const stdio = yield* Stdio.Stdio;
    const pending = [...targets];
    let findings = 0;

    const scanFile = Effect.fn("Tooling.scanFile")(function* scanFile(
      file: string
    ) {
      const code = yield* fs.readFileString(file);

      const matches = yield* parseSuppressions(file, code);

      if (matches.length > 0) {
        yield* Stream.fromIterable(matches).pipe(Stream.run(stdio.stderr()));
        findings += matches.length;
      }
    });

    while (pending.length > 0) {
      const target = pending.pop();

      if (target === undefined) {
        break;
      }

      if ((yield* fs.stat(target)).type !== "Directory") {
        yield* scanFile(target);
        continue;
      }

      for (const entry of yield* fs.readDirectoryEntries(target)) {
        const file = path.join(target, entry.name);

        if (entry.type === "Directory") {
          const relative = path.relative(".", file).replaceAll("\\", "/");

          if (!ignored.has(entry.name) && !artifacts.test(relative)) {
            pending.push(file);
          }
        } else if (
          entry.type === "File" &&
          /\.(?:[cm]?[jt]s|[jt]sx)$/u.test(file)
        ) {
          yield* scanFile(file);
        }
      }
    }

    yield* findings > 0
      ? new SuppressionsFound({ count: findings })
      : Effect.void;
  }
);

runMainStderr(
  checkSuppressions(process.argv.slice(2)).pipe(
    Effect.provide(BunServices.layer)
  )
);
