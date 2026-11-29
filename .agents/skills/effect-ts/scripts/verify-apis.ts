#!/usr/bin/env bun

import { extname, join, relative, resolve } from "node:path";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import { Config, Console, Effect, FileSystem } from "effect";
import type { PlatformError } from "effect";
import * as ts from "typescript/unstable/ast";

const defaultSkillRoot = resolve(import.meta.dir, "..");
const repoRoot = resolve(defaultSkillRoot, "../../..");
const sourceRoot = join(
  repoRoot,
  "packages/tss-effect-serverfn/node_modules/effect/src"
);
const banned = [
  [/\bEffect\.catchAll\b/g, "Effect.catch"],
  [/\bEffect\.either\b/g, "Effect.result"],
  [/\bEffect\.forkDaemon\b/g, "Effect.forkDetach"],
  [/\bEffect\.fork\s*\(/g, "Effect.forkChild / forkScoped / forkDetach"],
  [/\bLayer\.scoped\b/g, "Layer.effect"],
  [/\bContext\.(?:Tag|GenericTag)\b/g, "Context.Service"],
  [/\bEffect\.async\s*\(/g, "Effect.callback"],
  [/\bStream\.async\s*\(/g, "Stream.callback"],
  [/\bEffect\.transaction\b/g, "Effect.tx"],
  [/\bEffect\.retryTransaction\b/g, "Effect.txRetry"],
  [/\bEffect\.atomic\b/g, "Effect.tx"],
  [/\bEffect\.validateAll\b/g, "Effect.validate"],
  [/\bStream\.asyncPush\b/g, "Stream.callback"],
  [/\bStream\.asyncScoped\b/g, "Stream.callback"],
  [/\bStream\.asyncEffect\b/g, "Stream.callback"],
  [/\bStream\.flattenIterables\b/g, "Stream.flattenIterable"],
  [/\bChunk\.unsafeFromArray\b/g, "Chunk.fromArrayUnsafe"],
  [/\bCause\.isInterruptType\b/g, "Cause.isInterruptReason"],
  [/\bSchema\.makeUnsafe\b/g, "Schema.make"],
  [/\bServiceMap\./g, "Context"],
  [/\bSchema\.TaggedErrorClass\b/g, "Schema.TaggedError"],
  [/\bSchedule\.(?:both|either|take)\b/g, "Schedule.max / min / upTo"],
  [/effect\/unstable\//g, "effect/<public subpath> (check package exports)"],
] as const;

const apiSources = {
  Cache: "Cache.ts",
  Cause: "Cause.ts",
  Chunk: "Chunk.ts",
  Clock: "Clock.ts",
  Config: "Config.ts",
  ConfigProvider: "ConfigProvider.ts",
  Context: "Context.ts",
  SecureRandom: "crypto/SecureRandom.ts",
  Digest: "crypto/Digest.ts",
  WebCrypto: "crypto/WebCrypto.ts",
  Data: "Data.ts",
  DateTime: "DateTime.ts",
  Deferred: "Deferred.ts",
  Duration: "Duration.ts",
  Effect: "Effect.ts",
  Exit: "Exit.ts",
  Fiber: "Fiber.ts",
  Layer: "Layer.ts",
  Latch: "Latch.ts",
  ManagedRuntime: "ManagedRuntime.ts",
  Match: "Match.ts",
  Option: "Option.ts",
  PubSub: "PubSub.ts",
  Queue: "Queue.ts",
  Random: "Random.ts",
  Redacted: "Redacted.ts",
  Ref: "Ref.ts",
  Result: "Result.ts",
  Schedule: "Schedule.ts",
  Schema: "Schema.ts",
  SchemaTransformation: "SchemaTransformation.ts",
  Scope: "Scope.ts",
  Stream: "Stream.ts",
  TestClock: "testing/TestClock.ts",
  Activity: "workflow/Activity.ts",
  Entity: "cluster/Entity.ts",
  HttpClient: "http/HttpClient.ts",
  HttpClientRequest: "http/HttpClientRequest.ts",
  HttpClientResponse: "http/HttpClientResponse.ts",
  HttpIncomingMessage: "http/HttpIncomingMessage.ts",
  SqlClient: "sql/SqlClient.ts",
  SqlSchema: "sql/SqlSchema.ts",
  TestRunner: "cluster/TestRunner.ts",
  Workflow: "workflow/Workflow.ts",
  WorkflowEngine: "workflow/WorkflowEngine.ts",
} as const;
const markdownFencePattern = /^\s*(`{3,}|~{3,})(\w+)?/;
const inlineCodePattern = /(?<!`)`([^`\n]+)`(?!`)/g;
const scannedFenceLanguagePattern =
  /^(?:ts|tsx|typescript|mts|js|jsx|javascript)$/i;

// TypeScript 7 exposes a scanner, but no in-process createSourceFile API.
// Ignore comments and strings when inspecting member references; full example
// typechecking belongs to typecheck-examples.ts.
const tokens = Effect.fnUntraced(function* tokens(code: string) {
  const scanner = ts.createScanner(true, ts.LanguageVariant.Standard, code);
  const output: Array<{ text: string; line: number }> = [];
  let line = 0;
  let previousEnd = 0;
  let previousStart = -1;
  for (
    let kind = scanner.scan();
    kind !== ts.SyntaxKind.EndOfFile;
    kind = scanner.scan()
  ) {
    const start = scanner.getTokenStart();
    if (start <= previousStart) {
      return yield* Effect.fail(
        "verify-apis: scanner did not advance; typecheck this example directly"
      );
    }
    previousStart = start;
    line += (code.slice(previousEnd, start).match(/\n/g) ?? []).length;
    const text =
      kind === ts.SyntaxKind.StringLiteral ||
      kind === ts.SyntaxKind.NoSubstitutionTemplateLiteral
        ? ""
        : scanner.getTokenText();
    output.push({ text, line });
    previousEnd = start;
  }
  return output;
});

const exportedNames = (text: string) => {
  const source = text
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/^\s*\/\/.*$/gm, "");
  const symbols = new Set<string>();
  for (const match of source.matchAll(
    /^export\s+(?:declare\s+)?(?:abstract\s+)?(?:const|let|var|function|class|interface|type|enum|namespace)\s+([\w$]+)/gm
  )) {
    if (match[1]) {
      symbols.add(match[1]);
    }
  }
  for (const match of source.matchAll(/^export\s+(?:type\s+)?\{([^}]+)\}/gm)) {
    for (const entry of (match[1] ?? "").split(",")) {
      const name = entry.trim().split(/\s+/).at(-1);
      if (name) {
        symbols.add(name);
      }
    }
  }
  return symbols;
};

type SourceUnit = {
  readonly code: string;
  readonly line: number;
  readonly source: string;
  readonly validateSyntax: boolean;
};

const markdownUnits = (source: string, markdown: string): SourceUnit[] => {
  const lines = markdown.split("\n");
  const units: SourceUnit[] = [];
  let fenceMarker: string | undefined;
  let fenceLanguage = "";
  let fenceStart = 0;
  let fenceBody: string[] = [];
  for (let index = 0; index < lines.length; index++) {
    const line = lines[index] ?? "";
    if (!fenceMarker) {
      const opening = line.match(markdownFencePattern);
      if (opening?.[1]) {
        fenceMarker = opening[1];
        fenceLanguage = opening[2] ?? "";
        fenceStart = index + 2;
        fenceBody = [];
        continue;
      }
      for (const match of line.matchAll(inlineCodePattern)) {
        if (match[1]) {
          units.push({
            code: match[1],
            line: index + 1,
            source,
            validateSyntax: false,
          });
        }
      }
      continue;
    }
    const closing = new RegExp(
      `^\\s*${fenceMarker[0]}{${fenceMarker.length},}\\s*$`
    );
    if (closing.test(line)) {
      if (scannedFenceLanguagePattern.test(fenceLanguage)) {
        units.push({
          code: fenceBody.join("\n"),
          line: fenceStart,
          source,
          validateSyntax: true,
        });
      }
      fenceMarker = undefined;
      continue;
    }
    fenceBody.push(line);
  }
  return units;
};

const importedNamespaces = (source: string) => {
  const imports = new Map<string, string>();
  for (const match of source.matchAll(
    /\bimport\s+(?:type\s+)?\{([^}]+)\}\s+from\s+["']effect(?:\/[^"']+)?["']/g
  )) {
    for (const entry of (match[1] ?? "").split(",")) {
      const [exported, local = exported] = entry
        .trim()
        .replace(/^type\s+/, "")
        .split(/\s+as\s+/);
      if (!exported || !local) {
        continue;
      }
      if (exported in apiSources) {
        imports.set(local, exported);
      }
    }
  }
  return imports;
};

const verifyApis = Effect.gen(function* verifyApis() {
  const skillRoot = resolve(
    yield* Config.String("EFFECT_SKILL_ROOT").pipe(Config.withDefault(defaultSkillRoot))
  );
  const fs = yield* FileSystem.FileSystem;
  const exportedSymbols = new Map<string, Set<string>>();
  for (const [namespace, path] of Object.entries(apiSources)) {
    const text = yield* fs.readFileString(join(sourceRoot, path));
    exportedSymbols.set(namespace, exportedNames(text));
  }

  const failures: string[] = [];
  const checkUnit = Effect.fnUntraced(function* checkUnit(unit: SourceUnit) {
    for (const [pattern, replacement] of banned) {
      pattern.lastIndex = 0;
      const match = pattern.exec(unit.code);
      if (match) {
        failures.push(
          `${unit.source}:${unit.line} ${match[0]} -> ${replacement}`
        );
      }
    }
    if (!unit.validateSyntax) {
      for (const [namespace, symbols] of exportedSymbols) {
        const memberPattern = new RegExp(
          `(?<![\\w/])${namespace}\\.([A-Za-z_$][\\w$]*)`,
          "g"
        );
        for (const match of unit.code.matchAll(memberPattern)) {
          if (match[1] && !symbols.has(match[1])) {
            failures.push(
              `${unit.source}:${unit.line} ${namespace}.${match[1]} is not exported by installed ${namespace}`
            );
          }
        }
      }
      return;
    }
    const imports = importedNamespaces(unit.code);
    const sourceTokens = yield* tokens(unit.code);
    for (let index = 0; index < sourceTokens.length - 2; index++) {
      const token = sourceTokens[index];
      const dot = sourceTokens[index + 1];
      const member = sourceTokens[index + 2];
      if (!token || dot?.text !== "." || !member) {
        continue;
      }
      const namespace = imports.get(token.text);
      const symbols = namespace ? exportedSymbols.get(namespace) : undefined;
      if (namespace && symbols && !symbols.has(member.text)) {
        failures.push(
          `${unit.source}:${unit.line + token.line} ${namespace}.${member.text} is not exported by installed ${namespace}`
        );
      }
    }
  });

  const visit = Effect.fnUntraced(function* visitDirectory(
    directory: string
  ): Effect.fn.Return<void, PlatformError.PlatformError | string> {
    for (const entry of yield* fs.readDirectory(directory)) {
      // The skill's own validators aren't examples.
      if (directory === skillRoot && entry === "scripts") continue;
      const path = join(directory, entry);
      if ((yield* fs.stat(path)).type === "Directory") {
        yield* visit(path);
        continue;
      }
      const extension = extname(path);
      if (
        ![".md", ".ts", ".tsx"].includes(extension) ||
        path.endsWith(".test.ts")
      )
        continue;
      const source = relative(skillRoot, path);
      const code = yield* fs.readFileString(path);
      if (extension === ".md") {
        for (const unit of markdownUnits(source, code)) yield* checkUnit(unit);
      } else {
        yield* checkUnit({ source, code, line: 1, validateSyntax: true });
      }
    }
  });
  yield* visit(skillRoot);

  if (failures.length > 0) {
    return yield* Effect.fail(
      `verify-apis: ${failures.length} stale API reference(s)\n${failures.join("\n")}`
    );
  }
});

NodeRuntime.runMain(
  verifyApis.pipe(
    Effect.provide(NodeFileSystem.layer),
    Effect.matchEffect({
      onFailure: (error) => {
        process.exitCode = 1;
        return Console.error(error);
      },
      onSuccess: () =>
        Console.log("verify-apis: installed Effect API references resolve"),
    })
  )
);
