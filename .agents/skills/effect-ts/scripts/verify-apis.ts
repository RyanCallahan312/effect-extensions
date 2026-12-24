#!/usr/bin/env bun
import nodePath from "node:path";

import { Effect, FileSystem, Path } from "effect";

import {
  markdownBlocks,
  markdownFiles,
  repoRoot,
  runCheck,
  SkillError,
} from "./_shared.ts";

const sourceRoot = nodePath.join(repoRoot, "node_modules/effect/src");

const bunDist = nodePath.join(
  repoRoot,
  "node_modules/@effect/platform-bun/dist"
);

const banned = [
  [/\bEither\./gu, "Result"],
  [/\bEffect\.catchAll\b/gu, "Effect.catch"],
  [/\bEffect\.either\b/gu, "Effect.result"],
  [/\bEffect\.forkDaemon\b/gu, "Effect.forkDetach"],
  [/\bEffect\.fork\s*\(/gu, "Effect.forkChild / forkScoped / forkDetach"],
  [/\bLayer\.scoped\b/gu, "Layer.effect"],
  [/\bContext\.(?:Tag|GenericTag)\b/gu, "Context.Service"],
  [/\bEffect\.async\s*\(/gu, "Effect.callback"],
  [/\bStream\.async\s*\(/gu, "Stream.callback"],
  [/\bEffect\.transaction\b/gu, "Effect.tx"],
  [/\bEffect\.retryTransaction\b/gu, "Effect.txRetry"],
  [/\bEffect\.atomic\b/gu, "Effect.tx"],
  [/\bEffect\.validateAll\b/gu, "Effect.validate"],
  [/\bStream\.asyncPush\b/gu, "Stream.callback"],
  [/\bStream\.asyncScoped\b/gu, "Stream.callback"],
  [/\bStream\.asyncEffect\b/gu, "Stream.callback"],
  [/\bStream\.flattenIterables\b/gu, "Stream.flattenIterable"],
  [/\bChunk\.unsafeFromArray\b/gu, "Chunk.fromArrayUnsafe"],
  [/\bCause\.isInterruptType\b/gu, "Cause.isInterruptReason"],
  [/\bSchema\.makeUnsafe\b/gu, "Schema.make"],
  [/\bServiceMap\./gu, "Context"],
  [/\bSchema\.TaggedErrorClass\b/gu, "Schema.TaggedError"],
  [/\bSchedule\.(?:both|either|take)\b/gu, "Schedule.max / min / upTo"],
  [/effect\/unstable\//gu, "effect/<public subpath> (check package exports)"],
  [/@effect\/(?:platform|schema)(?![\w-])/gu, "effect/<public subpath>"],
] as const;

const apiSources = [
  "ai/Chat.ts",
  "process/ChildProcess.ts",
  "process/ChildProcessSpawner.ts",
  "cli/Command.ts",
  "crypto/SecureRandom.ts",
  "crypto/Digest.ts",
  "crypto/WebCrypto.ts",
  "ai/Decision.ts",
  "ai/DecisionModel.ts",
  "encoding/Hex.ts",
  "ai/LanguageModel.ts",
  "persistence/RateLimiter.ts",
  "rpc/Rpc.ts",
  "rpc/RpcClient.ts",
  "rpc/RpcGroup.ts",
  "rpc/RpcServer.ts",
  "testing/TestClock.ts",
  "testing/TestSchema.ts",
  "schema/VariantSchema.ts",
  "encoding/Yaml.ts",
  "encoding/Zip.ts",
  "workflow/Activity.ts",
  "cluster/Entity.ts",
  "http/FindMyWay.ts",
  "http-api/HttpApi.ts",
  "http-api/HttpApiEndpoint.ts",
  "http-api/HttpApiGroup.ts",
  "http/HttpClient.ts",
  "http/HttpClientRequest.ts",
  "http/HttpClientResponse.ts",
  "http/HttpIncomingMessage.ts",
  "http/HttpRouter.ts",
  "http/HttpServerRespondable.ts",
  "http/HttpServerResponse.ts",
  "http-api/OpenApi.ts",
  "sql/SqlClient.ts",
  "sql/SqlSchema.ts",
  "cluster/TestRunner.ts",
  "workflow/Workflow.ts",
  "workflow/WorkflowEngine.ts",
];

const inlineCodePattern = /(?<!`)`(?<code>[^`\n]+)`(?!`)/gu;

const scanExports = (text: string, symbols: Set<string>) => {
  const source = text
    .replaceAll(/\/\*[\s\S]*?\*\//gu, "")
    .replaceAll(/^\s*\/\/.*$/gmu, "");

  for (const match of source.matchAll(
    /^export\s+(?:declare\s+)?(?:abstract\s+)?(?:const|let|var|function|class|interface|type|enum|namespace)\s+(?<name>[\w$]+)/gmu
  )) {
    if (match[1]) {
      symbols.add(match[1]);
    }
  }

  for (const match of source.matchAll(
    /^export\s+(?:type\s+)?\{(?<entries>[^}]+)\}/gmu
  )) {
    for (const entry of (match[1] ?? "").split(",")) {
      const name = entry.trim().split(/\s+/u).at(-1);

      if (name !== undefined && name !== "") {
        symbols.add(name);
      }
    }
  }
};

const verifyApis = Effect.gen(function* verifyApis() {
  const { join, basename } = yield* Path.Path;
  const fs = yield* FileSystem.FileSystem;
  const exportedSymbols = new Map<string, Set<string>>();

  const rootModules = (yield* fs.readDirectory(sourceRoot)).filter((file) =>
    /^[A-Z]\w*\.ts$/u.test(file)
  );

  for (const path of [...rootModules, ...apiSources]) {
    const namespace = basename(path, ".ts");
    const symbols = new Set<string>();
    scanExports(yield* fs.readFileString(join(sourceRoot, path)), symbols);
    exportedSymbols.set(namespace, symbols);
  }

  for (const file of yield* fs.readDirectory(bunDist)) {
    if (!/^Bun\w+\.d\.ts$/u.test(file)) {
      continue;
    }

    const namespace = basename(file, ".d.ts");
    const symbols = new Set<string>();
    scanExports(yield* fs.readFileString(join(bunDist, file)), symbols);
    exportedSymbols.set(namespace, symbols);
  }

  const failures: string[] = [];

  const checkBanned = (code: string, location: string) => {
    for (const [pattern, replacement] of banned) {
      for (const match of code.matchAll(pattern)) {
        if (code[match.index - 1] === ".") {
          continue;
        }

        failures.push(`${location} ${match[0]} -> ${replacement}`);
        break;
      }
    }
  };

  const checkInline = (code: string, location: string) => {
    checkBanned(code, location);

    for (const [reference, namespace, member] of code.matchAll(
      /(?<![\w/.])(?<namespace>[A-Z][\w$]*)\.(?<member>[A-Za-z_$][\w$]*)/gu
    )) {
      if (
        namespace &&
        member &&
        exportedSymbols.get(namespace)?.has(member) === false
      ) {
        failures.push(
          `${location} ${reference} is not exported by installed ${namespace}`
        );
      }
    }
  };

  const { files } = yield* markdownFiles();

  for (const { source, markdown } of files) {
    for (const block of markdownBlocks(markdown)) {
      if (block.kind === "prose") {
        for (const [, code] of block.text.matchAll(inlineCodePattern)) {
          if (code) {
            checkInline(code, `${source}:${block.line}`);
          }
        }
      } else if (/^(?:ts|typescript)\b/iu.test(block.info)) {
        for (const [offset, line] of block.text.split("\n").entries()) {
          checkBanned(line, `${source}:${block.line + offset}`);
        }
      }
    }
  }

  if (failures.length > 0) {
    return yield* new SkillError({
      message: `verify-apis: ${failures.length} stale API reference(s)\n${failures.join("\n")}`,
    });
  }

  return "verify-apis: installed Effect API references resolve";
});

runCheck(verifyApis);
