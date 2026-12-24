import { readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";

import rules from "@rc312/oxlint-rules";
import starterRules from "@rc312/oxlint-rules/configs/effect-starter";
import effectStrict from "@rc312/oxlint-rules/configs/effect-strict";
import strictRules from "@rc312/oxlint-rules/configs/strict";
import { defineConfig } from "oxlint";
import type { OxlintOverride } from "oxlint";
import core from "ultracite/oxlint/core";

import manifest from "./package.json" with { type: "json" };

const packagePatterns = manifest.workspaces.filter((dir) => dir !== "tools");
const packages = new URL("packages/", import.meta.url);

const sourceRoots = readdirSync(fileURLToPath(packages), {
  withFileTypes: true,
})
  .filter((entry) => entry.isDirectory())
  .map(({ name }) => `packages/${name}/src`);

const extensions = "{ts,tsx,mts,cts,js,jsx,mjs,cjs}";
const packageFiles = packagePatterns.map((dir) => `${dir}/**/*.${extensions}`);

const sourceFiles = packagePatterns.map(
  (dir) => `${dir}/src/**/*.${extensions}`
);

const sourceOverrides = sourceRoots.map((rootDir): OxlintOverride => ({
  files: [`${rootDir}/**/*.{ts,tsx,mts,cts}`],
  rules: { "strict/prefer-source-imports": ["error", { rootDir }] },
}));

const restrictedTestImports = ["bun:test", "node:module", "module"];

const vitestConfigs = [
  "vitest*.config",
  "vitest*.config.*",
  "**/vitest*.config",
  "**/vitest*.config.*",
];

const packageExclusions = [
  "packages/*/examples/*/src/**",
  "packages/*/test/fixtures/**/src/**",
  ...packagePatterns.map((dir) => `${dir}/src/**`),
  ...packagePatterns.map((dir) => `${dir}/vitest*.config.{ts,mts,mjs,js}`),
];

export default defineConfig({
  env: core.env,
  extends: [core, rules, strictRules, effectStrict, starterRules],
  ignorePatterns: [...core.ignorePatterns, ".agents/**", "**/routeTree.gen.ts"],
  jsPlugins: ["./tools/oxlint-package-tests.ts"],
  options: {
    typeAware: true,
    denyWarnings: true,
    reportUnusedDisableDirectives: "error",
  },
  overrides: [
    {
      files: packageFiles,
      excludeFiles: packageExclusions,
      plugins: [...core.plugins, "vitest"],
      rules: {
        "vitest/no-focused-tests": "error",
        "vitest/no-disabled-tests": "error",
        "strict/no-manual-test-process-control": "error",
        "strict/no-absolute-paths-in-tests": "error",
        "no-restricted-imports": [
          "error",
          { paths: restrictedTestImports, patterns: vitestConfigs },
        ],
        "package-tests/no-restricted-dynamic-import": "error",
        "package-tests/no-bun-env": "error",
        "package-tests/no-vitest-patching": "error",
        "package-tests/no-flaky-test": "error",
      },
    },
    {
      files: ["packages/*/test/**/*.ts", "packages/*/examples/*/**/*.test.ts"],
      excludeFiles: [...packageExclusions, "**/*.oracle.ts"],
      rules: {
        "no-restricted-imports": [
          "error",
          {
            paths: restrictedTestImports,
            patterns: [
              ...vitestConfigs,
              "*.oracle",
              "*.oracle.*",
              "**/*.oracle",
              "**/*.oracle.*",
            ],
          },
        ],
        "package-tests/no-manual-runner": "error",
        "package-tests/no-redundant-scope": "error",
        "package-tests/require-property-seed": "error",
      },
    },
    {
      files: sourceFiles,
      rules: {
        "package-tests/no-restricted-dynamic-import": "error",
      },
    },
    {
      files: ["**/src/**/*.{ts,tsx,mts,cts,js,jsx,mjs,cjs}"],
      rules: {
        "package-tests/no-bun-env": "error",
        "no-console": "error",
        "node/no-process-env": "error",
        "strict/no-node-builtins": "error",
      },
    },
    {
      files: ["**/src/**/*.{ts,tsx,mts,cts,js,jsx,mjs,cjs}"],
      rules: {
        "no-restricted-imports": [
          "error",
          {
            patterns: [
              "@*/testing",
              "@*/testing/*",
              "vitest",
              "vitest/*",
              "@effect/vitest",
              "@effect/vitest/*",
              "bun:test",
              "@tanstack/oracles",
              "@tanstack/oracles/*",
              "fast-check",
              "fast-check/*",
            ],
          },
        ],
      },
    },
    {
      files: ["packages/tss-effect-serverfn/src/index.ts"],
      rules: { "oxc/no-barrel-file": ["error", { threshold: 250 }] },
    },
    ...sourceOverrides,
  ],
  rules: {
    "no-sequences": ["error", { allowInParentheses: false }],
    "no-restricted-globals": ["error", "global"],
    "typescript/ban-ts-comment": [
      "error",
      {
        "ts-expect-error": true,
        "ts-ignore": true,
        "ts-nocheck": true,
        "ts-check": false,
      },
    ],
    "anti-slop/no-disabled-type-assertion-rules": "error",
    "package-tests/no-effect-diagnostics-comment": "error",
    "anti-slop/max-ternary-depth": "error",
    "anti-slop/no-conditional-spread": "error",
    "anti-slop/no-dev-env-branch": "error",
    "anti-slop/no-instanceof": "error",
    "anti-slop-effect/no-service-parameters": "error",
    "anti-slop-effect/require-operation-span": "error",
    "anti-slop-effect/require-service-make-layer": "error",
    "anti-slop-effect/stream-large-files": "error",
    "strict/no-incidental-facade": [
      "error",
      {
        allowedFacades: [
          "packages/tss-effect-serverfn/test/fixtures/start/src/server.js",
          ...packagePatterns.map((dir) => `${dir}/src/index.ts`),
        ],
      },
    ],
  },
});
