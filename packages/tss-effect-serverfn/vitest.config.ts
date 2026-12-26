import { fileURLToPath } from "node:url";

import { testOptions } from "@extensions/tooling/test-options";
import { defineConfig } from "vitest/config";

export default defineConfig({
  resolve: {
    alias: [
      {
        find: /^#(?<module>.+)\.ts$/u,
        replacement: fileURLToPath(new URL("src/$1.ts", import.meta.url)),
      },
    ],
  },
  test: {
    ...testOptions(),
    coverage: {
      provider: "v8",
      reportsDirectory: ".cache/coverage",
      include: ["src/**/*.ts"],
      reporter: ["text-summary", "json-summary", "html"],
      thresholds: { statements: 99, branches: 94, functions: 99, lines: 99 },
    },
    include: ["test/**/*.test.ts"],
    testTimeout: 15_000,
  },
});
