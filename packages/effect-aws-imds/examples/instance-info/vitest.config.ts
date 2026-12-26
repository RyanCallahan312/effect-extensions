import { testOptions } from "@extensions/tooling/test-options";
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    ...testOptions(),
    include: ["e2e/**/*.test.ts"],
    testTimeout: 30_000,
  },
});
