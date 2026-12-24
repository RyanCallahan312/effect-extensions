import { defineConfig } from "vitest/config";

export default defineConfig({
  envDir: false,
  test: {
    include: [".agents/skills/effect-ts/scripts/**/*.test.ts"],
    sequence: { concurrent: true },
    maxConcurrency: 3,
    testTimeout: 30_000,
  },
});
