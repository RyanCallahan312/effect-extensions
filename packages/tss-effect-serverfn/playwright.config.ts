import { defineConfig, devices } from "@playwright/test";

const targets = ["basic", "services"].flatMap((app) =>
  ["dev", "preview"].map((mode) => ({ app, mode }))
);

export default defineConfig({
  expect: { timeout: 10_000 },
  forbidOnly: true,
  fullyParallel: false,
  projects: targets.map(({ app, mode }) => ({
    name: `${app}-${mode}`,
    metadata: { app, mode },
    // Why: Each worker owns one instance, including the example's in-memory state.
    workers: 1,
    testMatch: [`${app}.spec.ts`, "request-lifetime.spec.ts"],
  })),
  reporter: [["list"], ["./e2e/diagnostics.ts"], ["html", { open: "never" }]],
  retries: 0,
  testDir: "./e2e",
  timeout: 30_000,
  use: {
    ...devices["Desktop Chrome"],
    screenshot: "only-on-failure",
    trace: "retain-on-failure",
  },
  workers: targets.length,
});
