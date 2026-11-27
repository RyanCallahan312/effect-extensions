import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readdirSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const cwd = fileURLToPath(new URL("..", import.meta.url));

const cleanEnvironment = Object.fromEntries(
  Object.entries(process.env).filter(
    ([key]) => !key.startsWith("SNOWFLAKE_") && key !== "NODE_TEST_CONTEXT"
  )
);

const configuredEnvironment = {
  ...cleanEnvironment,
  SNOWFLAKE_ACCOUNT: "example-account",
  SNOWFLAKE_ADBC_DRIVER: "/nonexistent/effect-snowflake-e2e-driver",
  SNOWFLAKE_DATABASE: "EXAMPLE_DB",
  SNOWFLAKE_PASSWORD: "credential-must-not-escape-cli",
  SNOWFLAKE_SCHEMA: "PUBLIC",
  SNOWFLAKE_USERNAME: "example-user",
  SNOWFLAKE_WAREHOUSE: "EXAMPLE_WH",
};

const run = (args, env) =>
  spawnSync(process.execPath, args, {
    cwd,
    encoding: "utf-8",
    env,
    timeout: 60_000,
  });

test("the compiled configuration CLI succeeds without a native driver", () => {
  const result = run(
    [".cache/examples/examples/check.js"],
    configuredEnvironment
  );

  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /configuration is valid/u);
  assert.doesNotMatch(
    result.stdout + result.stderr,
    /credential-must-not-escape-cli/u
  );
});

for (const example of [
  "query",
  "stream",
  "transaction",
  "arrow",
  "composition",
  "migrator",
]) {
  test(`the compiled ${example} CLI exits unsuccessfully with a sanitized native error`, () => {
    const result = run(
      [`.cache/examples/examples/${example}.js`],
      configuredEnvironment
    );

    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Snowflake database.open failed/u);
    assert.doesNotMatch(
      result.stdout + result.stderr,
      /credential-must-not-escape-cli/u
    );
    assert.doesNotMatch(
      result.stdout + result.stderr,
      /Could not load|cannot open shared object/u
    );
  });
}

test("the compiled configuration CLI fails clearly when settings are missing", () => {
  const result = run([".cache/examples/examples/check.js"], cleanEnvironment);
  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stderr, /SNOWFLAKE_ACCOUNT/u);
});

const e2eFiles = readdirSync(new URL("../.cache/examples/e2e", import.meta.url))
  .filter((name) => name.endsWith(".test.js"))
  .map((name) => `.cache/examples/e2e/${name}`);

const runE2e = (env) =>
  run(
    ["--test", "--test-concurrency=1", "--test-reporter=tap", ...e2eFiles],
    env
  );

test("the compiled E2E suite skips every live test without credentials", () => {
  assert.ok(e2eFiles.length > 1, "several live test files were compiled");
  const result = runE2e(cleanEnvironment);

  assert.equal(result.status, 0, result.stderr);
  assert.match(
    result.stdout,
    /# SKIP no live Snowflake credentials \(missing SNOWFLAKE_ACCOUNT/u
  );
  assert.match(result.stdout, /# pass 0/u);
  assert.match(result.stdout, /# fail 0/u);
  assert.doesNotMatch(result.stdout, /# skipped 0/u);
});

test("SNOWFLAKE_E2E=0 skips the live suite even with credentials", () => {
  const result = runE2e({ ...configuredEnvironment, SNOWFLAKE_E2E: "0" });

  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /# SKIP SNOWFLAKE_E2E=0 disables/u);
  assert.match(result.stdout, /# pass 0/u);
});

test("SNOWFLAKE_E2E=1 fails the live suite when settings are missing", () => {
  const result = runE2e({ ...cleanEnvironment, SNOWFLAKE_E2E: "1" });

  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stdout + result.stderr, /SNOWFLAKE_ACCOUNT/u);
  assert.match(result.stdout, /# skipped 0/u);
});
