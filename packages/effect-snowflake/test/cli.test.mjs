import assert from "node:assert/strict";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { Effect, FileSystem, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

const cwd = fileURLToPath(new URL("..", import.meta.url));

// Never inherit parent credentials, Node flags, or node:test worker state.
const cleanEnvironment = {};

const configuredEnvironment = {
  SNOWFLAKE_ACCOUNT: "example-account",
  SNOWFLAKE_ADBC_DRIVER: "/nonexistent/effect-snowflake-e2e-driver",
  SNOWFLAKE_AUTHENTICATOR: "auth_snowflake",
  SNOWFLAKE_DATABASE: "EXAMPLE_DB",
  SNOWFLAKE_PASSWORD: "credential-must-not-escape-cli",
  SNOWFLAKE_SCHEMA: "PUBLIC",
  SNOWFLAKE_USERNAME: "example-user",
  SNOWFLAKE_WAREHOUSE: "EXAMPLE_WH",
};

const collectOutput = (stream, onOutput = () => Effect.void) =>
  stream.pipe(
    Stream.decodeText(),
    Stream.runFoldEffect(
      () => "",
      (output, chunk) =>
        output.length + chunk.length > 1_048_576
          ? Effect.fail(
              new Error("Child output exceeded the test capture limit")
            )
          : onOutput(output, output + chunk).pipe(Effect.as(output + chunk))
    )
  );

// Signal only the launcher without pausing output to await group exit.
const signalLauncher = (pid, signal) =>
  Effect.try(() => process.kill(pid, signal));

const run = Effect.fnUntraced(
  function* runNode(args, env, options = {}) {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

    const child = yield* spawner.spawn(
      ChildProcess.make(process.execPath, args, {
        cwd: options.cwd ?? cwd,
        // Node otherwise propagates coverage even with an explicit environment.
        env: { ...env, NODE_V8_COVERAGE: "" },
        extendEnv: false,
        forceKillAfter: "1 second",
        stdin: "ignore",
      })
    );

    const fs = yield* FileSystem.FileSystem;

    // A detached worker may still hold stdout open after its launcher exits.
    const status = options.signal
      ? child.exitCode.pipe(
          Effect.tap(() =>
            fs
              .readFileString(path.join(options.cwd, "released"))
              .pipe(
                Effect.tap((marker) =>
                  Effect.sync(() => assert.equal(marker, "interrupted"))
                )
              )
          )
        )
      : child.exitCode;

    const result = yield* Effect.all(
      {
        status,
        stderr: collectOutput(child.stderr),
        stdout: collectOutput(child.stdout, (previous, output) =>
          options.signal &&
          !previous.includes("fixture acquired") &&
          output.includes("fixture acquired")
            ? signalLauncher(child.pid, options.signal)
            : Effect.void
        ),
      },
      { concurrency: 3 }
    );

    assert.ok(
      !/(?:credential|token)-must-not-escape-cli/u.test(
        result.stdout + result.stderr
      ),
      "child output must not contain credentials"
    );

    return result;
  },
  Effect.scoped,
  Effect.timeout("60 seconds")
);

const testEffect = (name, workflow, timeout = 125_000) =>
  test(name, { timeout }, ({ signal }) =>
    Effect.runPromise(
      Effect.gen(workflow).pipe(Effect.provide(NodeServices.layer)),
      { signal }
    )
  );

testEffect(
  "child Node does not inherit Snowflake credentials or test-runner state",
  function* checkEnvironment() {
    assert.ok(process.env.NODE_TEST_CONTEXT, "must run inside node --test");

    const result = yield* run(
      [
        "--eval",
        `console.log(!process.env.NODE_TEST_CONTEXT && !process.env.NODE_OPTIONS &&
          !Object.keys(process.env).some(key => key.startsWith("SNOWFLAKE_")));`,
      ],
      cleanEnvironment
    );

    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout.trim(), "true");
  }
);

testEffect(
  "the compiled configuration CLI succeeds without a native driver",
  function* checkConfiguration() {
    const result = yield* run(
      [".cache/examples/examples/check.js"],
      configuredEnvironment
    );

    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /configuration is valid/u);
  }
);

for (const example of [
  "query",
  "stream",
  "transaction",
  "arrow",
  "composition",
  "migrator",
]) {
  testEffect(
    `the compiled ${example} CLI exits unsuccessfully with a sanitized native error`,
    function* checkNativeFailure() {
      const result = yield* run(
        [`.cache/examples/examples/${example}.js`],
        configuredEnvironment
      );

      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stderr, /Snowflake database.open failed/u);
      assert.doesNotMatch(
        result.stdout + result.stderr,
        /Could not load|cannot open shared object/u
      );
    }
  );
}

testEffect(
  "the compiled configuration CLI fails clearly when settings are missing",
  function* checkMissingConfiguration() {
    const result = yield* run(
      [".cache/examples/examples/check.js"],
      cleanEnvironment
    );

    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /SNOWFLAKE_ACCOUNT/u);
  }
);

const runE2e = Effect.fnUntraced(function* runLiveTests(env) {
  const fs = yield* FileSystem.FileSystem;

  const directory = fileURLToPath(
    new URL("../.cache/examples/e2e", import.meta.url)
  );

  const e2eFiles = (yield* fs.readDirectory(directory))
    .filter((name) => name.endsWith(".test.js"))
    .map((name) => `.cache/examples/e2e/${name}`);

  assert.ok(e2eFiles.length > 1, "several live test files were compiled");

  return yield* run(
    ["--test", "--test-concurrency=1", "--test-reporter=tap", ...e2eFiles],
    env
  );
});

testEffect(
  "the compiled E2E suite skips every live test without credentials",
  function* checkNoCredentials() {
    const result = yield* runE2e(cleanEnvironment);

    assert.equal(result.status, 0, result.stderr);
    assert.match(
      result.stdout,
      /# SKIP no live Snowflake credentials \(missing SNOWFLAKE_ACCOUNT/u
    );
    assert.match(result.stdout, /# pass 0/u);
    assert.match(result.stdout, /# fail 0/u);
    assert.match(result.stdout, /# skipped [1-9]\d*/u);
  }
);

testEffect(
  "SNOWFLAKE_E2E=0 skips the live suite even with credentials",
  function* checkOptOut() {
    const result = yield* runE2e({
      ...configuredEnvironment,
      SNOWFLAKE_E2E: "0",
    });

    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /# SKIP SNOWFLAKE_E2E=0 disables/u);
    assert.match(result.stdout, /# pass 0/u);
    assert.match(result.stdout, /# fail 0/u);
    assert.match(result.stdout, /# skipped [1-9]\d*/u);
  }
);

testEffect(
  "SNOWFLAKE_E2E=1 fails the live suite when settings are missing",
  function* checkOptIn() {
    const result = yield* runE2e({ SNOWFLAKE_E2E: "1" });

    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stdout + result.stderr, /SNOWFLAKE_ACCOUNT/u);
    assert.match(result.stdout, /# skipped 0/u);
  }
);

const preflight = (env) => run([".cache/examples/e2e/run.js"], env);

const compiledRunner = fileURLToPath(
  new URL("../.cache/examples/e2e/run.js", import.meta.url)
);

const fixture = (name) => new URL(`../e2e/fixtures/${name}`, import.meta.url);

const runWorkerFixtures = Effect.fnUntraced(function* runWorkers(
  sources,
  signal
) {
  const fs = yield* FileSystem.FileSystem;
  const directory = yield* fs.makeTempDirectoryScoped();
  const tests = path.join(directory, ".cache/examples/e2e");
  yield* fs.makeDirectory(tests, { recursive: true });
  yield* fs.writeFileString(
    path.join(directory, "package.json"),
    JSON.stringify({ type: "module" })
  );

  for (const [index, source] of sources.entries()) {
    yield* fs.writeFileString(path.join(tests, `${index}.test.js`), source);
  }

  return yield* run(
    [compiledRunner],
    { SNOWFLAKE_E2E: "0" },
    {
      cwd: directory,
      signal,
    }
  );
}, Effect.scoped);

if (process.platform !== "win32") {
  testEffect(
    "the compiled example releases SIGINT if SIGTERM registration fails",
    function* partialSignalSetup() {
      const result = yield* run(
        [
          "--input-type=module",
          "--eval",
          `import assert from "node:assert/strict";
           import { Console } from "effect";
           import { runMain } from "./.cache/examples/examples/main.js";
           const before = process.listeners("SIGINT");
           process.on("newListener", (name) => {
             if (name === "SIGTERM") throw new Error("SIGTERM registration failed");
           });
           process.once("exit", () => {
             assert.deepEqual(process.listeners("SIGINT"), before);
             console.log("listeners restored");
           });
           runMain(Console.log("unexpected program start"));`,
        ],
        cleanEnvironment
      );

      assert.equal(result.status, 1, result.stderr);
      assert.equal(result.stdout.trim(), "listeners restored", result.stderr);
      assert.match(result.stderr, /SIGTERM registration failed/u);
    }
  );

  testEffect(
    "signaling a reaped launcher fails with ESRCH",
    function* reapedLauncher() {
      const pid = yield* ChildProcess.make(process.execPath, ["--version"], {
        env: cleanEnvironment,
        extendEnv: false,
        stdout: "ignore",
      }).pipe(
        Effect.flatMap((child) => Effect.as(child.exitCode, child.pid)),
        Effect.scoped
      );

      // Signal 0 checks existence without disturbing a process if its PID was reused.
      const failure = yield* Effect.flip(signalLauncher(pid, 0));
      assert.equal(failure.cause.code, "ESRCH");
    }
  );

  for (const signal of ["SIGINT", "SIGTERM"]) {
    testEffect(
      `the isolated E2E worker finishes its release before launcher exit on ${signal}`,
      function* checkWorkerShutdown() {
        const result = yield* runWorkerFixtures(
          [
            `await import(${JSON.stringify(fixture("worker-shutdown.mjs").href)});`,
            `console.log("unexpected next worker");`,
          ],
          signal
        );

        assert.equal(result.status, 130, result.stderr);
        assert.match(
          result.stdout,
          /fixture acquired[\s\S]*fixture released[\s\S]*fixture teardown[\s\S]*fixture listeners removed/u
        );
        assert.match(
          result.stdout,
          /^not ok 1 - the active worker releases before teardown$/mu
        );
        assert.match(
          result.stdout,
          /^ok 2 - the next live test is skipped # SKIP live worker is shutting down$/mu
        );
        assert.doesNotMatch(
          result.stdout,
          /unexpected second live test callback/u
        );
        assert.doesNotMatch(result.stdout, /unexpected next worker/u);
        assert.equal(result.stderr, "");
      },
      8000
    );

    testEffect(
      `the compiled example entrypoint waits for release on ${signal}`,
      function* checkExampleShutdown() {
        const fs = yield* FileSystem.FileSystem;

        const result = yield* Effect.scoped(
          fs.makeTempDirectoryScoped().pipe(
            Effect.flatMap((directory) =>
              run(
                [fileURLToPath(fixture("example-shutdown.mjs"))],
                cleanEnvironment,
                {
                  cwd: directory,
                  signal,
                }
              )
            )
          )
        );

        assert.equal(result.status, 130, result.stderr);
        assert.match(
          result.stdout,
          /fixture acquired[\s\S]*fixture released[\s\S]*fixture listeners held through child release/u
        );
        assert.equal(result.stderr, "");
      },
      8000
    );
  }

  testEffect(
    "the isolated E2E worker reports a failed finalizer on SIGTERM",
    function* checkWorkerCleanupFailure() {
      const result = yield* runWorkerFixtures(
        [
          `await import(${JSON.stringify(fixture("worker-shutdown-failure.mjs").href)});`,
        ],
        "SIGTERM"
      );

      assert.equal(result.status, 130, result.stderr);
      assert.match(
        result.stdout,
        /fixture released[\s\S]*not ok 1 - the active worker reports its cleanup failure[\s\S]*error: 'fixture cleanup failed'/u
      );
      assert.equal(result.stderr, "");
    },
    8000
  );
}

testEffect(
  "importing live test helpers does not register process signal handlers",
  function* checkLiveHelperImport() {
    const result = yield* run(
      [
        "--input-type=module",
        "--eval",
        `import assert from "node:assert/strict";
         const counts = () => ["SIGINT", "SIGTERM"].map(signal => process.listenerCount(signal));
         const before = counts();
         await import("./.cache/examples/e2e/live.js");
         assert.deepEqual(counts(), before);`,
      ],
      cleanEnvironment
    );

    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stderr, "");
  }
);

testEffect(
  "a failing E2E worker preserves its exit status without redundant stderr",
  function* checkWorkerFailure() {
    const result = yield* runWorkerFixtures([
      `process.exitCode = 17;`,
      `const { test } = await import("node:test");
       test("expected fixture failure", () => { throw new Error("failure detail"); });`,
    ]);

    assert.equal(result.status, 17);
    assert.match(result.stdout, /not ok 1 - expected fixture failure/u);
    assert.match(result.stdout, /failure detail/u);
    assert.equal(result.stderr, "");
  }
);

testEffect(
  "a runner timeout waits for asynchronous live-test finalizers",
  function* checkInterruptedCleanup() {
    const result = yield* run(
      [
        "--test",
        // Node 22 otherwise applies --test-timeout to the whole worker process.
        "--experimental-test-isolation=none",
        "--test-reporter=tap",
        "--test-timeout=500",
        "e2e/fixtures/runner-timeout.mjs",
      ],
      { SNOWFLAKE_E2E: "1" }
    );

    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stdout, /test timed out after 500ms/u);
    assert.match(
      result.stdout,
      /^ok 2 - the next case sees completed cleanup$/mu
    );
  }
);

testEffect(
  "live preflight requires a configured target",
  function* checkMissingTarget() {
    const result = yield* preflight(cleanEnvironment);

    assert.equal(result.status, 1, result.stderr);

    for (const name of ["DATABASE", "SCHEMA", "WAREHOUSE"]) {
      assert.match(result.stderr, new RegExp(`SNOWFLAKE_${name}`, "u"));
    }
  }
);

testEffect(
  "live preflight requires the credential for the chosen authenticator",
  function* checkMissingCredential() {
    const result = yield* preflight({
      ...configuredEnvironment,
      SNOWFLAKE_AUTHENTICATOR: "auth_oauth",
      SNOWFLAKE_TOKEN: "",
    });

    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Missing live credential: SNOWFLAKE_TOKEN/u);
  }
);

testEffect(
  "live preflight fails closed on connection errors and respects opt-out",
  function* checkPreflightFailureAndOptOut() {
    const failed = yield* preflight(configuredEnvironment);

    assert.equal(failed.status, 1, failed.stderr);
    assert.match(failed.stderr, /Snowflake database.open failed/u);

    const disabled = yield* preflight({ SNOWFLAKE_E2E: "0" });

    assert.equal(disabled.status, 0, disabled.stderr);
    assert.match(disabled.stdout, /SNOWFLAKE_E2E=0 disables/u);
  }
);

testEffect(
  "browser OAuth requires a role, not a static credential",
  function* checkBrowserOAuth() {
    const browser = {
      ...configuredEnvironment,
      SNOWFLAKE_AUTHENTICATOR: "auth_oauth_authorization_code",
      SNOWFLAKE_PASSWORD: "",
    };

    const missing = yield* preflight(browser);

    assert.equal(missing.status, 1, missing.stderr);
    assert.match(missing.stderr, /SNOWFLAKE_ROLE/u);

    const configured = yield* preflight({
      ...browser,
      SNOWFLAKE_ROLE: "EXAMPLE_ROLE",
    });

    assert.equal(configured.status, 1, configured.stderr);
    assert.match(configured.stderr, /Snowflake database.open failed/u);
  }
);

testEffect(
  "explicit OAuth tokens still reach the driver without being printed",
  function* checkOAuthToken() {
    const explicit = yield* preflight({
      ...configuredEnvironment,
      SNOWFLAKE_AUTHENTICATOR: "auth_oauth",
      SNOWFLAKE_TOKEN: "token-must-not-escape-cli",
    });

    assert.equal(explicit.status, 1, explicit.stderr);
    assert.match(explicit.stderr, /Snowflake database.open failed/u);
  }
);
