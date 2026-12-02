import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { copyFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const run = promisify(execFile);
const packageDir = fileURLToPath(new URL("..", import.meta.url));

const compiler = fileURLToPath(
  new URL("bin/tsc", import.meta.resolve("typescript/package.json"))
);

const manifest = JSON.parse(
  await readFile(path.join(packageDir, "package.json"), "utf-8")
);

const minimumPeers = Object.fromEntries(
  Object.entries(manifest.peerDependencies)
    .filter(([name]) => !manifest.peerDependenciesMeta?.[name]?.optional)
    .map(([name, range]) => {
      assert.match(
        range,
        /^\^\d+\.\d+\.\d+$/u,
        `Expected a caret range for ${name}`
      );

      return [name, range.slice(1)];
    })
);

const tarball = `rc312-effect-snowflake-${manifest.version}.tgz`;

const consumerDir = await mkdtemp(
  path.join(tmpdir(), "effect-snowflake-peers-")
);

try {
  await run("bun", ["pm", "pack", "--destination", consumerDir], {
    cwd: packageDir,
  });
  await writeFile(
    path.join(consumerDir, "package.json"),
    JSON.stringify({
      dependencies: { [manifest.name]: `file:./${tarball}`, ...minimumPeers },
      private: true,
    })
  );
  await run("bun", ["install", "--ignore-scripts"], { cwd: consumerDir });

  await Promise.all(
    Object.entries(minimumPeers).map(async ([name, version]) => {
      const installedManifest = JSON.parse(
        await readFile(
          path.join(consumerDir, "node_modules", name, "package.json"),
          "utf-8"
        )
      );

      assert.equal(installedManifest.version, version, name);
    })
  );

  await copyFile(
    new URL("fixtures/custom-driver.mts", import.meta.url),
    path.join(consumerDir, "custom.mts")
  );
  await run(
    process.execPath,
    [
      compiler,
      "--strict",
      "--skipLibCheck",
      "false",
      "--module",
      "NodeNext",
      "--target",
      "ESNext",
      "--types",
      "node",
      "custom.mts",
    ],
    { cwd: consumerDir }
  );

  await writeFile(
    path.join(consumerDir, "check.mjs"),
    `import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { Effect } from "effect";
import { SnowflakeClient, SnowflakeOperation } from "@rc312/effect-snowflake";
import "./custom.mjs";

const consumerRequire = createRequire(import.meta.url);
const driverRequire = createRequire(import.meta.resolve("@rc312/effect-snowflake"));
for (const peer of ${JSON.stringify(Object.keys(minimumPeers))}) {
  assert.equal(driverRequire.resolve(peer), consumerRequire.resolve(peer), peer);
}
assert.throws(() => driverRequire.resolve("@apache-arrow/adbc-driver-manager"), {
  code: "MODULE_NOT_FOUND",
});
const failure = await Effect.runPromise(SnowflakeClient.SnowflakeClient.pipe(
  Effect.provide(SnowflakeClient.layer({ account: "test" })),
  Effect.flip
));
assert.equal(failure.reason.operation, SnowflakeOperation.DriverLoad);
`
  );
  await run(process.execPath, ["check.mjs"], { cwd: consumerDir });
  await run("bun", ["check.mjs"], { cwd: consumerDir });

  // Bundle the custom-driver consumer with its ordinary peers external.
  await run(
    "bun",
    [
      "build",
      "custom.mjs",
      "--target=node",
      "--outfile=bundle.mjs",
      "--minify",
      "--external=effect",
      "--external=apache-arrow",
    ],
    { cwd: consumerDir }
  );
  const bundle = await readFile(path.join(consumerDir, "bundle.mjs"), "utf-8");
  assert.ok(
    !bundle.includes("@apache-arrow/adbc-driver-manager"),
    "Bundle retained the native loader"
  );
  await run(process.execPath, ["bundle.mjs"], { cwd: consumerDir });
  process.stdout.write(
    "Packed Snowflake client ran with a custom driver on Node and Bun, including a tree-shaken Node bundle.\n"
  );
} finally {
  await rm(consumerDir, { force: true, recursive: true });
}
