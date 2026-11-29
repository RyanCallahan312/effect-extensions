import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const run = promisify(execFile);
const packageDir = fileURLToPath(new URL("..", import.meta.url));

const manifest = JSON.parse(
  await readFile(path.join(packageDir, "package.json"), "utf-8")
);

const minimumPeers = Object.fromEntries(
  Object.entries(manifest.peerDependencies).map(([name, range]) => {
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

  await writeFile(
    path.join(consumerDir, "check.mjs"),
    `import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { SnowflakeClient } from "@rc312/effect-snowflake";

const consumerRequire = createRequire(import.meta.url);
const driverRequire = createRequire(import.meta.resolve("@rc312/effect-snowflake"));
for (const peer of ${JSON.stringify(Object.keys(minimumPeers))}) {
  assert.equal(driverRequire.resolve(peer), consumerRequire.resolve(peer), peer);
}
assert.equal(typeof SnowflakeClient.make, "function");
`
  );
  await run(process.execPath, ["check.mjs"], { cwd: consumerDir });
  await run("bun", ["check.mjs"], { cwd: consumerDir });
  process.stdout.write(
    "Packed Snowflake driver imported on Node and Bun at the minimum peer versions.\n"
  );
} finally {
  await rm(consumerDir, { force: true, recursive: true });
}
