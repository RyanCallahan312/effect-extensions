import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import {
  cp,
  mkdtemp,
  readFile,
  readdir,
  realpath,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const run = promisify(execFile);
const packageDir = fileURLToPath(new URL("..", import.meta.url));

const effectDir =
  process.env.SNOWFLAKE_PACKED_EFFECT_DIR ??
  path.dirname(fileURLToPath(import.meta.resolve("effect/package.json")));

const typescriptPackage = new URL(
  import.meta.resolve("typescript/package.json")
);

const typescript = JSON.parse(await readFile(typescriptPackage, "utf-8"));

const nodeTypes = path.dirname(
  path.dirname(fileURLToPath(import.meta.resolve("@types/node/package.json")))
);

const compiler = fileURLToPath(new URL(typescript.bin.tsc, typescriptPackage));

const tempBase = path.resolve(tmpdir());
const tempRoot = await mkdtemp(path.join(tempBase, "snowflake-packed-"));
const consumerDir = tempRoot;

const npmEnvironment = {
  ...Object.fromEntries(
    Object.entries(process.env).filter(([key]) => !/^npm_config_/iu.test(key))
  ),
  NODE_PATH: "",
};

const npmConfigArgs = [
  "--userconfig",
  path.join(consumerDir, "isolated-user.npmrc"),
  "--globalconfig",
  path.join(consumerDir, "isolated-global.npmrc"),
];

const npmCliAt = (prefix) =>
  path.join(prefix, "node_modules", "npm", "bin", "npm-cli.js");

const npmModuleCli = () => {
  try {
    return fileURLToPath(
      new URL("bin/npm-cli.js", import.meta.resolve("npm/package.json"))
    );
  } catch {
    // A system npm can exist without being visible to the module resolver.
  }
};

const npmCandidates = () => {
  const searchPath = (process.env.PATH ?? "")
    .split(path.delimiter)
    .map((entry) => entry.replace(/^"(?<directory>.*)"$/u, "$<directory>"))
    .filter(Boolean);

  const appData = process.env.APPDATA;

  const npmPrefix =
    process.env.npm_config_prefix ?? process.env.NPM_CONFIG_PREFIX;

  const directories = [
    path.dirname(process.execPath),
    npmPrefix,
    ...searchPath,
    appData && path.join(appData, "npm"),
  ].filter(Boolean);

  return new Set(
    [
      process.env.npm_execpath,
      npmModuleCli(),
      ...directories.flatMap((directory) => [
        npmCliAt(directory),
        npmCliAt(path.join(directory, "..", "lib")),
        path.join(directory, "npm"),
      ]),
    ].filter(Boolean)
  );
};

const checkNpmCli = async (candidate) => {
  const cli = await realpath(candidate);
  assert.equal(path.basename(cli), "npm-cli.js");

  const root = path.dirname(path.dirname(cli));

  const manifest = JSON.parse(
    await readFile(path.join(root, "package.json"), "utf-8")
  );

  assert.equal(manifest.name, "npm");
  assert.equal(await realpath(path.resolve(root, manifest.bin.npm)), cli);
  assert.match(manifest.version, /^\d+\.\d+\.\d+(?:[-+][\w.+-]+)?$/u);

  const { stdout } = await run(
    process.execPath,
    [cli, ...npmConfigArgs, "--version"],
    { cwd: consumerDir, env: npmEnvironment, timeout: 5000 }
  );

  assert.equal(stdout.trim(), manifest.version);

  return { cli, version: manifest.version };
};

const resolveNpmCli = async () => {
  const explicit = process.env.SNOWFLAKE_PACKED_NPM_CLI;

  if (explicit !== undefined) {
    try {
      return await checkNpmCli(explicit);
    } catch (error) {
      throw new Error(
        "SNOWFLAKE_PACKED_NPM_CLI must point to a working npm-cli.js from an installed npm package.",
        { cause: error }
      );
    }
  }

  for (const candidate of npmCandidates()) {
    try {
      // oxlint-disable-next-line eslint/no-await-in-loop -- Try candidates in lookup order and stop at the first usable npm.
      return await checkNpmCli(candidate);
    } catch {
      // A shim, unrelated checkout, or mismatched npm can precede a usable installation.
    }
  }

  throw new Error(
    "Could not find a working npm-cli.js. Set SNOWFLAKE_PACKED_NPM_CLI to an installed npm CLI."
  );
};

const hasHeading = (markdown, anchor) =>
  Array.from(markdown.matchAll(/^#{1,6} +(?<heading>.+)$/gmu), (match) =>
    match.groups.heading
      .toLowerCase()
      .trim()
      .replaceAll(/[^\p{L}\p{N}\p{M}_ -]/gu, "")
      .replaceAll(" ", "-")
  ).includes(anchor);

const checkPackedLinks = async (driverDir, files) => {
  const available = new Set(files.map((file) => file.slice("package/".length)));

  const docs = new Map(
    await Promise.all(
      available
        .values()
        .filter((file) => file.endsWith(".md"))
        .map(async (file) => [
          file,
          await readFile(path.join(driverDir, file), "utf-8"),
        ])
        .toArray()
    )
  );

  for (const [file, markdown] of docs) {
    for (const {
      groups: { target = "", anchor },
    } of markdown.matchAll(
      /\]\((?<target>\.{1,2}\/[^)\s#]+)?(?:#(?<anchor>[^)\s]+))?\)/gu
    )) {
      const resolved =
        target === ""
          ? file
          : path.posix.join(path.posix.dirname(file), target);

      assert.ok(
        available.has(resolved),
        `${file} links to missing ${resolved}`
      );

      if (anchor && resolved.endsWith(".md")) {
        assert.ok(
          hasHeading(docs.get(resolved), anchor),
          `${file} links to missing ${resolved}#${anchor}`
        );
      }
    }
  }
};

try {
  const tarball = path.join(consumerDir, "driver.tgz");
  await run("bun", ["pm", "pack", "--filename", tarball], {
    cwd: packageDir,
    timeout: 30_000,
  });
  assert.deepEqual(await readdir(consumerDir), ["driver.tgz"]);
  const listing = await run("tar", ["-tzf", tarball], { timeout: 10_000 });
  const files = listing.stdout.trim().split(/\r?\n/u);

  for (const document of [
    "API.md",
    "MIGRATION.md",
    "README.md",
    "RECIPES.md",
    "SDK-COVERAGE.md",
    "SUPPORT.md",
    "bench/stage-copy.md",
  ]) {
    assert.ok(files.includes(`package/${document}`), `missing ${document}`);
  }

  for (const example of [
    "account-free",
    "first-query",
    "order-export",
    "pooled-transaction",
  ]) {
    assert.ok(
      files.includes(`package/examples/${example}.mjs`),
      `missing packaged example ${example}`
    );
  }

  assert.ok(
    files.every((file) =>
      /^package\/(?:(?:dist|src)\/(?:internal\/)?[\w.-]+\.(?:js|ts|map)|examples\/(?:account-free|first-query|order-export|pooled-transaction)\.mjs|package\.json|(?:API|MIGRATION|README|RECIPES|SDK-COVERAGE|SUPPORT)\.md|bench\/stage-copy\.md|LICENSE)$/u.test(
        file
      )
    ),
    "archive contains unexpected files"
  );
  assert.ok(files.every((file) => !file.endsWith(".node")));
  const modules = path.join(consumerDir, "node_modules");
  const driverDir = path.join(modules, "@rc312", "snowflake");

  // Both package specifiers are local archives, so installation can run without
  // a registry or links to either package in the workspace.
  await run(
    "bun",
    [
      "pm",
      "pack",
      "--ignore-scripts",
      "--filename",
      path.join(consumerDir, "effect.tgz"),
    ],
    {
      cwd: effectDir,
      timeout: 30_000,
    }
  );

  const drizzleArchive = process.env.SNOWFLAKE_PACKED_DRIZZLE;
  const fakesnowPort = process.env.SNOWFLAKE_PACKED_FAKESNOW_PORT;
  const nodeMinimum = process.env.SNOWFLAKE_PACKED_NODE22;
  const deno = process.env.SNOWFLAKE_PACKED_DENO;
  const browsers = process.env.SNOWFLAKE_PACKED_BROWSERS;
  const currentNode = `Node ${process.versions.node}`;
  const skips = [];

  const dependencies = {
    "@rc312/snowflake": "file:driver.tgz",
    effect: "file:effect.tgz",
  };

  if (drizzleArchive) {
    await cp(
      path.resolve(drizzleArchive),
      path.join(consumerDir, "drizzle.tgz")
    );
    dependencies["drizzle-orm"] = "file:drizzle.tgz";
  }

  await writeFile(
    path.join(consumerDir, "package.json"),
    JSON.stringify({
      dependencies,
      private: true,
      type: "module",
    })
  );

  const npmArgs = [
    "install",
    "--offline",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    "--cache",
    path.join(consumerDir, ".install-cache"),
    ...npmConfigArgs,
  ];

  const npm = await resolveNpmCli();

  await run(process.execPath, [npm.cli, ...npmArgs], {
    cwd: consumerDir,
    env: npmEnvironment,
    // Unpacking local Effect and optional Drizzle archives on Windows can exceed 30s.
    timeout: 120_000,
  });
  process.stdout.write(
    `Packed Snowflake installed local archives with npm ${npm.version}.\n`
  );
  const installedModules = await realpath(modules);
  assert.equal(
    await realpath(driverDir),
    path.join(installedModules, "@rc312", "snowflake")
  );
  assert.equal(
    await realpath(path.join(modules, "effect")),
    path.join(installedModules, "effect")
  );
  await checkPackedLinks(driverDir, files);

  const sourceFiles = await readdir(path.join(packageDir, "src"), {
    recursive: true,
  });

  const sources = sourceFiles
    .filter((file) => file.endsWith(".ts"))
    .map((file) => file.split(path.sep).join("/"));

  const expectedFiles = sources.flatMap((source) => {
    const base = `package/dist/${source.slice(0, -3)}`;

    return [
      `package/src/${source}`,
      ...[".js", ".js.map", ".d.ts", ".d.ts.map"].map(
        (suffix) => base + suffix
      ),
    ];
  });

  assert.deepEqual(
    files.filter((file) => /^package\/(?:dist|src)\//u.test(file)).toSorted(),
    expectedFiles.toSorted(),
    "Missing or stale compiled output in Snowflake archive"
  );
  await Promise.all(
    expectedFiles
      .filter((file) => file.endsWith(".map"))
      .map(async (file) => {
        const target = file.slice("package/".length);

        const map = JSON.parse(
          await readFile(path.join(driverDir, target), "utf-8")
        );

        assert.equal(map.file, path.basename(target, ".map"));

        const stem = target
          .slice("dist/".length)
          .replace(/\.(?:d\.ts|js)\.map$/u, "");

        assert.equal(map.sourceRoot, "");
        assert.deepEqual(map.sources, [
          path.posix.relative(path.posix.dirname(target), `src/${stem}.ts`),
        ]);
      })
  );

  const manifest = JSON.parse(
    await readFile(path.join(driverDir, "package.json"), "utf-8")
  );

  assert.equal(manifest.name, "@rc312/snowflake");
  assert.deepEqual(Object.keys(manifest.peerDependencies), ["effect"]);

  const effect = JSON.parse(
    await readFile(
      path.join(installedModules, "effect", "package.json"),
      "utf-8"
    )
  );

  const peerMinimum = manifest.peerDependencies.effect.replace(/^\^/u, "");
  assert.equal(
    effect.version,
    peerMinimum,
    "Use SNOWFLAKE_PACKED_EFFECT_DIR to test the minimum supported Effect release"
  );
  const nodeFloor = manifest.engines.node.replace(/^>=/u, "");
  process.stdout.write(
    `Packed Snowflake ${manifest.version}, Effect ${effect.version}, Node ${process.versions.node}.\n`
  );
  assert.deepEqual(Object.keys(manifest.dependencies ?? {}), []);
  assert.deepEqual(Object.keys(manifest.optionalDependencies ?? {}), []);
  assert.deepEqual(manifest.bundleDependencies ?? [], []);

  const esm = path.join(consumerDir, "consumer.mjs");
  const commonJs = path.join(consumerDir, "consumer.cjs");
  const fixturePaths = new URL("fixtures/", import.meta.url);

  const exportsForTypes = Object.entries(manifest.exports).flatMap(
    ([key, target], index) => {
      assert.ok(
        files.includes(`package/${target.slice(2)}`),
        `missing target for ${key}`
      );

      if (target === "./package.json") {
        return [];
      }

      const declaration = target.replace(/\.js$/u, ".d.ts");
      assert.ok(
        files.includes(`package/${declaration.slice(2)}`),
        `missing declaration for ${key}`
      );
      const specifier = `@rc312/snowflake${key.slice(1)}`;

      return [`export * as entry${index} from ${JSON.stringify(specifier)};`];
    }
  );

  await Promise.all([
    cp(fixturePaths, consumerDir, { recursive: true }),
    cp(
      new URL("../e2e/fixtures/dictionary.json", import.meta.url),
      path.join(consumerDir, "dictionary.json")
    ),
    cp(
      new URL("../e2e/fixtures/native-structured.json", import.meta.url),
      path.join(consumerDir, "native-structured.json")
    ),
    writeFile(
      path.join(consumerDir, "exports.mts"),
      exportsForTypes.join("\n")
    ),
  ]);

  const options = {
    cwd: consumerDir,
    env: { ...process.env, NODE_PATH: "" },
    timeout: 15_000,
  };

  const fixtureArgs =
    process.env.SNOWFLAKE_PACKED_HTTP === "1" ? ["--http"] : [];

  const adapter = path.join(consumerDir, "adapter-replay.mjs");

  const checks = [
    {
      args: [
        compiler,
        "-p",
        "examples-tsconfig.json",
        "--typeRoots",
        nodeTypes,
      ],
      executable: process.execPath,
      label: "Node example types",
    },
    {
      args: [adapter],
      executable: process.execPath,
      label: `${currentNode} Promise adapter consumer`,
    },
    {
      args: [path.join(driverDir, "examples", "account-free.mjs")],
      executable: process.execPath,
      label: `${currentNode} packed examples`,
    },
    {
      args: [path.join(consumerDir, "promise-only.mjs")],
      executable: process.execPath,
      label: `${currentNode} Promise-only consumer`,
    },
    {
      args: [esm, ...fixtureArgs],
      executable: process.execPath,
      label: `${currentNode} ESM`,
    },
    {
      args: [commonJs, ...fixtureArgs],
      executable: process.execPath,
      label: `${currentNode} CommonJS`,
    },
    { args: [esm, ...fixtureArgs], executable: "bun", label: "Bun" },
    {
      args: [adapter],
      executable: "bun",
      label: "Bun Promise adapter consumer",
    },
    {
      args: [compiler, "-p", "tsconfig.json"],
      executable: process.execPath,
      label: "TypeScript NodeNext",
    },
    {
      args: [
        compiler,
        "-p",
        "tsconfig.json",
        "--module",
        "ESNext",
        "--moduleResolution",
        "Bundler",
      ],
      executable: process.execPath,
      label: "TypeScript Bundler",
    },
  ];

  if (drizzleArchive) {
    const drizzleManifest = JSON.parse(
      await readFile(path.join(modules, "drizzle-orm", "package.json"), "utf-8")
    );

    assert.equal(drizzleManifest.version, "0.45.4");
    checks.push(
      {
        args: [adapter, "--drizzle"],
        executable: process.execPath,
        label: "Drizzle 0.45.4 Promise adapter consumer",
      },
      {
        args: [compiler, "-p", "drizzle-tsconfig.json"],
        executable: process.execPath,
        label: "Drizzle 0.45.4 fragment types",
      }
    );

    if (fakesnowPort) {
      checks.push({
        args: [path.join(consumerDir, "adapter-fakesnow.mjs")],
        executable: process.execPath,
        label: "Drizzle 0.45.4 adapter against Fakesnow",
      });
    } else {
      skips.push("Drizzle on Fakesnow requires SNOWFLAKE_PACKED_FAKESNOW_PORT");
    }
  } else {
    skips.push(
      "Drizzle replay and types require SNOWFLAKE_PACKED_DRIZZLE",
      "Drizzle on Fakesnow requires SNOWFLAKE_PACKED_DRIZZLE and SNOWFLAKE_PACKED_FAKESNOW_PORT"
    );
  }

  if (nodeMinimum) {
    const { stdout } = await run(nodeMinimum, ["--version"], options);
    assert.equal(
      stdout.trim(),
      `v${nodeFloor}`,
      "SNOWFLAKE_PACKED_NODE22 must point to the minimum Node release"
    );
    process.stdout.write(`Checking packed Snowflake on Node ${nodeFloor}.\n`);

    checks.push(
      {
        args: [esm, ...fixtureArgs],
        executable: nodeMinimum,
        label: "Node 22 ESM",
      },
      {
        args: [commonJs, ...fixtureArgs],
        executable: nodeMinimum,
        label: "Node 22 CommonJS",
      },
      {
        args: [adapter],
        executable: nodeMinimum,
        label: "Node 22 Promise adapter consumer",
      }
    );
  } else if (process.versions.node !== nodeFloor) {
    skips.push("Node 22 requires SNOWFLAKE_PACKED_NODE22");
  }

  if (deno) {
    const denoArgs = [
      "run",
      "--no-prompt",
      "--allow-read",
      "--allow-net=127.0.0.1",
      "--node-modules-dir=manual",
    ];

    checks.push(
      {
        args: [...denoArgs, esm, ...fixtureArgs],
        executable: deno,
        label: "Deno",
      },
      {
        args: [...denoArgs, adapter],
        executable: deno,
        label: "Deno Promise adapter consumer",
      }
    );
    options.env.DENO_DIR = path.join(tempRoot, "deno-cache");
  } else {
    skips.push("Deno requires SNOWFLAKE_PACKED_DENO");
  }

  if (!browsers) {
    skips.push("Browser windows and workers require SNOWFLAKE_PACKED_BROWSERS");
  }

  for (const reason of skips) {
    process.stdout.write(`Packed Snowflake skipped. ${reason}.\n`);
  }

  const results = await Promise.allSettled(
    checks.map(async ({ args, executable, label }) => {
      const { stdout } = await run(executable, args, options);

      if (args[0] === esm || args[0] === commonJs) {
        const format = args[0] === esm ? "ESM" : "CommonJS";
        assert.ok(
          stdout.includes(`Packed Snowflake ${format} passed Effect`),
          `${label} did not run`
        );
      }

      process.stdout.write(stdout || `Packed Snowflake ${label} passed.\n`);
    })
  );

  const failures = results.flatMap((result) =>
    result.status === "rejected" ? [result.reason] : []
  );

  for (const failure of failures) {
    if (failure.stdout) {
      process.stderr.write(failure.stdout);
    }

    process.stderr.write(`${failure.message}\n`);
  }

  assert.equal(failures.length, 0, "One or more packed consumer checks failed");

  if (browsers) {
    await run(
      "bun",
      [
        "build",
        "browser.mjs",
        "--target",
        "browser",
        "--outfile",
        "browser-bundle.mjs",
      ],
      options
    );
    const runner = fileURLToPath(new URL("check-browser.mjs", import.meta.url));

    const { stdout } = await run(
      process.execPath,
      [runner, ...browsers.split(",")],
      {
        ...options,
        timeout: 90_000,
      }
    );

    process.stdout.write(stdout);
  }
} finally {
  const relative = path.relative(tempBase, path.resolve(tempRoot));
  assert.match(relative, /^snowflake-packed-[^/\\]+$/u);
  await rm(tempRoot, { force: true, maxRetries: 3, recursive: true });
}
