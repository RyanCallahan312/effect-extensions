import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { cpus, release, totalmem } from "node:os";
import process from "node:process";

import effect from "effect/package.json" with { type: "json" };

import driver from "../package.json" with { type: "json" };

// Version alone cannot distinguish unversioned changes to the preview.
const fingerprint = (directory, extensions) => {
  const hash = createHash("sha256");

  const files = readdirSync(directory, { recursive: true })
    .filter((file) => extensions.some((suffix) => file.endsWith(suffix)))
    .map((file) => file.replaceAll("\\", "/"))
    .toSorted();

  assert.ok(files.length > 0);

  for (const file of files) {
    const source = readFileSync(new URL(file, directory), "utf-8").replaceAll(
      "\r\n",
      "\n"
    );

    hash.update(file).update("\0").update(source).update("\0");
  }

  return hash.digest("hex");
};

// This header and the ordered samples live in the same JSON document. Avoid
// storing duplicate, potentially inconsistent copies of samples and digests.
export const manifest = (suite, mode, options = {}) => {
  const cpu = cpus();

  return {
    driverSha256: fingerprint(new URL("../dist/", import.meta.url), [".js"]),
    explicitGc: globalThis.gc !== undefined,
    harnessSha256: fingerprint(new URL("./", import.meta.url), [".mjs", ".py"]),
    machine: {
      arch: process.arch,
      cpu: cpu[0]?.model.trim(),
      logicalCpus: cpu.length,
      memoryBytes: totalmem(),
      os: process.platform,
      release: release(),
    },
    mode,
    node: process.version,
    packages: {
      ...JSON.parse(process.env.BENCH_PACKAGE_VERSIONS ?? "{}"),
      effect: effect.version,
      snowflake: driver.version,
      ...options.packages,
    },
    schemaVersion: 1,
    seed:
      options.seed ??
      "BENCH_ROWS 1..20000, SHA-256 of decimal ID, deterministic typed columns",
    suite,
    warmups: options.warmups ?? 1,
  };
};

export const memorySampler = () => {
  const baseline = process.memoryUsage();
  const peak = { ...baseline };

  const sample = () => {
    const current = process.memoryUsage();

    for (const key of ["arrayBuffers", "external", "heapUsed", "rss"]) {
      peak[key] = Math.max(peak[key], current[key]);
    }
  };

  const timer = setInterval(sample, 10);

  return {
    deltas: () => {
      sample();

      return {
        peakArrayBuffersDeltaMiB:
          (peak.arrayBuffers - baseline.arrayBuffers) / 1024 ** 2,
        peakExternalDeltaMiB: (peak.external - baseline.external) / 1024 ** 2,
        peakHeapDeltaMiB: (peak.heapUsed - baseline.heapUsed) / 1024 ** 2,
        peakRssDeltaMiB: (peak.rss - baseline.rss) / 1024 ** 2,
      };
    },
    sample,
    stop: () => clearInterval(timer),
  };
};
