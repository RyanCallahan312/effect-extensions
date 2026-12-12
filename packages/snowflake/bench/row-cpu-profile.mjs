import assert from "node:assert/strict";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { Session } from "node:inspector/promises";
import path from "node:path";

const queries = 48;
const samplingIntervalUs = 500;

const topFrames = (profile) => {
  const frames = new Map();

  for (const { callFrame, hitCount } of profile.nodes) {
    if (hitCount > 0) {
      const { functionName, url, lineNumber, columnNumber } = callFrame;
      const key = JSON.stringify([functionName, url, lineNumber, columnNumber]);

      const frame = frames.get(key) ?? {
        column: columnNumber + 1,
        functionName,
        line: lineNumber + 1,
        samples: 0,
        url,
      };

      frame.samples += hitCount;
      frames.set(key, frame);
    }
  }

  return [...frames.values()]
    .toSorted((left, right) => right.samples - left.samples)
    .slice(0, 15);
};

const capture = async (file, phase, rowCount) => {
  phase.check(await phase.run());
  globalThis.gc();
  const session = new Session();
  session.connect();

  try {
    await session.post("Profiler.enable");
    await session.post("Profiler.setSamplingInterval", {
      interval: samplingIntervalUs,
    });
    await session.post("Profiler.start");

    for (let query = 1; query < queries; query += 1) {
      // oxlint-disable-next-line no-await-in-loop -- Sample one completed query at a time.
      const rows = await phase.run();
      assert.equal(rows.length, rowCount);
    }

    const last = await phase.run();
    const { profile } = await session.post("Profiler.stop");
    phase.check(last);
    assert.ok(profile.samples.length > 0);
    await writeFile(file, JSON.stringify(profile));

    return {
      file,
      samples: profile.samples.length,
      topSelfFrames: topFrames(profile),
    };
  } finally {
    session.disconnect();
  }
};

export const profileRowQueries = async (directory, copy, view, rowCount) => {
  await mkdir(directory, { recursive: true });
  const run = await mkdtemp(path.join(directory, "snowflake-rows-"));

  return {
    copy: await capture(path.join(run, "copy.cpuprofile"), copy, rowCount),
    methodology:
      "Sampled the candidate's public connector queries on the Node main thread using the captured response, after latency measurements. Exact row and ownership checks bracket each recording. Self samples include garbage collection during replay. File and checksum work run outside the recording.",
    queriesPerMode: queries,
    samplingIntervalUs,
    view: await capture(path.join(run, "view.cpuprofile"), view, rowCount),
  };
};
