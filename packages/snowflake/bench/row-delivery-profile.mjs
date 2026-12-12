import assert from "node:assert/strict";

import { Layer, ManagedRuntime, Stream } from "effect";

import {
  manageClient,
  rowsInBatch,
  singleBatch,
} from "../dist/internal/js-runtime.js";

/** Time the public iterators' shared adapter with all pages already decoded. */
export const profileRowDelivery = async (pages) => {
  const expected = pages.flat();

  const source = Stream.fromArray(pages).pipe(
    Stream.flatMap(Stream.fromArray),
    Stream.chunks
  );

  const managed = manageClient(ManagedRuntime.make(Layer.empty), () => source);

  const batches = () =>
    managed.asAsyncIterable((stream) => stream, singleBatch);

  const rows = () => managed.asAsyncIterable((stream) => stream, rowsInBatch);

  const sample = async (paged) => {
    const output = [];
    const start = performance.now();

    if (paged) {
      for await (const page of batches()) {
        for (const row of page) {
          output.push(row);
        }
      }
    } else {
      for await (const row of rows()) {
        output.push(row);
      }
    }

    const elapsed = performance.now() - start;
    assert.equal(output.length, expected.length);

    for (let i = 0; i < expected.length; i += 1) {
      assert.equal(output[i], expected[i]);
    }

    return elapsed;
  };

  const blocks = [];
  const warmups = 4;

  try {
    for (let i = 0; i < warmups + 12; i += 1) {
      const block = {};

      for (const paged of i % 2 === 0 ? [true, false] : [false, true]) {
        // oxlint-disable-next-line no-await-in-loop -- Pair the two adapters on the same already-decoded pages.
        block[paged ? "batchesMs" : "rowsMs"] = await sample(paged);
      }

      if (i >= warmups) {
        blocks.push(block);
      }
    }
  } finally {
    await managed.close();
  }

  return {
    blocks,
    methodology:
      "The driver's async-iterator adapter delivered the same predecoded pages into a fresh array, with one await per page or row. Every output had to preserve the source row identity and order. Timers exclude fixture setup and verification.",
    pages: pages.length,
    rows: expected.length,
    warmups,
  };
};
