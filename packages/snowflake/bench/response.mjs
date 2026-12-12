import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";

// Observe the same pulls the consumer makes. No tee, background drain or capture
// allocation in timing-only runs. Cancellation and failed reads never mark EOF.
export const observeBody = (response, complete, capture = false) => {
  assert.ok(response.body, "expected a benchmark response body");
  const reader = response.body.getReader();
  const chunks = capture ? [] : undefined;
  let size = 0;
  let readAt;

  const body = new ReadableStream(
    {
      cancel: (reason) => reader.cancel(reason),
      async pull(controller) {
        readAt ??= performance.now();
        const { done, value } = await reader.read();

        if (done) {
          const bodyAt = performance.now();
          assert.ok(Number.isFinite(bodyAt) && bodyAt >= readAt);
          complete({
            bodyAt,
            bytes: chunks && Buffer.concat(chunks, size),
            readAt,
            responseBytes: size,
          });
          controller.close();

          return;
        }

        size += value.byteLength;
        chunks?.push(value);
        controller.enqueue(value);
      },
    },
    { highWaterMark: 0 }
  );

  return new Response(body, response);
};

// Pool and chunk traces report elapsed milliseconds. Decode profiles retain
// absolute timestamps to compare with work measured outside the HTTP call.
export const observeRequest = async (
  send,
  trace,
  { start, capture, onBody } = {}
) => {
  const stamp = (phase, time) => {
    if (start === undefined) {
      trace[`${phase}At`] = time;
    } else {
      trace[`${phase}Ms`] = time - start;
    }
  };

  const requestAt = performance.now();
  stamp("request", requestAt);
  const pending = send();
  const response = pending instanceof Response ? pending : await pending;
  const headersAt = performance.now();
  stamp("headers", headersAt);

  return observeBody(
    response,
    ({ bodyAt, readAt, bytes, responseBytes }) => {
      assert.ok(requestAt <= headersAt && headersAt <= readAt);
      stamp("body", bodyAt);
      onBody?.(responseBytes);
      capture?.(bytes);
    },
    capture !== undefined
  );
};
