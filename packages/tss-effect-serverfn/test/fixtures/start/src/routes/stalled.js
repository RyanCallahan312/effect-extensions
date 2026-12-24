import { createFileRoute } from "@tanstack/react-router";
import { Effect, Latch } from "effect";

const reading = Latch.makeUnsafe();
let cancelled = false;

export const Route = createFileRoute("/stalled")({
  server: {
    handlers: {
      GET: async ({ request }) => {
        if (new URL(request.url).searchParams.has("state")) {
          return await Effect.runPromise(
            reading.await.pipe(
              Effect.map(
                () => new Response(cancelled ? "cancelled" : "reading")
              )
            ),
            { signal: request.signal }
          );
        }

        return new Response(
          new ReadableStream(
            {
              cancel() {
                cancelled = true;
              },
              pull() {
                reading.openUnsafe();
              },
              start(controller) {
                controller.enqueue(new TextEncoder().encode("first chunk"));
              },
            },
            // Why: No prefetch: pull means the consumer is waiting for a second chunk.
            { highWaterMark: 0 }
          )
        );
      },
    },
  },
});
