import { Effect, Schema } from "effect";
import { HttpServerRequest } from "effect/http";

import { createEffectServerFn } from "./effect-server-fn.ts";

const Id = Schema.String.check(Schema.isUUID());

// Bounded, process-local observations for the single-server example.
const observations = new Map<
  string,
  {
    finalizers: number;
    disconnected: boolean;
    aborted: boolean;
    encoding: string | null;
  }
>();

export const slowRequest = createEffectServerFn({ method: "POST" })
  .validator(Id)
  .handler(({ data }) =>
    Effect.gen(function* runSlowRequest() {
      const request = yield* HttpServerRequest.HttpServerRequest;

      const state = {
        aborted: false,
        disconnected: false,
        encoding: request.headers["accept-encoding"] ?? null,
        finalizers: 0,
      };

      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          state.disconnected =
            request.source instanceof Request && request.source.signal.aborted;
          state.finalizers += 1;
        })
      );

      yield* Effect.tryPromise((signal) => {
        if (observations.size >= 64) {
          const oldest = observations.keys().next().value;

          if (oldest) {
            observations.delete(oldest);
          }
        }

        observations.set(data, state);

        // oxlint-disable-next-line promise/avoid-new -- Simulate a foreign operation that only settles on abort.
        return new Promise<void>((resolve) => {
          signal.addEventListener(
            "abort",
            () => {
              state.aborted = true;
              resolve();
            },
            { once: true }
          );
        });
      }).pipe(Effect.timeoutOption("30 seconds"));

      return "Finished";
    })
  );

export const checkRequest = createEffectServerFn({ method: "GET" })
  .validator(Id)
  .handler(({ data }) => Effect.sync(() => observations.get(data) ?? null));
