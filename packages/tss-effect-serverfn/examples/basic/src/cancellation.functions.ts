import { Effect, Schema } from "effect";
import { HttpServerRequest } from "effect/http";

import { createEffectServerFn } from "#effect-server-fn.ts";

const Id = Schema.String.check(Schema.isUUID());

// Why: Bounded, process-local observations for the single-server example.
const Observation = Schema.Struct({
  aborted: Schema.mutableKey(Schema.Boolean),
  disconnected: Schema.mutableKey(Schema.Boolean),
  encoding: Schema.NullOr(Schema.String),
  finalizers: Schema.mutableKey(Schema.Int),
});

class RequestObservations extends Map<string, typeof Observation.Type> {
  track(id: string, state: typeof Observation.Type) {
    if (this.size >= 64) {
      const oldest = this.keys().next().value;

      if (oldest !== undefined) {
        this.delete(oldest);
      }
    }

    this.set(id, state);
  }
}

const observations = new RequestObservations();

export const slowRequest = createEffectServerFn({ method: "POST" })
  .validator(Id)
  .handler(({ data }) =>
    Effect.gen(function* runSlowRequest() {
      const request = yield* HttpServerRequest.HttpServerRequest;

      const state = Observation.make({
        aborted: false,
        disconnected: false,
        encoding: request.headers["accept-encoding"] ?? null,
        finalizers: 0,
      });

      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          state.disconnected =
            Schema.is(Schema.instanceOf(Request))(request.source) &&
            request.source.signal.aborted;
          state.finalizers += 1;
        })
      );

      yield* Effect.callback<never>((_resume, signal) => {
        observations.track(data, state);

        signal.addEventListener(
          "abort",
          () => {
            state.aborted = true;
          },
          { once: true }
        );
      }).pipe(Effect.timeoutOption("30 seconds"));

      return "Finished";
    })
  );

export const checkRequest = createEffectServerFn({ method: "GET" })
  .validator(Id)
  .handler(({ data }) =>
    Effect.sync(() => {
      const state = observations.get(data);

      return state ?? null;
    })
  );
