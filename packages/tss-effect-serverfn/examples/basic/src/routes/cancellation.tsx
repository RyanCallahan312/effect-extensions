import { runRequest, useComponentRunner } from "@example/playground/runner";
import { createFileRoute, useHydrated } from "@tanstack/react-router";
import { Cause, Exit, Effect, Schema, Fiber, flow } from "effect";
import { SecureRandom } from "effect/crypto";
import { useState } from "react";

import { checkRequest, slowRequest } from "#cancellation.functions.ts";

const Cancellation = () => {
  const hydrated = useHydrated();
  const run = useComponentRunner();

  const [call, setCall] = useState<{
    readonly id: string;
    readonly cancel: () => void;
  }>();

  const [outcome, setOutcome] = useState("Idle");
  const [status, setStatus] = useState("");
  const pending = Schema.is(Schema.Literal("Pending"))(outcome);

  const start = () => {
    setOutcome("Pending");
    setStatus("");
    run(
      Effect.gen(function* begin() {
        const id = SecureRandom.uuidV4Unsafe();

        const fiber = yield* Effect.forkChild(
          runRequest(
            flow((signal: AbortSignal) => ({ data: id, signal }), slowRequest)
          )
        );

        setCall({
          id,
          cancel: () => {
            run(Fiber.interrupt(fiber));
          },
        });
        const result = yield* Fiber.await(fiber);

        if (Exit.isSuccess(result)) {
          setOutcome(result.value);
        } else {
          setOutcome(
            Cause.hasInterrupts(result.cause) ? "Cancelled" : "Failed"
          );
        }
      })
    );
  };

  return (
    <>
      <h1>Request cancellation</h1>
      <button disabled={!hydrated || pending} onClick={start} type="button">
        Start request
      </button>
      <button disabled={!pending} onClick={() => call?.cancel()} type="button">
        Cancel request
      </button>
      <p>{outcome}</p>
      <button
        disabled={!call}
        onClick={() => {
          if (call) {
            run(
              runRequest(
                flow(
                  (signal: AbortSignal) => ({ data: call.id, signal }),
                  checkRequest
                )
              ).pipe(
                Effect.match({
                  onFailure: () => {
                    setStatus("Failed");
                  },
                  onSuccess: (value) => {
                    setStatus(
                      Schema.encodeSync(Schema.fromJsonString(Schema.Unknown))(
                        value
                      )
                    );
                  },
                })
              )
            );
          }
        }}
        type="button"
      >
        Check server
      </button>
      <output>{status}</output>
    </>
  );
};

export const Route = createFileRoute("/cancellation")({
  component: Cancellation,
});
