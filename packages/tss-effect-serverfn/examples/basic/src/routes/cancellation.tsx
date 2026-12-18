import { createFileRoute, useHydrated } from "@tanstack/react-router";
import { useEffect, useState } from "react";

import { checkRequest, slowRequest } from "../cancellation.functions.ts";

const Cancellation = () => {
  const hydrated = useHydrated();

  const [call, setCall] = useState<{
    id: string;
    controller: AbortController;
  }>();

  const [outcome, setOutcome] = useState("Idle");
  const [status, setStatus] = useState("");

  useEffect(() => () => call?.controller.abort(), [call]);

  const start = async () => {
    const controller = new AbortController();
    const id = crypto.randomUUID();
    setCall({ controller, id });
    setOutcome("Pending");
    setStatus("");

    try {
      setOutcome(await slowRequest({ data: id, signal: controller.signal }));
    } catch (error) {
      setOutcome(
        error instanceof Error && error.name === "AbortError"
          ? "Cancelled"
          : "Failed"
      );
    }
  };

  return (
    <>
      <h1>Request cancellation</h1>
      <button
        disabled={!hydrated || outcome === "Pending"}
        onClick={start}
        type="button"
      >
        Start request
      </button>
      <button
        disabled={outcome !== "Pending"}
        onClick={() => call?.controller.abort()}
        type="button"
      >
        Cancel request
      </button>
      <p>{outcome}</p>
      <button
        disabled={!call}
        onClick={async () => {
          if (call) {
            setStatus(JSON.stringify(await checkRequest({ data: call.id })));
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
