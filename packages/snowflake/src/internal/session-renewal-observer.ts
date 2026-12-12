import { Context, Function } from "effect";

/** Pool-owned diagnostics captured when a physical transport is created. */
export const SessionRenewalObserver = Context.Reference<
  (outcome: "success" | "failure") => void
>("@rc312/snowflake/SessionRenewalObserver", {
  defaultValue: () => Function.constVoid,
});
