import { Cause, Data, Option } from "effect";

import { SessionError } from "./session-error.ts";
import { sameQueryId } from "./session-query-status.ts";

// A verified receipt survives failed polls and credential renewal. Only a
// refusal of the original POST may return to Dispatched with the same UUID.
interface Identified {
  readonly queryId: string;
}

interface Unidentified {
  readonly queryId?: undefined;
}

type Stage = Data.TaggedEnum<{
  Prepared: Unidentified;
  Dispatched: Unidentified;
  Refused: Unidentified;
  Unconfirmed: Identified;
  Pending: Identified;
  Detached: Identified;
  Rejected: { readonly queryId: string | undefined };
  // A terminal receipt has been verified, but result framing is not yet known.
  Received: Identified;
  Completed: Identified;
}>;

export const Submission = Data.taggedEnum<Stage>();

export interface SubmissionProgress {
  requestId?: string;
  state: Stage;
}

const unknownStage = (error: SessionError, state: Stage) => {
  if (
    Submission.$is("Pending")(state) ||
    Submission.$is("Unconfirmed")(state)
  ) {
    return "execution";
  }

  if (
    Submission.$is("Dispatched")(state) &&
    (error.kind !== "http" || (error.status ?? 0) >= 500)
  ) {
    return "acknowledgement";
  }
};

export const correlateQueryFailure = (
  error: SessionError,
  progress: SubmissionProgress,
  mode: "query" | "describe" | "submit" | "transaction"
) => {
  const requestId = progress.requestId ?? error.requestId;
  const queryId = progress.state.queryId ?? error.queryId;

  const crossed =
    queryId !== undefined &&
    error.queryId !== undefined &&
    !sameQueryId(queryId, error.queryId);

  const operation = error.operation === "query" ? mode : error.operation;
  const unknown = unknownStage(error, progress.state);

  if (
    requestId === error.requestId &&
    queryId === error.queryId &&
    operation === error.operation &&
    unknown === undefined
  ) {
    return error;
  }

  return new SessionError({
    ...error,
    acknowledgementUnknown:
      unknown === "acknowledgement" || error.acknowledgementUnknown,
    code: crossed ? undefined : error.code,
    message: error.message,
    operation,
    queryId,
    queryOutcomeUnknown: unknown === "execution" || error.queryOutcomeUnknown,
    requestId,
    sqlState: crossed ? undefined : error.sqlState,
  });
};

// Decide physical usability separately from whether the last statement
// preserved the context required to admit a different pool borrower.
export const failedSubmission = (
  state: Stage,
  cause: Cause.Cause<SessionError>
) => {
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  const interrupted = Cause.hasInterrupts(cause);
  const cleanFailure = !interrupted && !Cause.hasDies(cause);
  const settled = "settled" as const;
  const retire = "retire" as const;
  const cancel = "cancel" as const;

  return Submission.$match(state, {
    Completed: () => settled,
    Detached: () => retire,
    Dispatched: () =>
      interrupted || error?.timedOut ? cancel : ("unresolved" as const),
    Pending: () => cancel,
    Prepared: () => settled,
    Received: () =>
      cleanFailure && error?.kind === "unsupported" ? settled : retire,
    Refused: () => retire,
    Rejected: () =>
      cleanFailure &&
      error?.kind === "statement" &&
      error.code !== undefined &&
      !error.code.startsWith("39") &&
      /^(?:2[23]|42|57014$)/u.test(error.sqlState ?? "")
        ? settled
        : retire,
    Unconfirmed: () => "unresolved" as const,
  });
};
