import { setResponseStatus } from "@tanstack/react-start/server";
import { isNotFound, isRedirect } from "@tanstack/router-core";
import {
  Cause,
  Effect,
  ErrorReporter,
  Exit,
  Option,
  Predicate,
  Schema,
} from "effect";
import type { HttpServerRequest } from "effect/http";

import type { EffectConfiguration, FailureReport } from "#effect-middleware.ts";
import {
  getServerFnFailureDisposition,
  ownFailure,
} from "#provenance.server.ts";

const isResponse = Schema.is(Schema.instanceOf(Response));
const isInput = Schema.is(Schema.Literal("input"));
const isExecution = Schema.is(Schema.Literal("execution"));

const isControlFlow = (value: Cause.UnknownError["cause"]) =>
  isResponse(value) || isRedirect(value) || isNotFound(value);

/**
 * Extract a typed failure only when it is the Cause's sole reason.
 * Mixed Causes, defects, and interruption cannot qualify as a public business
 * error. `Some(undefined)` still represents a real typed failure.
 */
const getSingleFailure = <E>(cause: Cause.Cause<E>): Option.Option<E> => {
  const reason = cause.reasons.length === 1 ? cause.reasons[0] : undefined;

  return reason && Cause.isFailReason(reason)
    ? Option.some(reason.error)
    : Option.none();
};

const isOwnedFailure = (value: Cause.UnknownError["cause"]) =>
  getServerFnFailureDisposition(value) !== undefined;

const suppressInterruption = <E>(cause: Cause.Cause<E>) => {
  const rejection = Cause.squash(cause);

  return Predicate.isObject(rejection)
    ? ownFailure(rejection, "suppress", cause)
    : ownFailure(new Cause.UnknownError(rejection), "suppress", cause);
};

/**
 * Select the rejection for a runtime failure without invoking application policy.
 * Runtime faults are never approved by the business-error schema, even when
 * they resemble a public error or native redirect.
 *
 * @param fallback - Trusted rejection record to copy for an unexpected failure.
 * @param cause - Original failure retained in the server-local registry.
 * @returns The squashed interruption, or a fresh fallback with native reporting ownership.
 * @internal
 */
export const runtimeFailure = <F extends object, E>(
  fallback: F,
  cause: Cause.Cause<E>
) =>
  Cause.hasInterruptsOnly(cause)
    ? suppressInterruption(cause)
    : ownFailure({ ...fallback }, "native", cause);

const isPassthrough = Option.liftThrowable(
  (value: Cause.UnknownError["cause"]) =>
    isControlFlow(value) || isOwnedFailure(value)
);

/**
 * Handle a rejection escaping the native middleware chain.
 * Recognized control flow and already-owned rejections retain their identity.
 * Other values, including objects whose inspection throws, receive the trusted
 * fallback without loading the application runtime.
 *
 * @param fallback - Trusted rejection record for unrecognized failures.
 * @param error - Value thrown by native middleware or the generated handler.
 * @returns The recognized rejection or a registered fallback record.
 * @internal
 */
export const middlewareFailure = (
  fallback: Readonly<object>,
  error: Cause.UnknownError["cause"]
) =>
  Predicate.isObjectKeyword(error) &&
  Option.contains(isPassthrough(error), true)
    ? error
    : runtimeFailure(fallback, Cause.fail(error));

/**
 * Await the selected reporter and determine who owns further reporting.
 * An explicit override replaces native reporting and its ignore policy. The
 * override is interruptible and timeout-bounded even during masked rejection
 * processing. Reporter failures leave ownership with the outer framework.
 *
 * @returns An Effect yielding `boundary` after handling, `suppress` for a native
 * ignore annotation, or `native` when outer framework reporting is still needed.
 */
const reportFailure = Effect.fnUntraced(function* reportFailure<
  ReporterError,
  R,
  RuntimeError,
  P extends object,
>(
  report: FailureReport,
  configuration: EffectConfiguration<R, RuntimeError, P, ReporterError>,
  ignoredByNativeReporter: boolean
): Effect.fn.Return<
  "native" | "boundary" | "suppress",
  never,
  R | HttpServerRequest.HttpServerRequest
> {
  const { reportFailure: override, reportTimeout } = configuration;

  if (override) {
    const reportingExit = yield* Effect.exit(
      Effect.suspend(() => override(report)).pipe(
        Effect.interruptible,
        Effect.timeout(reportTimeout ?? "5 seconds")
      )
    );

    return Exit.isSuccess(reportingExit) ? "boundary" : "native";
  }

  const reporters = yield* ErrorReporter.CurrentErrorReporters;
  const reportingExit = yield* Effect.exit(ErrorReporter.report(report.cause));

  if (ignoredByNativeReporter) {
    return "suppress";
  }

  return Exit.isSuccess(reportingExit) && reporters.size > 0
    ? "boundary"
    : "native";
});

/**
 * Project a completed operation's Cause into a client rejection and report it.
 *
 * Pure interruption and native control flow pass through without reporting.
 * Ordinary decoder failures become `INVALID_INPUT` with HTTP 400. Only a single
 * execution failure can be approved by the public-error encoder; other failures
 * use the trusted fallback. Diagnostics stay attached by server-local identity.
 *
 * The caller must close the operation Scope before running this Effect and
 * contain any defect in projection itself. Encoder/reporter services come from
 * the application runtime and HTTP request, not the closed operation Scope.
 *
 * @returns An Effect yielding the rejection value for the Promise boundary to
 * throw. The original Cause is preserved separately from the client payload.
 * @internal
 */
export const projectFailure = Effect.fnUntraced(function* projectFailure<
  ReporterError,
  R,
  RuntimeError,
  P extends object,
>(
  cause: Cause.Cause<unknown>,
  phase: FailureReport["phase"],
  configuration: EffectConfiguration<R, RuntimeError, P, ReporterError>,
  fallback: Readonly<object>,
  serverFnMeta: FailureReport["serverFnMeta"]
) {
  if (Cause.hasInterruptsOnly(cause)) {
    return suppressInterruption(cause);
  }

  let failure: FailureReport["failure"] = { ...fallback };
  let processingCause: Cause.Cause<unknown> | undefined;

  const inspectionExit = yield* Effect.exit(
    Effect.sync(() => {
      const single = getSingleFailure(cause);

      return Option.isSome(single)
        ? {
            ignored: ErrorReporter.isIgnored(single.value),
            invalidInput: isInput(phase) && Schema.isSchemaError(single.value),
            passthrough:
              isControlFlow(single.value) || isOwnedFailure(single.value),
            value: single.value,
          }
        : undefined;
    })
  );

  if (Exit.isFailure(inspectionExit)) {
    processingCause = inspectionExit.cause;
  } else if (inspectionExit.value) {
    const single = inspectionExit.value;

    if (single.passthrough && Predicate.isObjectKeyword(single.value)) {
      return single.value;
    }

    if (single.invalidInput) {
      yield* Effect.sync(() => {
        setResponseStatus(400);
      });

      return ownFailure(
        { code: "INVALID_INPUT", message: "Invalid input" },
        "suppress",
        cause
      );
    }

    const { publicError } = configuration;

    if (isExecution(phase) && publicError) {
      const encodingExit = yield* Effect.exit(
        Effect.suspend(() =>
          Schema.encodeUnknownEffect(publicError, {
            onExcessProperty: "ignore",
          })(single.value)
        )
      );

      if (Exit.isSuccess(encodingExit)) {
        failure = encodingExit.value;
      } else {
        processingCause = encodingExit.cause;
      }
    }
  }

  const report: FailureReport = {
    cause,
    failure,
    phase,
    processingCause,
    serverFnMeta,
  };

  const ignored =
    Exit.isSuccess(inspectionExit) && inspectionExit.value?.ignored === true;

  const disposition = yield* reportFailure(report, configuration, ignored);

  if (Predicate.isObject(failure)) {
    return ownFailure({ ...failure }, disposition, cause);
  }

  return ownFailure({ ...fallback }, "native", cause);
});
