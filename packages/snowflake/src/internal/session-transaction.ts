import { Cause, Effect, Exit, Option, Scope } from "effect";

import type { ConnectorSessionService } from "../session.ts";
import { SessionError } from "./session-error.ts";
import {
  ReserveSession,
  SessionTransactionControl,
  transactionControlTimeout,
} from "./session-reservation.ts";
import type { SessionReservation } from "./session-reservation.ts";

export const reserveSession = (session: ConnectorSessionService) =>
  session[ReserveSession] ??
  Effect.fail(
    new SessionError({
      kind: "unsupported",
      message: "The supplied Snowflake session does not support reservation",
      operation: "reserve",
    })
  );

const rejectedStatement = (cause: Cause.Cause<SessionError>) => {
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));

  return (
    !Cause.hasDies(cause) &&
    !Cause.hasInterrupts(cause) &&
    error?.kind === "statement" &&
    error.operation !== "renew" &&
    error.code !== undefined &&
    !error.code.startsWith("39") &&
    !error.acknowledgementUnknown &&
    !error.queryOutcomeUnknown
  );
};

export const transactionControls = (
  session: ConnectorSessionService,
  lease: SessionReservation
) => {
  const control = (sql: string) =>
    lease.provideControl(
      session[SessionTransactionControl]?.(sql) ??
        session.execute(sql).pipe(
          Effect.asVoid,
          Effect.interruptible,
          Effect.timeoutOrElse({
            duration: transactionControlTimeout,
            orElse: () =>
              Effect.fail(
                new SessionError({
                  acknowledgementUnknown: true,
                  kind: "transport",
                  message: "Snowflake transaction control timed out",
                  operation: "transaction",
                  timedOut: true,
                })
              ),
          })
        )
    );

  const rollback = control("ROLLBACK").pipe(
    Effect.onError(() => lease.invalidate)
  );

  // The original body/commit failure stays observable even if cleanup fails.
  // Failed cleanup has already retired this physical session.
  const cleanup = lease.seal.pipe(
    Effect.andThen(rollback),
    Effect.catchCause(() =>
      Effect.logWarning(
        "Snowflake transaction rollback failed and the session was retired"
      )
    )
  );

  return {
    begin: (sql = "BEGIN TRANSACTION") =>
      (lease.beginTransaction ?? Effect.void).pipe(
        Effect.andThen(
          control(sql).pipe(
            Effect.onError((cause) =>
              rejectedStatement(cause) ? Effect.void : lease.invalidate
            )
          )
        )
      ),
    commit: lease.seal.pipe(
      Effect.andThen(control("COMMIT")),
      // A lost commit acknowledgement cannot be resolved by resubmitting it.
      Effect.onError((cause) =>
        rejectedStatement(cause) ? cleanup : lease.invalidate
      ),
      // oxlint-disable-next-line promise/prefer-await-to-callbacks -- Transform the typed failure after cleanup.
      Effect.mapError((error) =>
        error.acknowledgementUnknown === true ||
        error.queryOutcomeUnknown === true
          ? new SessionError({
              ...error,
              commitUnknown: true,
              message: "Snowflake could not establish the COMMIT outcome",
            })
          : error
      )
    ),
    rollback: cleanup,
  };
};

export const withReservedSession = <A, E, R>(
  session: ConnectorSessionService,
  use: (lease: SessionReservation) => Effect.Effect<A, E, R>
) =>
  Effect.acquireUseRelease(
    Scope.make(),
    (scope) =>
      Effect.flatMap(Scope.provide(reserveSession(session), scope), use),
    Scope.close
  );

export const withSessionTransaction = <A, E, R>(
  session: ConnectorSessionService,
  use: (lease: SessionReservation) => Effect.Effect<A, E, R>,
  onCommitStart?: () => void
) =>
  withReservedSession(session, (lease) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* runReservedTransaction() {
        const controls = transactionControls(session, lease);
        yield* controls.begin();

        const body = Effect.suspend(() => use(lease));

        // The Promise boundary can keep COMMIT observable after the body
        // settles. A cancellation that interrupts the body still rolls back.
        const exit = yield* Effect.exit(
          restore(
            onCommitStart === undefined
              ? body
              : body.pipe(Effect.tap(() => Effect.sync(onCommitStart)))
          )
        );

        if (Exit.isSuccess(exit)) {
          yield* controls.commit;

          return exit.value;
        }

        yield* controls.rollback;

        return yield* Effect.failCause(exit.cause);
      })
    )
  );
