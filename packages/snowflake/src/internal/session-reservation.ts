import {
  Context,
  Duration,
  Effect,
  Exit,
  Scope,
  Semaphore,
  Stream,
} from "effect";

import { SessionError } from "./session-error.ts";

export const ReserveSession = Symbol.for(
  "@rc312/snowflake/ConnectorSession/reserve"
);

export const SessionReusable = Symbol.for(
  "@rc312/snowflake/ConnectorSession/reusable"
);

export const CloseSession = Symbol.for(
  "@rc312/snowflake/ConnectorSession/close"
);

export const SessionNaming = Symbol.for("@rc312/snowflake/SessionNaming");

export const SessionTransactionControl = Symbol.for(
  "@rc312/snowflake/ConnectorSession/transactionControl"
);

export const transactionControlTimeout = Duration.seconds(10);

export interface SessionReservation {
  readonly beginTransaction?: Effect.Effect<void, SessionError>;
  readonly invalidate: Effect.Effect<void>;
  readonly seal: Effect.Effect<void>;
  readonly provideControl: <A, E, R>(
    effect: Effect.Effect<A, E, R>
  ) => Effect.Effect<A, E, R>;
  readonly provide: <A, E, R>(
    effect: Effect.Effect<A, E, R>,
    transactionService?: { readonly key: string }
  ) => Effect.Effect<A, E, R>;
  readonly provideStream: <A, E, R>(
    stream: Stream.Stream<A, E, R>
  ) => Stream.Stream<A, E, R>;
}

interface Lease {
  finishing: boolean;
  revoked: boolean;
  transaction: boolean;
  readonly statements: Semaphore.Semaphore;
}

interface Access {
  readonly control: boolean;
  readonly lease: Lease;
  readonly transactionKey: Context.Service<unknown, unknown> | undefined;
}

const Reservations = Context.Service<ReadonlyMap<Semaphore.Semaphore, Access>>(
  "@rc312/snowflake/SessionReservations"
);

export const makeSessionReservation = Effect.fnUntraced(
  function* makeSessionReservation(
    unavailable: () => SessionError,
    retire: Effect.Effect<void> = Effect.void,
    beforeTransaction: Effect.Effect<void, SessionError> = Effect.void
  ) {
    const gate = yield* Semaphore.make(1);
    let invalid = false;

    const inherited = (context: Context.Context<never>) => {
      const access = Context.getOrUndefined(context, Reservations)?.get(gate);

      if (
        access?.transactionKey !== undefined &&
        Context.getOrUndefined(context, access.transactionKey) === undefined
      ) {
        return;
      }

      return access;
    };

    const unavailableTo = (access: Access | undefined) =>
      invalid ||
      access?.lease.revoked === true ||
      (access?.lease.finishing === true && !access.control);

    const run = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.contextWith((context: Context.Context<never>) => {
        const access = inherited(context);

        if (unavailableTo(access)) {
          return Effect.fail(unavailable());
        }

        const validate = Effect.suspend<A, E | SessionError, R>(() =>
          unavailableTo(access) ? Effect.fail(unavailable()) : effect
        );

        return (access?.lease.statements ?? gate).withPermit(validate);
      });

    const reservation = Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* reserve() {
        const context = yield* Effect.context();

        if (invalid || inherited(context) !== undefined) {
          return yield* unavailable();
        }

        const ownerScope = yield* Effect.scope;
        const permitScope = yield* Scope.make();
        yield* restore(Scope.provide(gate.takeScoped(1), permitScope)).pipe(
          Effect.onError((cause) =>
            Scope.close(permitScope, Exit.failCause(cause))
          )
        );

        if (invalid) {
          const error = unavailable();
          yield* Scope.close(permitScope, Exit.fail(error));

          return yield* error;
        }

        const lease: Lease = {
          finishing: false,
          revoked: false,
          statements: Semaphore.makeUnsafe(1),
          transaction: false,
        };

        // A single finalizer keeps revocation, draining and global release
        // sequential even under a parallel parent scope.
        yield* Scope.addFinalizerExit(ownerScope, (exit) =>
          Effect.sync(() => {
            lease.revoked = true;
          }).pipe(
            Effect.andThen(lease.statements.withPermit(Effect.void)),
            Effect.ensuring(Scope.close(permitScope, exit))
          )
        );

        if (lease.revoked) {
          return yield* unavailable();
        }

        const mark = (
          control: boolean,
          transactionService?: { readonly key: string }
        ) => {
          const transactionKey =
            transactionService &&
            Context.Service<unknown>(transactionService.key);

          return Effect.contextWith((current: Context.Context<never>) =>
            Effect.succeed(
              new Map([
                ...(Context.getOrUndefined(current, Reservations) ?? []),
                [gate, { control, lease, transactionKey }],
              ])
            )
          );
        };

        const reserved: SessionReservation = {
          beginTransaction: lease.statements.withPermit(
            Effect.suspend(() =>
              invalid || lease.revoked || lease.finishing
                ? Effect.fail(unavailable())
                : beforeTransaction.pipe(
                    Effect.tap(() =>
                      Effect.sync(() => {
                        lease.transaction = true;
                      })
                    )
                  )
            )
          ),
          invalidate: Effect.suspend(() => {
            if (lease.revoked) {
              return Effect.void;
            }

            invalid = true;

            return retire;
          }),
          provide: (effect, transactionService) =>
            Effect.provideServiceEffect(
              effect,
              Reservations,
              mark(false, transactionService)
            ),
          provideControl: (effect) =>
            Effect.provideServiceEffect(effect, Reservations, mark(true)),
          provideStream: (stream) =>
            Stream.provideServiceEffect(stream, Reservations, mark(false)),
          seal: Effect.sync(() => {
            lease.finishing = true;
          }),
        };

        return reserved;
      })
    );

    const isControl = Effect.contextWith((context: Context.Context<never>) =>
      Effect.succeed(inherited(context)?.control === true)
    );

    const checkAccess = Effect.contextWith((context: Context.Context<never>) =>
      unavailableTo(inherited(context))
        ? Effect.fail(unavailable())
        : Effect.void
    );

    const checkAsyncSubmission = Effect.contextWith(
      (context: Context.Context<never>) =>
        inherited(context)?.lease.transaction
          ? Effect.fail(
              new SessionError({
                kind: "unsupported",
                message:
                  "A managed Snowflake transaction must await statement completion",
                operation: "transaction",
              })
            )
          : Effect.void
    );

    return { checkAccess, checkAsyncSubmission, isControl, reservation, run };
  }
);
