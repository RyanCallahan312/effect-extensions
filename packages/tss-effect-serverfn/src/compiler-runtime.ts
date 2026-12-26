import { Effect, Predicate, Ref, Schema } from "effect";

import { executionKey, ExecutionPhase } from "#execution.ts";
import type { ExecutionCapability } from "#execution.ts";

/**
 * Nominal token carrying input decoding across native middleware validation.
 * The class identity prevents arbitrary user data from impersonating a decoder.
 */
class PendingInput<R> {
  readonly decode: Effect.Effect<unknown, Schema.SchemaError, R>;

  constructor(decode: Effect.Effect<unknown, Schema.SchemaError, R>) {
    this.decode = decode;
  }
}

/**
 * Adapt a raw Effect Schema into a deferred validator for generated Start code.
 *
 * Constructing the validator or applying it to input does not run decoding.
 * {@link effectHandler} executes the stored decoder in the same runtime and
 * Scope as business work, so service requirements and finalizers are preserved.
 *
 * @param schema - Endpoint Schema evaluated at the original declaration site.
 * @returns A native validator that wraps raw input in a pending decoder.
 * @internal
 */
export const prepareInput = <S extends Schema.Constraint>(schema: S) => {
  const decode = Schema.decodeUnknownEffect(schema);

  return (value: S["Encoded"]) =>
    new PendingInput<S["DecodingServices"]>(
      Effect.suspend(() => decode(value))
    );
};

/**
 * Adapt an Effect-returning callback into Start's Promise-based provider handler.
 *
 * Pending input is decoded first and written back to the native context. Phase
 * transitions let the boundary distinguish input errors from business failures.
 * Callback construction is suspended so synchronous throws become defects.
 *
 * @param handler - The original application handler retained by compiler lowering.
 * @returns A provider callback that delegates execution to the request capability.
 * @throws {Error} If execution middleware has not supplied a valid capability.
 * @internal
 */
export const effectHandler = <
  C extends Record<"data", unknown> & Record<"context", ExecutionCapability<R>>,
  A,
  E,
  R = never,
>(
  handler: (context: C) => Effect.Effect<A, E, R>
) => {
  const isPending = Schema.is(Schema.instanceOf(PendingInput<R>));

  return (context: C): PromiseLike<A> => {
    const execution = context.context[executionKey];

    if (
      !Predicate.isObject(execution) ||
      !Predicate.isFunction(execution.run)
    ) {
      throw new TypeError(
        "Effect server functions require createEffectMiddleware"
      );
    }

    const program = Effect.gen(function* executeProgram() {
      if (isPending(context.data)) {
        const phase = yield* ExecutionPhase;
        yield* Ref.set(phase, "input");
        // Why: Update the native context so post-handler middleware also sees decoded data.
        context.data = yield* context.data.decode;
        yield* Ref.set(phase, "execution");
      }

      return yield* Effect.suspend(() => handler(context));
    });

    return execution.run(program);
  };
};
