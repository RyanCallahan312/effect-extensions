import { Effect } from "effect";
import { expectTypeOf } from "vitest";

import { createEffectServerFn } from "../../src/index.ts";

// Compile-only: native handler calls require Start's compiler at runtime.
export const endpoint = () =>
  createEffectServerFn().handler(({ context }) => {
    expectTypeOf(context.principal).toEqualTypeOf<string>();

    return Effect.succeed(context.principal);
  });

expectTypeOf<ReturnType<ReturnType<typeof endpoint>>>().toEqualTypeOf<
  Promise<string>
>();
