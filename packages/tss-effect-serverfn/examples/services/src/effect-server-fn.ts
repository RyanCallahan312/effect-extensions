import {
  createEffectMiddleware,
  createEffectServerFn as base,
} from "@rc312/tss-effect-serverfn";
import { createServerOnlyFn } from "@tanstack/react-start";

import type * as Runtime from "#runtime.server.ts";

export const createEffectServerFn = base().middleware([
  createEffectMiddleware({
    fallbackFailure: { code: "INTERNAL", message: "Something went wrong" },
    resolve: createServerOnlyFn(
      (): PromiseLike<typeof Runtime> => import("#runtime.server.ts")
    ),
  }),
]);
