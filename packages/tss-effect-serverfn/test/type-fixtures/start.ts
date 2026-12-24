import { createMiddleware, createStart } from "@tanstack/react-start";
import { Layer, ManagedRuntime } from "effect";

import { createEffectMiddleware } from "../../src/index.ts";

const auth = createMiddleware({ type: "function" }).server(
  async ({ next }) => await next({ context: { principal: "user" } })
);

const application = ManagedRuntime.make(Layer.empty);

const boundary = createEffectMiddleware({
  fallbackFailure: { code: "INTERNAL" },
  resolve: () => application,
});

export const startInstance = createStart(() => ({
  functionMiddleware: [boundary, auth],
}));
