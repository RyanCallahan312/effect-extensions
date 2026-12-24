import { createCsrfMiddleware, createStart } from "@tanstack/react-start";
import { Schema } from "effect";

const isServerFn = Schema.is(Schema.Literal("serverFn"));

const csrf = createCsrfMiddleware({
  filter: (context) => isServerFn(context.handlerType),
});

export const startInstance = createStart(() => ({
  requestMiddleware: [csrf],
}));
