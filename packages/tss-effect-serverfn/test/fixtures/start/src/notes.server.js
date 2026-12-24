import { getRequest } from "@tanstack/react-start/server";
import { notFound, redirect } from "@tanstack/router-core";
import {
  Context,
  Deferred,
  Effect,
  Layer,
  ManagedRuntime,
  Ref,
  Schema,
} from "effect";

export const publicError = Schema.Struct({
  code: Schema.Literal("MISSING"),
  message: Schema.String,
});

const entered = Deferred.makeUnsafe();
const released = Deferred.makeUnsafe();
export const finalizeRename = Ref.makeUnsafe(() => Effect.void);

const notes = {
  rename: (id, title) => {
    if (id === "held-finalizer") {
      const { signal } = getRequest();

      return Effect.succeed({ id, title }).pipe(
        Effect.ensuring(
          Ref.get(finalizeRename).pipe(
            Effect.flatMap((finalize) => finalize(title, signal))
          )
        )
      );
    }

    if (id === "response") {
      return Effect.succeed(new Response("raw", { status: 201 }));
    }

    if (id === "denied") {
      return Effect.fail(new Response("denied", { status: 403 }));
    }

    if (id === "redirect") {
      return Effect.fail(redirect({ href: "/login" }));
    }

    if (id === "notFound") {
      return Effect.fail(notFound());
    }

    if (id === "wait-entered") {
      return Deferred.await(entered).pipe(Effect.as("entered"));
    }

    if (id === "wait-released") {
      return Deferred.await(released).pipe(Effect.as("released"));
    }

    if (id === "wait") {
      return Effect.gen(function* wait() {
        yield* Effect.acquireRelease(Effect.void, () =>
          Deferred.succeed(released, true)
        );
        yield* Deferred.succeed(entered, true);

        return yield* Effect.never;
      });
    }

    if (id === "missing") {
      return Effect.fail({
        code: "MISSING",
        message: "Not found",
        privateValue: "never-send-this",
      });
    }

    if (id === "defect") {
      return Effect.sync(() => {
        throw new Error("never-send-this");
      });
    }

    return Effect.succeed({ id, title });
  },
};

export const runtimeEvents = [];

export class Notes extends Context.Service()("http-fixture/Notes") {
  static make = Effect.acquireRelease(
    Effect.sync(() => {
      runtimeEvents.push("layer acquired");

      return notes;
    }),
    () => Effect.sync(() => runtimeEvents.push("layer released"))
  );
  static layer = Layer.effect(this, this.make);
}

export const { disposeEffect, runPromiseExit } = ManagedRuntime.make(
  Notes.layer
);
