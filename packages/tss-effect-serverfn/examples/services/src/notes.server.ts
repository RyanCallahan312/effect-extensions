import { Context, Effect, Layer, Ref, Schema } from "effect";

import { NoteMissing } from "#errors.ts";

const simulateDefect = (): never => {
  throw new Error("services-private-diagnostic");
};

const make = Effect.gen(function* notes() {
  const title = yield* Ref.make("First note");

  return {
    read: Ref.get(title).pipe(
      Effect.map((value) => ({ id: "1", title: value }))
    ),
    rename: Effect.fn("Notes.rename")(function* rename(
      id: string,
      value: string
    ) {
      if (id !== "1") {
        return yield* new NoteMissing({ message: "Note does not exist" });
      }

      if (Schema.is(Schema.Literal("crash"))(value)) {
        return yield* Effect.sync(simulateDefect);
      }

      return yield* Ref.set(title, value);
    }),
  };
});

export class Notes extends Context.Service<
  Notes,
  Effect.Success<typeof make>
>()("example/Notes") {
  static readonly make = make;
  static readonly layer = Layer.effect(this, this.make);
}
