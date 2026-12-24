import { Schema } from "effect";

export class NoteMissing extends Schema.TaggedError<
  NoteMissing,
  { readonly brand: unique symbol }
>()("NoteMissing", { message: Schema.String }) {}
