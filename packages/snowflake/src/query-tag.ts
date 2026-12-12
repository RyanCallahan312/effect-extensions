import { Context } from "effect";
import { constUndefined } from "effect/Function";

/** Override the Snowflake query tag for statements submitted in this Effect scope. */
export const CurrentQueryTag = Context.Reference<string | undefined>(
  "@rc312/snowflake/CurrentQueryTag",
  { defaultValue: constUndefined }
);
