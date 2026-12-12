import { Predicate } from "effect";

/** Copy the configured values before validation so requests never invoke getters. */
export const snapshotParameters = (
  parameters: Readonly<Record<string, string>>
) => {
  if (!Predicate.isObject(parameters)) {
    throw new TypeError("Expected Snowflake session parameters to be a record");
  }

  return Object.freeze({ ...parameters });
};
