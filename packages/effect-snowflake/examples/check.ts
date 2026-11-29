import { Console, Effect } from "effect";

import { runMain } from "./main.ts";
import { optionsFromEnv } from "./options.ts";

// Validate names and credential wrapping without loading the native driver.
runMain(
  optionsFromEnv().pipe(
    Effect.andThen(Console.info("Snowflake example configuration is valid."))
  )
);
