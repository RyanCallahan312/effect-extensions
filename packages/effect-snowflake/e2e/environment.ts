import { Config, Effect, Redacted } from "effect";

import { targetEnv } from "../examples/options.ts";

export const e2eMode = Config.String("SNOWFLAKE_E2E").pipe(
  Config.withDefault("")
);

const present = (name: string) =>
  Config.Redacted(name).pipe(
    Config.withDefault(Redacted.make("")),
    Effect.map((value) => Redacted.value(value) !== "")
  );

export const missingTarget = Effect.filter(Object.values(targetEnv), (name) =>
  present(name).pipe(Effect.map((exists) => !exists))
);

/** Credential required by the selected authenticator, never its value. */
export const missingCredential = Effect.gen(function* missingCredential() {
  const auth = yield* Config.String("SNOWFLAKE_AUTHENTICATOR").pipe(
    Config.withDefault("auth_jwt")
  );

  switch (auth) {
    case "auth_jwt": {
      return (yield* present("SNOWFLAKE_PRIVATE_KEY")) ||
        (yield* present("SNOWFLAKE_PRIVATE_KEY_PATH"))
        ? null
        : "SNOWFLAKE_PRIVATE_KEY | SNOWFLAKE_PRIVATE_KEY_PATH";
    }

    case "auth_oauth":
    case "auth_pat": {
      return (yield* present("SNOWFLAKE_TOKEN")) ? null : "SNOWFLAKE_TOKEN";
    }

    case "auth_snowflake":
    case "auth_mfa":
    case "auth_okta": {
      return (yield* present("SNOWFLAKE_PASSWORD"))
        ? null
        : "SNOWFLAKE_PASSWORD";
    }

    default: {
      // Browser OAuth, browser SSO, and WIF have no static credential.
      // The options loader rejects unknown authenticators.
      return null;
    }
  }
});
