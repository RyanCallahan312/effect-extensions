import type { SnowflakeClientConfig } from "@rc312/effect-snowflake/SnowflakeClient";
import { Config, Effect, Option, Redacted } from "effect";

export const targetEnv = {
  account: "SNOWFLAKE_ACCOUNT",
  database: "SNOWFLAKE_DATABASE",
  schema: "SNOWFLAKE_SCHEMA",
  username: "SNOWFLAKE_USERNAME",
  warehouse: "SNOWFLAKE_WAREHOUSE",
} as const;

/** Shared environment recipe for the runnable examples and live E2E suite. */
export const optionsFromEnv = Effect.fn("Snowflake.Example.options")(
  function* loadOptions() {
    const { authenticator, ...settings } = yield* Config.all({
      account: Config.NonEmptyString(targetEnv.account),
      authenticator: Config.Literals(
        [
          "auth_snowflake",
          "auth_jwt",
          "auth_oauth",
          "auth_oauth_authorization_code",
          "auth_ext_browser",
          "auth_okta",
          "auth_mfa",
          "auth_pat",
          "auth_wif",
        ],
        "SNOWFLAKE_AUTHENTICATOR"
      ).pipe(Config.withDefault("auth_jwt")),
      database: Config.NonEmptyString(targetEnv.database),
      driver: Config.NonEmptyString("SNOWFLAKE_ADBC_DRIVER").pipe(
        Config.withDefault("snowflake")
      ),
      schema: Config.NonEmptyString(targetEnv.schema),
      username: Config.NonEmptyString(targetEnv.username),
      warehouse: Config.NonEmptyString(targetEnv.warehouse),
    });

    const databaseOptions = {
      "adbc.snowflake.sql.client_option.client_timeout": Redacted.make("30s"),
      "adbc.snowflake.sql.client_option.login_timeout": Redacted.make("30s"),
      "adbc.snowflake.sql.client_option.request_timeout": Redacted.make("60s"),
    };

    if (authenticator === "auth_oauth_authorization_code") {
      const role = yield* Config.NonEmptyString("SNOWFLAKE_ROLE");

      // ADBC 1.16.0 only exposes Go's authorization-code flow through the URI.
      const params = new URLSearchParams({
        account: settings.account,
        authenticator: "OAUTH_AUTHORIZATION_CODE",
        clientStoreTemporaryCredential: "true",
        oauthClientId: "LOCAL_APPLICATION",
        oauthClientSecret: "LOCAL_APPLICATION",
      });

      return {
        ...settings,
        // Let the driver's two-minute browser sign-in finish before checkout times out.
        acquireTimeout: "150 seconds",
        databaseOptions: {
          ...databaseOptions,
          uri: Redacted.make(`snowflake://?${params}`),
        },
        role,
      } satisfies SnowflakeClientConfig;
    }

    const optional = yield* Config.all({
      password: Config.option(Config.Redacted("SNOWFLAKE_PASSWORD")),
      privateKey: Config.option(Config.Redacted("SNOWFLAKE_PRIVATE_KEY")),
      privateKeyPass: Config.option(
        Config.Redacted("SNOWFLAKE_PRIVATE_KEY_PASS")
      ),
      privateKeyPath: Config.option(
        Config.NonEmptyString("SNOWFLAKE_PRIVATE_KEY_PATH")
      ),
      role: Config.option(Config.NonEmptyString("SNOWFLAKE_ROLE")),
      token: Config.option(Config.Redacted("SNOWFLAKE_TOKEN")),
    });

    const options: SnowflakeClientConfig = {
      ...settings,
      authenticator,
      databaseOptions,
    };

    if (Option.isSome(optional.password)) {
      Object.assign(options, { password: optional.password.value });
    }

    if (Option.isSome(optional.privateKey)) {
      Object.assign(options, { privateKey: optional.privateKey.value });
    }

    if (Option.isSome(optional.privateKeyPass)) {
      Object.assign(options, { privateKeyPass: optional.privateKeyPass.value });
    }

    if (Option.isSome(optional.privateKeyPath)) {
      Object.assign(options, { privateKeyPath: optional.privateKeyPath.value });
    }

    if (Option.isSome(optional.role)) {
      Object.assign(options, { role: optional.role.value });
    }

    if (Option.isSome(optional.token)) {
      Object.assign(options, { token: optional.token.value });
    }

    return options;
  }
);
