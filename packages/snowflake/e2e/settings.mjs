// CLI boundary shared by the live smoke test and benchmark. Never print the
// returned object because it contains the bearer token.
export const missingSettings = () =>
  ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_TOKEN", "SNOWFLAKE_WAREHOUSE"].filter(
    (name) => !process.env[name]?.trim()
  );

export const readSettings = () => {
  const missing = missingSettings();

  if (missing.length > 0) {
    throw new Error(`Missing live Snowflake settings: ${missing.join(", ")}`);
  }

  const tokenType = process.env.SNOWFLAKE_TOKEN_TYPE ?? "OAUTH";

  if (
    !["OAUTH", "PROGRAMMATIC_ACCESS_TOKEN", "KEYPAIR_JWT"].includes(tokenType)
  ) {
    throw new Error(
      "SNOWFLAKE_TOKEN_TYPE must be OAUTH, PROGRAMMATIC_ACCESS_TOKEN, or KEYPAIR_JWT"
    );
  }

  return {
    account: process.env.SNOWFLAKE_ACCOUNT,
    database: process.env.SNOWFLAKE_DATABASE || undefined,
    parameters: { use_cached_result: "false" },
    role: process.env.SNOWFLAKE_ROLE || undefined,
    schema: process.env.SNOWFLAKE_SCHEMA || undefined,
    token: process.env.SNOWFLAKE_TOKEN,
    tokenType,
    warehouse: process.env.SNOWFLAKE_WAREHOUSE,
  };
};
