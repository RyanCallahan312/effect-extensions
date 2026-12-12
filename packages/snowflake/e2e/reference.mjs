import { createRequire } from "node:module";
import path from "node:path";
import { promisify } from "node:util";

const requireSdk = createRequire(path.join(process.argv[3], "package.json"));
const sdk = requireSdk("snowflake-sdk");

const cancelStatement = async (connection, sqlText) => {
  const completion = Promise.withResolvers();

  const statement = connection.execute({
    complete: (error) => completion.resolve(error?.code),
    sqlText,
  });

  const probe = await fetch(
    `http://127.0.0.1:${Number(process.argv[2])}/__reference_in_flight`,
    { signal: AbortSignal.timeout(6000) }
  );

  if (!probe.ok) {
    throw new Error("Reference request did not arrive");
  }

  await probe.arrayBuffer();
  await promisify(statement.cancel.bind(statement))();

  if ((await completion.promise) !== "000604") {
    throw new Error("Expected statement cancellation");
  }
};

try {
  if (requireSdk("snowflake-sdk/package.json").version !== "2.3.1") {
    throw new Error("Unexpected Node reference version");
  }

  sdk.configure({ logLevel: "OFF" });

  const connection = sdk.createConnection({
    accessUrl: `http://127.0.0.1:${Number(process.argv[2])}`,
    account: "fixture",
    authenticator: "OAUTH",
    token: "fixture-oauth",
    username: "fixture",
  });

  await promisify(connection.connect.bind(connection))();

  try {
    const query = promisify((done) => {
      connection.execute({
        complete: (error, _statement, rows) => done(error, rows),
        sqlText: "SELECT DRIVER_REFERENCE",
      });
    });

    const rows = await query();

    if (rows.length !== 1 || rows[0].RESULT !== "ok") {
      throw new Error("Unexpected Node reference row");
    }

    await cancelStatement(connection, "SELECT DRIVER_CANCEL_EARLY");
    await cancelStatement(connection, "SELECT DRIVER_CANCEL");
  } finally {
    await promisify(connection.destroy.bind(connection))();
  }
} catch {
  process.exitCode = 1;
}
