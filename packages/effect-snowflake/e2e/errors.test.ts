import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, describe } from "node:test";

import { SnowflakeError } from "@rc312/effect-snowflake";
import { Effect, Predicate, Redacted } from "effect";
import {
  AuthenticationError,
  ConstraintError,
  SqlSyntaxError,
  StatementTimeoutError,
  UnknownError,
} from "effect/sql/SqlError";

import {
  assertSanitized,
  causeOf,
  liveRuntime,
  liveTest,
  uniqueName,
  withTable,
  withSql,
} from "./live.ts";

const runtime = liveRuntime();
const raw = liveRuntime({ exposeRawCause: true });
const timeout = liveRuntime({ statementTimeout: "2 seconds" });

after(() => Promise.all([runtime.dispose(), raw.dispose(), timeout.dispose()]));

const failure = (text: string) =>
  withSql((sql) => Effect.flip(sql.unsafe(text)));

describe("live: error classification", { concurrency: false }, () => {
  liveTest(
    "a syntax error is SqlSyntaxError, 42000 / 1003, not retryable",
    async () => {
      const marker = uniqueName("SYNTAX");

      const error = await runtime.runPromise(failure(`selec 1 as ${marker}`));

      assert.ok(error.reason instanceof SqlSyntaxError);
      assert.equal(error.isRetryable, false);
      assert.equal(error.reason.operation, "query");
      assert.equal(causeOf(error).sqlState, "42000");
      assert.equal(causeOf(error).vendorCode, 1003);
      assertSanitized(error, [marker, "selec", "syntax error", "compilation"]);
    }
  );

  liveTest(
    "a missing table is SqlSyntaxError, 42S02 / 2003, without its name",
    async () => {
      const missing = uniqueName("MISSING");

      const error = await runtime.runPromise(
        failure(`select * from ${missing}`)
      );

      assert.ok(error.reason instanceof SqlSyntaxError);
      assert.equal(causeOf(error).sqlState, "42S02");
      assert.equal(causeOf(error).vendorCode, 2003);
      assertSanitized(error, [missing, "does not exist"]);
    }
  );

  liveTest(
    "a NOT NULL violation is ConstraintError, 22000 / 100072",
    async () => {
      const error = await runtime.runPromise(
        withTable("ID number(38, 0) not null", (table) =>
          withSql((sql) =>
            Effect.flip(sql`insert into ${sql(table)} (ID) values (${null})`)
          )
        )
      );

      assert.ok(error.reason instanceof ConstraintError);
      // Every SqlClient statement runs through executeQuery.
      assert.equal(error.reason.operation, "query");
      assert.equal(causeOf(error).sqlState, "22000");
      assert.equal(causeOf(error).vendorCode, 100_072);
      assertSanitized(error, ["NULL result", "non-nullable"]);
    }
  );

  liveTest(
    "division by zero is UnknownError with SQLSTATE 22012 / 100051",
    async () => {
      const error = await runtime.runPromise(failure("select 1 / 0 as X"));

      // effect/sql has no data-exception reason; the SQLSTATE stays readable.
      assert.ok(error.reason instanceof UnknownError);
      assert.equal(error.isRetryable, false);
      assert.equal(causeOf(error).sqlState, "22012");
      assert.equal(causeOf(error).vendorCode, 100_051);
      assertSanitized(error, ["Division by zero", "division"]);
    }
  );

  liveTest(
    "statementTimeout ends a long statement with StatementTimeoutError, 57014 / 630",
    async () => {
      const started = Date.now();

      const error = await timeout.runPromise(
        failure("select system$wait(30) as X")
      );

      assert.ok(
        Date.now() - started < 25_000,
        "the session timeout ended the statement early"
      );
      assert.ok(error.reason instanceof StatementTimeoutError);
      assert.equal(error.isRetryable, true);
      assert.equal(causeOf(error).sqlState, "57014");
      assert.equal(causeOf(error).vendorCode, 630);
      assertSanitized(error, ["system$wait", "timeout of"]);
    }
  );

  liveTest(
    "rejected credentials are AuthenticationError, 08004 / 390100, and the client is still made",
    async () => {
      // A user that does not exist: no real user can be locked out by it.
      const username = uniqueName("NO_SUCH_USER");
      const password = randomUUID();

      const rejected = liveRuntime({
        authenticator: "auth_snowflake",
        password: Redacted.make(password),
        privateKey: undefined,
        privateKeyPass: undefined,
        privateKeyPath: undefined,
        token: undefined,
        username,
        // A failed warm-up handshake is logged, not fatal.
        warmUp: true,
      });

      try {
        const error = await rejected.runPromise(failure("select 1"));

        assert.ok(error.reason instanceof AuthenticationError);
        assert.equal(error.isRetryable, false);
        assert.equal(error.reason.operation, "connect");
        assert.equal(causeOf(error).sqlState, "08004");
        assert.equal(causeOf(error).vendorCode, 390_100);
        assertSanitized(error, [username, password, "Incorrect username"]);
      } finally {
        await rejected.dispose();
      }
    }
  );

  liveTest(
    "exposeRawCause puts the native error on the reason instead",
    async () => {
      const error = await raw.runPromise(failure("selec 1"));

      assert.ok(error.reason instanceof SqlSyntaxError);
      assert.ok(!(error.reason.cause instanceof SnowflakeError));
      assert.ok(Predicate.hasProperty(error.reason.cause, "sqlState"));
      assert.equal(error.reason.cause.sqlState, "42000");
    }
  );
});
