import assert from "node:assert/strict";

import { getSnowflakeDiagnostics } from "@rc312/snowflake/diagnostics";
import { openPool, openSession } from "@rc312/snowflake/session-js";

export const id = 9_007_199_254_740_993n;
export const note = "bound row value";
export const privateBind = "synthetic value to omit from diagnostics";

export const adapterSql = {
  insert: 'INSERT INTO "ADAPTER_ITEMS" ("ID", "NOTE") VALUES (?, ?)',
  invalid: 'INSERT INTO "MISSING_ADAPTER_TABLE" ("NOTE") VALUES (?)',
  remove: 'DELETE FROM "ADAPTER_ITEMS" WHERE "ID" = ?',
  select: 'SELECT "ID", "NOTE" FROM "ADAPTER_ITEMS" WHERE "ID" = ?',
  selectJoin:
    'SELECT "a"."ID" AS "value", "b"."NOTE" AS "value" FROM "ADAPTER_ITEMS" AS "a" JOIN "ADAPTER_ITEMS" AS "b" ON "a"."ID" = "b"."ID" WHERE "a"."ID" = ? AND "b"."NOTE" = ?',
  update: 'UPDATE "ADAPTER_ITEMS" SET "NOTE" = ? WHERE "ID" = ?',
};

const execute = async (connection, sql, bindings, signal) => {
  try {
    const { batches, columns, names, queryId, rowsAffected } =
      await connection.execute(sql, bindings, { signal });

    const rows = batches.flatMap((batch) =>
      Array.from({ length: batch.numRows }, (_, row) =>
        names.map((_name, column) => batch.get(row, column))
      )
    );

    return { columns, queryId, rows, rowsAffected };
  } catch (error) {
    const diagnostics = getSnowflakeDiagnostics(error);
    throw Object.assign(new Error("Snowflake adapter query failed"), {
      diagnostics,
    });
  }
};

const rawQuery = (operation, params) => ({
  params,
  sql: adapterSql[operation],
});

export const verifyAdapter = async (config, compile = rawQuery) => {
  const run = (connection, operation, bindings, signal) => {
    const { sql, params } = compile(operation, bindings);

    return execute(connection, sql, params, signal);
  };

  const pool = await openPool(config, { maxConnections: 1 });

  try {
    const observer = await openSession(config);

    try {
      // Standalone execution borrows a connection. Transaction execution uses
      // the pinned connection and signal for the entire callback.
      const joined = await pool.withSession((connection, signal) =>
        run(connection, "selectJoin", [id, note], signal)
      );

      assert.deepEqual(joined.rows, [[id, note]]);
      assert.deepEqual(
        joined.columns.map(({ name, type }) => [name, type]),
        [
          ["value", "fixed"],
          ["value", "text"],
        ]
      );
      assert.ok(joined.queryId);

      await assert.rejects(
        pool.transaction(async (connection, signal) => {
          const inserted = await run(
            connection,
            "insert",
            [id + 1n, note],
            signal
          );

          assert.equal(inserted.rowsAffected, 1n);

          const updated = await run(
            connection,
            "update",
            [privateBind, id + 1n],
            signal
          );

          assert.equal(updated.rowsAffected, 1n);

          const staged = await run(connection, "select", [id + 1n], signal);
          assert.deepEqual(staged.rows, [[id + 1n, privateBind]]);
          const uncommitted = await run(observer, "select", [id + 1n]);
          assert.deepEqual(uncommitted.rows, []);

          const deleted = await run(connection, "remove", [id], signal);
          assert.equal(deleted.rowsAffected, 1n);

          await run(connection, "invalid", [privateBind], signal);
        }),
        (error) => {
          assert.equal(error.message, "Snowflake adapter query failed");
          assert.equal(error.cause, undefined);
          assert.equal(error.diagnostics.kind, "statement");
          assert.equal(error.diagnostics.outcome, "rejected");
          assert.equal(error.diagnostics.operation, "query");
          assert.ok(error.diagnostics.requestId);
          assert.doesNotMatch(
            JSON.stringify(error.diagnostics),
            /synthetic|MISSING_ADAPTER_TABLE|token/iu
          );

          return true;
        }
      );

      const original = await run(observer, "select", [id]);
      const rolledBack = await run(observer, "select", [id + 1n]);
      assert.deepEqual(original.rows, [[id, note]]);
      assert.deepEqual(rolledBack.rows, []);
    } finally {
      await observer.close();
    }
  } finally {
    await pool.close();
  }
};

export const verifyEmulatedAdapter = async (config, compile) => {
  const bootstrap = await openSession(config);

  try {
    await bootstrap.query("CREATE DATABASE ADAPTER_TEST");
    await bootstrap.query("CREATE SCHEMA ADAPTER_TEST.PUBLIC");
    await bootstrap.query(
      "CREATE TABLE ADAPTER_TEST.PUBLIC.ADAPTER_ITEMS (ID NUMBER(38,0), NOTE VARCHAR)"
    );
    await bootstrap.query(
      "INSERT INTO ADAPTER_TEST.PUBLIC.ADAPTER_ITEMS (ID, NOTE) VALUES (?, ?)",
      [id, note]
    );
  } finally {
    await bootstrap.close();
  }

  await verifyAdapter(
    { ...config, database: "ADAPTER_TEST", schema: "PUBLIC" },
    compile
  );
};
