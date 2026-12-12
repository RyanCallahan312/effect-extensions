import assert from "node:assert/strict";
import { test } from "node:test";

import {
  originalSessionContext,
  reusableStatement,
  sessionAutocommit,
} from "../src/internal/session-state.ts";

test("compares each reported final session setting with its login value", () => {
  const info = {
    databaseName: "DB",
    roleName: "ROLE",
    schemaName: "SCHEMA",
    warehouseName: "WH",
  };

  const final = {
    finalDatabaseName: "DB",
    finalRoleName: "ROLE",
    finalSchemaName: "SCHEMA",
    finalWarehouseName: "WH",
  };

  assert.ok(originalSessionContext(info, final));
  assert.ok(originalSessionContext(info, {}));

  for (const key of Object.keys(final)) {
    assert.equal(
      originalSessionContext(info, { ...final, [key]: "OTHER" }),
      false
    );
    assert.equal(
      originalSessionContext(info, { ...final, [key]: null }),
      false
    );
  }

  assert.ok(originalSessionContext(undefined, { finalRoleName: "" }));
  assert.ok(
    originalSessionContext({ schemaName: "" }, { finalSchemaName: null })
  );
});

test("reuses only read-only classes, autocommit DML and driver-owned transaction control", () => {
  for (const statementTypeId of [0x10_00, 0x44_00, 0x45_00]) {
    assert.ok(reusableStatement({ statementTypeId }, false, false));
  }

  for (const statementTypeId of [0, 0x43_00, 0x60_00, null]) {
    assert.equal(reusableStatement({ statementTypeId }, true, true), false);
  }

  assert.equal(reusableStatement({}, true, true), false);
  assert.equal(
    reusableStatement({ statementTypeId: 0x50_00 }, false, true),
    false
  );
  assert.ok(reusableStatement({ statementTypeId: 0x50_00 }, true, false));
  assert.equal(
    reusableStatement({ statementTypeId: 0x30_00 }, false, false),
    false
  );
  assert.ok(reusableStatement({ statementTypeId: 0x30_00 }, false, true));
});

test("autocommit requires a confirmed login parameter or an explicit client setting", () => {
  assert.equal(sessionAutocommit(), false);
  assert.ok(sessionAutocommit(undefined, "true"));
  assert.ok(sessionAutocommit([{ name: "AUTOCOMMIT", value: true }], false));
  assert.equal(
    sessionAutocommit([{ name: "AUTOCOMMIT", value: false }], true),
    false
  );
  assert.equal(
    sessionAutocommit([{ name: "AUTOCOMMIT", value: "unexpected" }], true),
    false
  );
});
