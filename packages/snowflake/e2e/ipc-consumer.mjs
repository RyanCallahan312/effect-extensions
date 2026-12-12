import assert from "node:assert/strict";
import { createRequire } from "node:module";

const requireArrow = createRequire(
  new URL("../../effect-snowflake/package.json", import.meta.url)
);

export const boundIpcSql =
  'SELECT ?::VARCHAR AS "LABEL", TO_BINARY(\'00ff\', \'HEX\') AS "OCTETS", NULL::VARCHAR AS "NIL"';

export const verifyBoundIpc = async (session, signal) => {
  const { tableFromIPC } = requireArrow("apache-arrow");

  const chunks = session.streamArrowIpc(boundIpcSql, ["雪 😀"], { signal });
  let rowCount = 0;
  let queryId;

  for await (const chunk of chunks) {
    assert.ok(chunk.queryId.length > 0);
    queryId ??= chunk.queryId;
    assert.equal(chunk.queryId, queryId);
    assert.deepEqual(
      chunk.columns.map(({ name }) => name),
      ["LABEL", "OCTETS", "NIL"]
    );
    const table = tableFromIPC(chunk.bytes);
    assert.equal(table.numRows, chunk.rowCount);

    for (let row = 0; row < table.numRows; row += 1) {
      assert.equal(table.getChild("LABEL").get(row), "雪 😀");
      assert.deepEqual([...table.getChild("OCTETS").get(row)], [0, 255]);
      assert.equal(table.getChild("NIL").get(row), null);
    }

    rowCount += table.numRows;
  }

  assert.equal(rowCount, 1);
};
