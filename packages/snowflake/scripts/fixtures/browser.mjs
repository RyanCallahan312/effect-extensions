import { openSession, readArrowColumn } from "@rc312/snowflake/session-js";

import { dictionaryRowsForComparison, dictionarySql } from "./dictionary.mjs";
import { inspectStructuredRows, structuredSql } from "./structured.mjs";

export const queryColumns = async (binaryMode) => {
  const fetch = globalThis.fetch.bind(globalThis);
  const upstream = "https://browser-fixture.snowflakecomputing.com";
  globalThis.fetch = (input, init) => {
    const url = new URL(input);

    if (url.origin !== upstream) {
      throw new Error("Unexpected Snowflake fixture origin");
    }

    return fetch(new URL(url.pathname + url.search, location.origin), init);
  };

  try {
    const session = await openSession({
      account: "browser-fixture",
      binaryMode,
      connectTimeout: "5 seconds",
      token: "browser-fixture-token",
      username: "fixture",
    });

    const sql = "SELECT * FROM browser_fixture WHERE ID = ?";
    const binds = [9_007_199_254_740_993n];
    const batches = [];
    let description;
    let dictionaryBatches;
    let structuredRows;
    let inserted;
    let queryStatus;
    let retrieved;

    try {
      description = await session.describe(
        "SELECT ARRAY_CONSTRUCT(ID)::ARRAY(NUMBER(38,0)) AS IDS FROM browser_fixture WHERE ID = ?",
        binds,
        {
          queryTag: `browser-${binaryMode}-describe`,
        }
      );

      for await (const batch of session.streamArrowBatches(sql, binds, {
        queryTag: `browser-${binaryMode}`,
      })) {
        batches.push(batch);
      }

      const submitted = await session.submitAsync(sql, binds, {
        queryTag: "browser-async",
        signal: AbortSignal.timeout(5000),
      });

      queryStatus = await session.getQueryStatus(submitted, {
        signal: AbortSignal.timeout(5000),
      });
      retrieved = await session.getResultsFromQueryId(submitted, {
        signal: AbortSignal.timeout(5000),
      });

      const pages = await Array.fromAsync(
        session.streamValueBatches(structuredSql, [], {
          queryTag: "browser-batches",
        })
      );

      structuredRows = inspectStructuredRows(pages.flat());

      dictionaryBatches = await Array.fromAsync(
        session.streamArrowBatches(dictionarySql)
      );

      const [ack] = await session.insertRows(
        {
          columns: ["ID", "B"],
          rows: [
            [null, Uint8Array.of(0, 255)],
            [9_007_199_254_740_993n, null],
          ],
          table: ["ORDERS"],
        },
        { bindingMode: "array", queryTag: "browser-insert" }
      );

      inserted = ack["number of rows inserted"];
    } finally {
      await session.close();
    }

    if (batches.length !== 1) {
      throw new Error("Expected one browser fixture batch");
    }

    const [batch] = batches;
    const [id] = readArrowColumn(batch, 0);
    const [amount] = readArrowColumn(batch, 1);
    const [bytes] = readArrowColumn(batch, 3);
    const [again] = readArrowColumn(batch, 3);
    const [stored] = retrieved.batches;

    const storedValues = retrieved.names.map((_, column) => {
      const value = stored.get(0, column);

      return value instanceof Uint8Array ? [...value] : value;
    });

    const dictionaryRows = dictionaryBatches.flatMap((page) =>
      Array.from({ length: page.numRows }, (_, row) =>
        page.names.map((_name, column) => page.get(row, column))
      )
    );

    return {
      amount,
      bytes: [...bytes],
      description,
      descriptionFrozen:
        Object.isFrozen(description.columns) &&
        description.columns.every((column) => Object.isFrozen(column)) &&
        Object.isFrozen(description.columns[0].fields) &&
        Object.isFrozen(description.columns[0].fields[0]),
      dictionaryRows: dictionaryRowsForComparison(dictionaryRows),
      hasNodeBuffer: "Buffer" in globalThis,
      id,
      inserted,
      queryStatus,
      retrieved: {
        format: retrieved.format,
        names: retrieved.names,
        numRows: retrieved.numRows,
        queryId: retrieved.queryId,
        values: storedValues,
      },
      shared: bytes.buffer === again.buffer,
      structuredRows,
    };
  } finally {
    globalThis.fetch = fetch;
  }
};

if (
  typeof WorkerGlobalScope !== "undefined" &&
  self instanceof WorkerGlobalScope
) {
  self.addEventListener(
    "message",
    async () => {
      try {
        self.postMessage({ result: await queryColumns("view") }, []);
      } catch (error) {
        self.postMessage({ error: String(error) }, []);
      }
    },
    { once: true }
  );
}
