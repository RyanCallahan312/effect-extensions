import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { createClient } from "../src/js.ts";
import { openSession } from "../src/session-js.ts";
import type {
  SnowflakeColumnCodec,
  SnowflakeResultCodecs,
} from "../src/values.ts";

const queryId = "4455d28f-390c-471a-b472-b28da75a4096";
const amount = "-9876543210123456789.0123";

const fixtureBytes = readFileSync(
  new URL("../scripts/fixtures/connector-result.arrow", import.meta.url)
);

const amountColumn = { name: "AMOUNT", precision: 30, scale: 4, type: "fixed" };

const arrowColumns = [
  { name: "ID", precision: 38, scale: 0, type: "fixed" },
  amountColumn,
  { name: "B", type: "boolean" },
  { name: "OCTETS", type: "binary" },
  { name: "TXT", type: "text" },
];

const fixture =
  (useArrow: boolean): typeof globalThis.fetch =>
  (input) => {
    const { pathname } = new URL(input instanceof Request ? input.url : input);

    switch (pathname) {
      case "/api/v2/statements": {
        return Promise.resolve(
          Response.json({
            data: [[amount], [null]],
            resultSetMetaData: { rowType: [amountColumn] },
            statementHandle: queryId,
          })
        );
      }

      case "/session/v1/login-request": {
        return Promise.resolve(
          Response.json({ data: { token: "fixture-token" }, success: true })
        );
      }

      case "/session": {
        return Promise.resolve(Response.json({ success: true }));
      }

      default: {
        assert.equal(pathname, "/queries/v1/query-request");

        const data = useArrow
          ? {
              queryId,
              queryResultFormat: "arrow",
              rowsetBase64: fixtureBytes.toString("base64"),
              rowtype: arrowColumns,
              total: 1,
            }
          : {
              queryId,
              queryResultFormat: "json",
              rowset: [[amount], [null]],
              rowtype: [amountColumn],
              total: 2,
            };

        return Promise.resolve(Response.json({ data, success: true }));
      }
    }
  };

const codecs: SnowflakeResultCodecs = (column) => {
  if (column.name === "AMOUNT") {
    assert.equal(column.scale, 4);
    assert.ok(Object.isFrozen(column));

    return (value) => {
      assert.equal(value, amount);

      return { decimal: amount };
    };
  }
};

const options = {
  account: "fixture",
  resultCodecs: codecs,
  token: "fixture-token",
  transformResultNames: (name: string) => name.toLowerCase(),
};

const collect = async <A>(source: AsyncIterable<A>) => {
  const rows: A[] = [];

  for await (const row of source) {
    rows.push(row);
  }

  return rows;
};

test("SQL API named and positional streams share column codecs and keep raw cells", async (context) => {
  const client = createClient({ ...options, fetch: fixture(false) });
  context.after(client.close);

  assert.deepEqual(await collect(client.stream("SELECT AMOUNT")), [
    { amount: { decimal: amount } },
    { amount: null },
  ]);
  assert.deepEqual(await collect(client.streamValues("SELECT AMOUNT")), [
    [{ decimal: amount }],
    [null],
  ]);

  const [batch] = await collect(client.streamRawBatches("SELECT AMOUNT"));

  assert.deepEqual(batch?.rows, [[amount], [null]]);
});

for (const format of ["json", "arrow"] as const) {
  test(`connector ${format} row codecs match named and positional streams and keep exact batch values`, async (context) => {
    const session = await openSession({
      ...options,
      fetch: fixture(format === "arrow"),
      username: "fixture",
    });

    context.after(session.close);

    const named = await collect(session.stream("SELECT fixture"));

    const positional = await collect(session.streamValues("SELECT fixture"));

    const index = format === "arrow" ? 1 : 0;

    assert.deepEqual(named[0]?.amount, { decimal: amount });
    assert.deepEqual(positional[0]?.[index], named[0]?.amount);
    assert.equal(named.length, format === "arrow" ? 1 : 2);

    if (format === "json") {
      assert.equal(named[1]?.amount, null);
      assert.equal(positional[1]?.[index], null);
    }

    const envelope = await session.execute("SELECT fixture");
    assert.equal(envelope.batches[0]?.get(0, index), amount);
  });
}

test("codec failures carry indexes and omit application error text", async (context) => {
  const session = await openSession({
    ...options,
    fetch: fixture(true),
    resultCodecs: ({ name }) =>
      name === "AMOUNT"
        ? () => {
            throw new Error("private transform data");
          }
        : undefined,
    username: "fixture",
  });

  context.after(session.close);

  await assert.rejects(
    session.queryValues("SELECT fixture"),
    (error: Error) => {
      assert.deepEqual(getSnowflakeDiagnostics(error), {
        batchIndex: 0,
        chunkIndex: 0,
        columnIndex: 1,
        decodeSource: "codec",
        kind: "protocol",
        operation: "decode",
        outcome: "failed",
        queryId,
        rowIndex: 0,
      });
      assert.doesNotMatch(JSON.stringify(error), /private/u);

      return true;
    }
  );
});

test("Arrow codec errors identify their external chunk and record batch", async (context) => {
  let decoded = 0;

  const session = await openSession({
    ...options,
    fetch: (input) => {
      const url = new URL(input instanceof Request ? input.url : input);

      switch (url.pathname) {
        case "/session/v1/login-request": {
          return Promise.resolve(
            Response.json({ data: { token: "fixture" }, success: true })
          );
        }

        case "/session": {
          return Promise.resolve(Response.json({ success: true }));
        }

        case "/arrow": {
          return Promise.resolve(new Response(new Uint8Array(fixtureBytes)));
        }

        default: {
          assert.equal(url.pathname, "/queries/v1/query-request");

          return Promise.resolve(
            Response.json({
              data: {
                chunks: [
                  { rowCount: 1, url: "https://storage.example.test/arrow" },
                ],
                queryId,
                queryResultFormat: "arrow",
                rowsetBase64: fixtureBytes.toString("base64"),
                rowtype: arrowColumns,
                total: 2,
              },
              success: true,
            })
          );
        }
      }
    },
    resultCodecs: ({ name }) =>
      name === "AMOUNT"
        ? (value) => {
            decoded += 1;
            assert.equal(decoded, 1, "private codec fixture text");

            return value;
          }
        : undefined,
    username: "fixture",
  });

  context.after(session.close);

  const reader = session.streamValues("SELECT fixture")[Symbol.asyncIterator]();
  const first = await reader.next();
  assert.equal(first.done, false);
  await assert.rejects(reader.next(), (error: Error) => {
    assert.deepEqual(getSnowflakeDiagnostics(error), {
      batchIndex: 0,
      chunkIndex: 1,
      columnIndex: 1,
      decodeSource: "codec",
      kind: "protocol",
      operation: "decode",
      outcome: "failed",
      queryId,
      rowIndex: 0,
    });
    assert.doesNotMatch(JSON.stringify(error), /private/u);

    return true;
  });
});

type InvalidCodecValue =
  | Date
  | Set<string>
  | RegExp
  | Error
  | Int16Array
  | Promise<never>
  | { readonly then: () => void };

const untypedCodec = (produce: () => InvalidCodecValue): SnowflakeColumnCodec =>
  // @ts-expect-error Exercise a JavaScript caller outside the typed codec contract.
  produce;

for (const format of ["sql-api", "arrow"] as const) {
  test(`${format} rejects unsupported and async codec outputs with decode diagnostics`, async (context) => {
    let thenCalls = 0;

    const invalidValues = [
      () => new Date(0),
      () => Object.assign(new Date(0), { [Symbol.toStringTag]: "Object" }),
      () => new Set<string>(),
      () => /value/u,
      () => new Error("private"),
      () => new Int16Array(1),
      () => Promise.reject(new Error("private rejection")),
      () => ({
        // oxlint-disable-next-line unicorn/no-thenable -- Deliberately invalid codec output.
        then() {
          thenCalls += 1;
        },
      }),
    ] as const;

    let produce: () => InvalidCodecValue = invalidValues[0];

    const config = {
      ...options,
      fetch: fixture(format === "arrow"),
      resultCodecs: ({ name }: { readonly name: string }) =>
        name === "AMOUNT" ? untypedCodec(() => produce()) : undefined,
    };

    const client =
      format === "arrow"
        ? await openSession({ ...config, username: "fixture" })
        : createClient(config);

    context.after(client.close);

    for (const next of invalidValues) {
      produce = next;

      // oxlint-disable-next-line eslint/no-await-in-loop -- Keep the selected codec output in place until its query finishes.
      await assert.rejects(
        client.queryValues("SELECT fixture"),
        (error: Error) => {
          const detail = getSnowflakeDiagnostics(error);
          assert.equal(detail?.operation, "decode");
          assert.equal(detail.rowIndex, 0);
          assert.equal(detail.columnIndex, format === "arrow" ? 1 : 0);
          assert.doesNotMatch(JSON.stringify(error), /private/u);

          return true;
        }
      );
    }

    assert.equal(thenCalls, 0);
  });
}
