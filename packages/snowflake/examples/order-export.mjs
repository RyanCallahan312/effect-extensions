import { Buffer } from "node:buffer";

import { Predicate } from "effect";

const ordersSql = `SELECT ID, AMOUNT, RECEIPT
FROM ORDERS
WHERE TENANT_ID = ? AND ID > ?
ORDER BY ID`;

const decimalId = /^(?:0|[1-9][0-9]{0,37})$/u;
const encoder = new TextEncoder();

/** @param {import("@rc312/snowflake/values").SnowflakeValueRow} row Selected order fields in query order. */
const encodeOrder = ([id, amount, receipt]) => {
  if (
    !Predicate.isBigInt(id) ||
    (amount !== null && !Predicate.isString(amount)) ||
    (receipt !== null && !(receipt instanceof Uint8Array))
  ) {
    throw new Error("Unexpected order export row");
  }

  return encoder.encode(
    `${JSON.stringify({
      amount,
      id: id.toString(),
      receiptHex:
        receipt === null ? null : Buffer.from(receipt).toString("hex"),
    })}\n`
  );
};

/**
 * @param {Pick<Awaited<ReturnType<typeof import("@rc312/snowflake/session-js").openPool>>, "streamValues">} pool Server-owned Snowflake pool.
 * @returns {(request: Request) => Promise<Response>} A handler for the tenant-scoped export.
 * @param {(request: Request) => Promise<string | undefined>} authenticate Return the trusted tenant ID for the authenticated caller.
 */
export const createOrderExport = (pool, authenticate) => async (request) => {
  const url = new URL(request.url);

  if (url.pathname !== "/api/orders.ndjson") {
    return new Response(null, { status: 404 });
  }

  if (request.method !== "GET") {
    return new Response(null, { headers: { allow: "GET" }, status: 405 });
  }

  const tenantId = await authenticate(request);

  if (tenantId === undefined) {
    return new Response(null, { status: 401 });
  }

  const cursors = url.searchParams.getAll("after");
  const after = cursors[0] ?? "0";

  if (
    cursors.length > 1 ||
    [...url.searchParams.keys()].some((key) => key !== "after") ||
    !decimalId.test(after)
  ) {
    return new Response(null, { status: 400 });
  }

  request.signal.throwIfAborted();
  const disconnect = new AbortController();
  const signal = AbortSignal.any([request.signal, disconnect.signal]);

  const stream = pool.streamValues(ordersSql, [tenantId, BigInt(after)], {
    signal,
  });

  const rows = stream[Symbol.asyncIterator]();

  /** @param {unknown} [reason] The cause of client cancellation. */
  const stop = async (reason) => {
    disconnect.abort(reason);
    await rows.return?.();
  };

  const body = new ReadableStream(
    {
      cancel: stop,
      async pull(controller) {
        try {
          const next = await rows.next();

          if (next.done) {
            controller.close();
          } else {
            controller.enqueue(encodeOrder(next.value));
          }
        } catch {
          try {
            await stop();
          } finally {
            controller.error(new Error("Order export terminated"));
          }
        }
      },
    },
    { highWaterMark: 0 }
  );

  return new Response(body, {
    headers: {
      "cache-control": "no-store",
      "content-type": "application/x-ndjson; charset=utf-8",
    },
  });
};
