# Snowflake integration recipes

These examples use the JavaScript Promise API. Open connections on an app server, job worker, or command-line host with Snowflake credentials. See [API contracts](./API.md) and the [support matrix](./SUPPORT.md) for connection settings and runtime verification.

## Export Arrow to an IPC reader

Use `streamArrowIpc` when the destination already reads Arrow IPC. Each item contains the bytes of one independent IPC stream, a row count, original column metadata, and the query ID. Install `apache-arrow` in the consuming application for this example.

```js
import { openSession } from "@rc312/snowflake/session-js";
import { tableFromIPC } from "apache-arrow";

export async function exportArrow(config, label, writeBatch, signal) {
  const session = await openSession(config, { signal });

  try {
    const chunks = session.streamArrowIpc(
      "SELECT ?::VARCHAR AS \"LABEL\", TO_BINARY('00ff', 'HEX') AS \"OCTETS\"",
      [label],
      { signal }
    );

    for await (const chunk of chunks) {
      const table = tableFromIPC(chunk.bytes);
      if (table.numRows !== chunk.rowCount) {
        throw new Error("Arrow reader row count differs from the manifest");
      }
      for (const batch of table.batches) {
        await writeBatch(batch, chunk.columns, signal);
      }
    }
  } finally {
    await session.close();
  }
}
```

Awaiting the destination writes keeps its backpressure connected to the iterator. To export bytes without decoding, write each `chunk.bytes` to a separate IPC stream file. A single output file requires an IPC writer that creates its own schema and writes record batches. Raw IPC exposes physical Arrow types and metadata, so choose a reader that supports the types and layouts in the projection. The emulator tests the Apache Arrow JS reader with a bound Unicode string, binary bytes, and a SQL NULL. [Repository verification guide](./README.md#verification)

## Stream exact values as HTTP NDJSON

Mount [the order export handler](./examples/order-export.mjs) on a server with a Fetch-style `Request` and `Response` adapter. It binds the authenticated tenant and optional `after` order ID into a fixed query. The example expects `ORDERS` to have `TENANT_ID`, a positive integer `ID` ordered uniquely per tenant, a scaled `AMOUNT`, and a binary `RECEIPT`.

```js
import { openPool } from "@rc312/snowflake/session-js";

import { createOrderExport } from "./order-export.mjs";

export async function startOrderGateway(config, authenticateTenant) {
  const pool = await openPool(config, {
    maxConnections: 4,
    maxWaiting: 16,
    acquireTimeout: "5 seconds",
  });

  return {
    fetch: createOrderExport(pool, authenticateTenant),
    close: pool.close,
  };
}
```

The application supplies `authenticateTenant(request)`. It resolves to a trusted tenant ID from verified app credentials, or `undefined` for an unauthenticated request. Apply authorization for the export operation and tenant before returning the ID. Pass the platform's request abort signal through and cancel the response body on disconnect where the adapter requires it. Register `close` with application shutdown so pending readers can release their connections.

The handler pulls a row when the response consumer asks for one. A connector chunk may contain many rows, so backpressure bounds pending response rows separately from the driver's chunk memory. Failing or abandoning the response releases the iterator. A failure after the HTTP response starts rejects the body stream with a generic message. Consumers should mark an export complete only after they read the body to EOF.

Each line is one JSON object. Decimal and integer values cross HTTP as strings, receipt bytes use lowercase hexadecimal, and SQL NULL remains JSON `null`.

```json
{
  "amount": "100000000000000000.0001",
  "id": "9007199254740993",
  "receiptHex": "00ff"
}
```

Parse `id` with `BigInt` if you need integer arithmetic. Preserve `amount` as text or use an exact decimal library. Treat receipt hex as bytes, with the empty string representing a zero-length receipt. The repository test suite verifies these values with the pooled client and checks pull-driven downloads, disconnects, and pool slot reuse. [Repository verification guide](./README.md#verification)

```sh
bun run --cwd packages/snowflake build
node --test packages/snowflake/test/order-export.test.mjs
```

## Hand off a background query

For new stateless work, use the SQL API's `submitStatement`, store its statement handle and original request ID, and have another worker use `getResultValues` or `streamResultValues`. Result reads wait for completion. `cancelStatement` requests cancellation for the stored handle. See [submission recovery](./README.md#recovering-a-submission) for the request ID and retry contract.

When an existing workflow uses connector sessions, persist the connector query ID and use the connector's explicit status API. In this example the application has already authorized the report and reserved an application job ID. `saveQueryId` stores the association with the job, tenant, and submitting identity.

```js
import { openSession } from "@rc312/snowflake/session-js";

export async function submitReport(config, tenantId, saveQueryId, signal) {
  const session = await openSession(config, { signal });

  try {
    const queryId = await session.submitAsync(
      "SELECT COUNT(*) AS ORDERS FROM ORDERS WHERE TENANT_ID = ?",
      [tenantId],
      { signal }
    );
    try {
      await saveQueryId(queryId);
    } catch {
      // Preserve the receipt without exposing the storage error or tenant data.
      throw Object.assign(new Error("Could not save the submitted query ID"), {
        queryId,
      });
    }
    return queryId;
  } finally {
    await session.close();
  }
}

// If saving fails, retry storage with error.queryId. Do not resubmit the report.
export async function checkReport(
  config,
  queryId,
  { cancel = false, signal } = {}
) {
  const session = await openSession(config, { signal });

  try {
    if (cancel) {
      await session.cancelQuery(queryId, { signal });
    }

    const status = await session.getQueryStatus(queryId, { signal });
    if (cancel || status !== "SUCCESS") {
      return { status };
    }

    return {
      status,
      result: await session.getResultsFromQueryId(queryId, { signal }),
    };
  } finally {
    await session.close();
  }
}
```

Have the application resolve the query ID from its authorized job record. Use the submitting session when available, or credentials that Snowflake permits to inspect, retrieve, or cancel that job. Status is a snapshot. Schedule later checks for a running job and keep the server status for failed or unknown states. Cancellation acknowledgement can race completion, so read status again to confirm the outcome. If submission acknowledgement or the application save fails, reconcile the existing job before attempting another submission. Query IDs and SQL API statement handles are separate identifiers.

The repository fixtures exercise an acknowledged detached job from running to retrievable. They also check cancellation acknowledgement, races, and detached-session lifetime. Warehouse authorization and result retention depend on the deployment. [Account-free end-to-end checks](./README.md#account-free-end-to-end-tests)

## Call the gateway from a browser or worker

Serve the browser app, its dedicated worker, and the export route from the same origin. The browser uses its app authentication. The gateway supplies Snowflake credentials and accepts only the typed app operation. It sends neither Snowflake session tokens nor signed storage URLs to the browser.

```js
export async function openOrders(after, signal) {
  const url = new URL("/api/orders.ndjson", globalThis.location.origin);
  if (after !== undefined) {
    url.searchParams.set("after", after);
  }

  const response = await fetch(url, { credentials: "same-origin", signal });
  if (!response.ok || response.body === null) {
    throw new Error(`Order export failed (${response.status})`);
  }
  return response.body.pipeThrough(new TextDecoderStream());
}
```

Buffer any partial final line between text chunks when parsing NDJSON. Use an `AbortController` for navigation or a worker stop action and pass its signal to `openOrders`. A worker can fetch the same route and message the UI with app records.

The packed browser harness exercises the bundled Promise client in windows and dedicated workers against a controlled same-origin fixture using synthetic credentials. The application gateway above keeps Snowflake sign-in, query submission, and storage retrieval server-side. Direct Snowflake and storage CORS, cross-origin gateway configurations, and live warehouse access require separate verification. [Browser support](./SUPPORT.md#runtime-matrix) · [Repository verification guide](./README.md#verification)
