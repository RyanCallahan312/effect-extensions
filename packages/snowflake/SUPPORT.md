# Preview support and troubleshooting

## Runtime matrix

| Component | Version and scope |
| --- | --- |
| Driver | `@rc312/snowflake` 0.1.0 preview. The SQL API handles independent statements. Connector sessions, pools, and interactive transactions are experimental. |
| Effect | Minimum 4.1.7, declared as `^4.1.7`. Packed consumer checks also passed with 4.2.1. Install this peer even if your code only imports Promise APIs. There are no other runtime dependencies or native addons. |
| Node.js | Minimum 22.19.0. The package ships ESM. Packed smoke tests have exercised native `import` and synchronous `require()` under Node 22.19 and 24.11. There is no separate CommonJS build. |
| Bun | Packed Effect and Promise APIs smoke-tested on 1.4.5. |
| Deno | Packed Effect and Promise APIs previously smoke-tested on 2.6.4 using a locally installed npm package and peer. |
| Browsers and web workers | The optional packed harness bundles the Promise API and reads Arrow from a same-origin fixture in Chromium, Firefox, and WebKit windows and dedicated workers. A browser deployment needs its own verified gateway, credential handling, and network policy. Direct warehouse access, including endpoint and storage CORS policies, has yet to be verified. |

The packed check runs local fixtures for API behavior, transport and runtime compatibility. The warehouse suite is opt-in and account-specific. [Verification](./README.md#verification) · [Live verification](./README.md#live-verification-and-benchmarks)

The packed checker locates an installed npm CLI for its offline installation. If npm is installed separately from Node, set `SNOWFLAKE_PACKED_NPM_CLI` to the installed package's `bin/npm-cli.js`. The checker validates the manifest and version and reports which optional runtime and integration lanes were skipped.

## Custom hosts and network policy

Set `host` to a trusted DNS name or a loopback emulator. It changes where requests go while keeping `account` for authentication and JWT identity. In Effect, `layerWithHttpClient` installs an HTTP client for warehouse requests. The connector uses a separate Fetch client for signed storage downloads so warehouse credentials stay isolated. Provide `FetchHttpClient.Fetch` from `effect/http` to the connector layer when storage needs custom routing. In JavaScript, the per-client `fetch` override applies to leases and signed downloads as well as login and SQL requests.

Treat the custom HTTP client as part of the trusted boundary. Preserve abort signals, request headers and body bytes, reject credentialed redirects, and avoid URL rewriting for signed storage requests. The built-in Fetch transport sets credentialed requests to reject redirects and omit ambient cookies. Signed chunk requests use their own destination and headers. Runtime and Snowflake account policy determine which proxy and private endpoint topologies work in deployment.

To restrict a pool to trusted destinations, replace the gateway hostname and storage origin with values for your deployment. Pass separate Fetch implementations if storage uses a different proxy. An unlisted origin receives a local 403 before any network call. The driver skips retries for that storage response. Keep signed URLs out of logs.

```js
import { openPool } from "@rc312/snowflake/session-js";

export function openRestrictedPool(
  config,
  warehouseFetch = fetch,
  storageFetch = fetch
) {
  const host = "gateway.example.test";
  const routes = new Map([
    [`https://${host}`, warehouseFetch],
    ["https://storage.example.test", storageFetch],
  ]);

  return openPool({
    ...config,
    host,
    fetch(input, init) {
      const { origin } = new URL(input instanceof Request ? input.url : input);
      const send = routes.get(origin);
      return send
        ? send(input, init)
        : Promise.resolve(new Response(null, { status: 403 }));
    },
  });
}
```

On Node, the optional `@rc312/snowflake/key-pair-node` entry point loads encrypted RSA PKCS#8 PEM into the existing portable signer. See the [credentials and deployment guide](./SDK-COVERAGE.md#loading-encrypted-pkcs8-on-node) for usage and account prerequisites.

## Troubleshooting checklist

| Symptom | Checks |
| --- | --- |
| Login or first request fails | Check the account identifier and any configured host. Match the token type to the credential. For connector login, supply the Snowflake login name that owns the token or key. Check expiration, token or key rotation, and server-side authentication policy. For automatic key-pair signing, verify that the configured PKCS#8 key matches the public key registered for that user. |
| Warehouse or role errors | Check the selected warehouse and role in your client settings or the Snowflake user's defaults. Verify warehouse usage and the relevant database, schema, and object grants with that same user and role. Set a database and schema explicitly when the SQL uses unqualified object names. |
| A worker fails to shut down | Stop accepting jobs, cancel or drain in-flight work, and dispose the Effect runtime or close the JavaScript client or pool. Close or finish result iterators and await transaction callbacks. Record detached handles or query IDs before shutdown if another worker will retrieve their results. |
| Pool acquisition stalls | Open iterators, long transactions, and unresolved callbacks can hold every connection. Inspect `await pool.stats()`, especially `borrowed` and `waiting`. Use `acquireTimeout` or a caller deadline to bound checkouts and `connectTimeout` for physical login. Call `await pool.ready()` at startup to verify one usable lease. [Pool contracts](./API.md#connector) |
| A query is hard to find | Search Snowflake Query History using the query ID and an interval around the request time. Filter by user, warehouse, or a non-sensitive query tag. Retain the SQL API statement handle, connector query ID, and request ID when available. Search with a role that can view the target query. An independent session can verify committed changes after transaction outcomes are uncertain. |

For an issue report, include the driver, Effect and runtime versions, transport and auth mode, safe error code or SQLSTATE, HTTP status, operation and timestamp, and a minimal query with synthetic values. Include query or request IDs only when your organization allows sharing them. Remove authentication headers, tokens, private keys, cookies, signed storage URLs and headers, production SQL, bind values, account identifiers, and result data. Review error causes and traces for the same fields before attaching them.
