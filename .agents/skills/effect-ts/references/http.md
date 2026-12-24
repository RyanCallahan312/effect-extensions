# HTTP Clients and Servers

Contents: [Server](#choose-a-server) · [Client](#choose-a-client) · [Rules](#rules) · [Pitfalls](#do-not)

## Choose a server

- **Bun apps in `apps/*`:** use `HttpRouter` from `effect/http` for direct
  routes or `HttpApi` from `effect/http-api` for schema-defined endpoints,
  typed clients and OpenAPI. Compose routes with `HttpRouter.serve`, provide
  `BunHttpServer.layer({ port })` from `@effect/platform-bun`, and launch
  the server layer at the app entrypoint. (`@effect/platform-bun@4.2.2` defaults
  to `idleTimeout: 0`, disabling the idle timeout. For public servers, set an
  explicit `idleTimeout` or use a proxy that enforces one.)
- **Cloudflare Workers:** build the handler once, then export its `handler`
  as `fetch`. The web adapter is
  `HttpRouter.toWebHandler(HttpRouter.addAll(routes), { disableLogger: true, routerConfig: FindMyWay.strictConfig, middleware })`.
  Use that outer middleware for observation. For response policy, merge a
  global `HttpRouter.middleware` layer with the routes before conversion.
  Reject unsupported methods with 405 and an `Allow` header before dispatch
  (HEAD otherwise falls back to GET). Map `RouteNotFound` to 404. Set
  `Cache-Control: no-store` on both responses.

## Choose a client

- Use `HttpClient` for Effect application and provider boundaries. Construct an
  immutable request, attach headers/auth, execute it, classify its status, then
  decode the body with Schema.
- Use `HttpClientRequest` transforms for reusable base URL, auth, and request
  policy; use a named `Effect.fn` for a provider-specific operation.
- Use `HttpClientResponse.schemaJson` or `schemaNoBody` when their response
  shape matches the boundary. Use `HttpIncomingMessage.schemaBodyJson` when only
  the JSON body should be decoded. Decode unknown bodies exactly once.
- Use `HttpClient.filterStatusOk` or `HttpClientResponse.filterStatusOk` only
  when non-2xx means failure for this operation. Classify provider-specific
  statuses explicitly otherwise.
- Use `HttpClient.retryTransient` only for idempotent requests. Without a retry
  count or schedule, it defaults to `Schedule.forever`. Always pass a bound:
  `HttpClient.retryTransient({ times: 3 })` or a bounded schedule. Honoring
  `Retry-After` may also require a separate delay cap or an overall
  `Effect.timeout` deadline. Retry at the operation level when a typed provider
  error determines whether a retry is safe.
- Forward outbound requests with an explicit header allowlist that includes
  `Accept` set to the provider's expected media type (for example via
  `HttpClientRequest.accept`); never copy inbound headers wholesale. Drop
  `host`, `cookie`, `authorization`, proxy/forwarding and hop-by-hop headers,
  and attach provider credentials separately at the adapter boundary.
- Refresh conflicts uncached: on a `409` or `412`, invalidate or refresh any
  local cache entry (`Cache.invalidate` followed by a load, or `Cache.refresh`). Use the same
  decoder and `Accept` header as the initial request. Bypass intermediary
  caches or require revalidation. Re-evaluate the operation against the new
  version before any retry. Test actual outbound headers and a stale cached
  version; do not cache or replay conflict responses.
- To pace the whole client, import `RateLimiter` from `effect/persistence` and
  capture `const limiter = yield* RateLimiter.RateLimiter` in the client layer.
  Apply `HttpClient.withRateLimiter({ limiter, window, limit, key, times })`.
  Set `times` to a finite non-negative integer to bound automatic `429` retries
  (unlimited by default; `0` disables them). Provide `RateLimiter.layer` and
  its backing store at the runtime boundary.

## Rules

- Keep request construction, auth, execution, status classification, decoding,
  typed-error translation, and retry policy in the adapter boundary. Do not
  hold a database transaction across a network call.
- Preserve transport, HTTP-status, and decode failures until the feature
  boundary deliberately maps them to domain errors.
- Use `Redacted.make` immediately for raw secrets. Keep generated secrets (tokens, keys, signed URLs), database
  credentials/connection strings/sensitive row fields, and credential-file
  contents wrapped in `Redacted` or `Schema.Redacted` from creation, read, or
  decode until the consuming adapter needs the raw value via `Redacted.value`.
  Decode raw payloads into redacted fields with `Schema.RedactedFromValue`, keep
  sensitive error causes as `Schema.Redacted(Schema.Unknown)`, and never log,
  return, or JSON-encode unwrapped values. Use Effect's header and URL redaction
  with project-specific redacted-name patterns, and redact authorization
  headers, cookies, credentials, sensitive query values, and unbounded provider
  bodies from logs and span attributes.
- On loopback require an exact allowed Host (including port) and check any
  Origin against an exact scheme/host/port allowlist before dispatch. Reject
  malformed, `null` or unlisted values. Require Origin on browser upgrades;
  same-origin GETs can omit it, so check fetch metadata on the browser
  [identity route](./ui.md#session-and-time). Reject violations with `403`
  and `Cache-Control: no-store`. Forwarding
  headers are not trust evidence unless installed by trusted proxy middleware.
  CORS does not protect WebSocket upgrades.
- Validate `host`, `origin`, authentication, and authorization before upgrading a
  request to a WebSocket, and reject disallowed upgrades with an HTTP error
  before handover. Keep the upgraded socket and its close handling in the
  request scope so disconnects and cancellation clean up. On Bun, only WebSocket
  upgrades are supported and custom `101` headers through `upgradeWith` fail, so
  complete handshake policy before upgrading. Test missing or wrong origin and
  host, non-upgrade requests, disconnects, and cleanup.
- Give exported adapter operations a hierarchical `Effect.fn` name.

## Do not

- Do not call global `fetch` inside an Effect operation. Use the `HttpClient`
  service so transport failures, cancellation, and test doubles remain typed.
- Do not retry non-idempotent writes without an explicit provider-supported
  idempotency key and classified transient failure policy.
- Do not decode a success schema before deciding whether the response status is
  a success for the operation.
- Do not copy inbound headers wholesale outbound, or treat CORS or forwarding
  headers as `host`/`origin` validation.

Pinned starting points:

- `node_modules/effect/src/Redacted.ts`
- `node_modules/effect/src/http/Headers.ts`
- `node_modules/effect/src/http/HttpClient.ts`
- `node_modules/effect/src/http/HttpClientRequest.ts`
- `node_modules/effect/src/http/HttpClientResponse.ts`
- `node_modules/effect/src/http/HttpClientError.ts`
- `node_modules/effect/src/http/HttpServerRequest.ts`
- `node_modules/@effect/platform-bun/src/BunHttpServer.ts`
