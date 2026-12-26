# @rc312/effect-aws-imds

An Effect-native client for the AWS EC2 Instance Metadata Service (**IMDSv2**). It has no runtime dependencies beyond its `effect` peer.

## Installation & Compatibility

```sh
bun add @rc312/effect-aws-imds 'effect@^4.0.4'
```

Use `effect@^4.0.4` with Node.js 22.19 or newer, or Bun. The package is ESM-only. Effect 4.0.4 is the first supported release with the `Retry-After` behavior used by the HTTP transport.

## Quick Start

```ts
import * as AwsImds from "@rc312/effect-aws-imds";
import { Effect, Option } from "effect";

const program = Effect.gen(function* () {
  // Decoded against IdentityDocument and memoized after the first success.
  const document = yield* AwsImds.identityDocument;

  // Uncached metadata read; map 404 to Option.none() while keeping other errors.
  const spotAction = yield* AwsImds.get(
    "/latest/meta-data/spot/instance-action"
  ).pipe(AwsImds.optional, Effect.map(Option.getOrNull));

  return {
    accountId: document.accountId,
    instanceId: document.instanceId,
    region: document.region,
    spotAction,
  };
});

Effect.runPromise(program.pipe(Effect.provide(AwsImds.layerFetch)));
```

`AwsImds.layerFetch` uses the platform `fetch` via `FetchHttpClient.layer`. Use `AwsImds.layer` instead when supplying your own `HttpClient` (such as a platform-specific client or a test double).

Build one IMDS layer into your application runtime (for example a single `ManagedRuntime` or root layer) so the whole program shares one session-token cache and one identity-document cache. Separate `Effect.provide` calls create separate caches.

## Credential-Free Local & Test Quickstart

You do not need an EC2 instance, AWS credentials, or access to `169.254.169.254` to develop or test against this package.

### 1. Unit tests with no network

Code that only reads `AwsImds.identityDocument` can stub `InstanceIdentity` directly with `Layer.succeed`:

```ts
import * as AwsImds from "@rc312/effect-aws-imds";
import { Effect, Layer, Schema } from "effect";

const mockDocument = Schema.decodeUnknownSync(AwsImds.IdentityDocument)({
  accountId: "123456789012",
  architecture: "arm64",
  availabilityZone: "us-east-1a",
  imageId: "ami-0123456789abcdef0",
  instanceId: "i-0abc123def4567890",
  instanceType: "m7g.large",
  pendingTime: "2026-10-01T08:30:00Z",
  privateIp: "10.0.0.12",
  region: "us-east-1",
  version: "2017-09-30",
});

const TestIdentity = Layer.succeed(
  AwsImds.InstanceIdentity,
  AwsImds.InstanceIdentity.of({
    document: Effect.succeed(mockDocument),
    invalidate: Effect.void,
  })
);

const region = Effect.runSync(
  AwsImds.identityDocument.pipe(
    Effect.map((doc) => doc.region),
    Effect.provide(TestIdentity)
  )
);
```

To exercise `AwsImds.get`, `AwsImds.getSchema`, token refreshes, or retries without touching the network, provide an in-memory `HttpClient` to `AwsImds.layer` (see [`test/fixtures.ts`](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/effect-aws-imds/test/fixtures.ts) for a full pattern).

### 2. Local loopback mock server

This repository includes a strict, credential-free loopback IMDSv2 mock and runnable CLI in [`examples/instance-info`](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/effect-aws-imds/examples/instance-info/README.md). On a fresh checkout, build the workspace packages first so both the package and example `dist/` entrypoints exist:

```sh
bun install --frozen-lockfile
bun run build
```

Then run the mock and CLI in two terminals:

```sh
# Terminal 1: start the local mock on 127.0.0.1:1338
MOCK_IMDS_SCENARIO=healthy bun run --cwd packages/effect-aws-imds/examples/instance-info mock

# Terminal 2: run the example CLI against the mock
AWS_EC2_METADATA_SERVICE_ENDPOINT=http://127.0.0.1:1338 \
  bun run --cwd packages/effect-aws-imds/examples/instance-info start
```

## Public API

### Reading & Cache Control

| Export | Description |
| --- | --- |
| `get(path)` | Reads raw text at a metadata path such as `/latest/meta-data/instance-id`. Uncached. |
| `getSchema(path, codec)` | Reads `path` and decodes its text with `codec` (for example `Schema.fromJsonString(MySchema)`). Decode failures become `AwsImdsMetadataError` for `path` with no `status`. |
| `optional` | Combinator that maps a `404` `AwsImdsMetadataError` to `Option.none()` and successes to `Option.some`, preserving every other failure (including `AwsImdsTokenError`). |
| `identityDocument` | Effect returning the decoded, memoized `IdentityDocument` from `InstanceIdentity`. |
| `clearCache` | Discards both the cached session token and the cached identity document. |

### Layers & Services

| Export | Role | `layer` requires |
| --- | --- | --- |
| `layer` | Composes `AwsImdsToken.layer`, `AwsImds.layer`, and `InstanceIdentity.layer` with `Layer.provideMerge` so all three services are exposed. | `HttpClient` |
| `layerFetch` | `layer` backed by `FetchHttpClient.layer`. | — |
| `AwsImdsConfig` | `Context.Reference<AwsImdsSettings>` with defaults; provides `.layer(options)` and `.layerConfig(config)`. | — |
| `AwsImdsToken` | Service exposing `get`, `invalidate(rejected)`, and `clear` for IMDSv2 session tokens. | `HttpClient` |
| `AwsImds` | Service exposing `get(path)` for uncached authenticated metadata reads. | `HttpClient`, `AwsImdsToken` |
| `InstanceIdentity` | Service exposing `document` (memoized) and `invalidate`. | `AwsImds` |

### Configuration, Transport, Schema & Errors

| Export | Description |
| --- | --- |
| `retryPolicy(times)` | Jittered exponential backoff starting at `50 ms`, bounded to `times` retries (`Schedule.upTo({ times })`). |
| `imdsTransport(settings)` | `HttpClient` combinator applying `endpoint`, per-attempt timeout (including body download), `filterStatusOk`, scoped response release, and transient retries on `retrySchedule`. |
| `withSessionToken(token)` | `HttpClient` combinator attaching `x-aws-ec2-metadata-token`, redacting it in spans, and refreshing once on `401`. Apply after `imdsTransport`. |
| `IdentityDocument` | Schema (and decoded type) for `/latest/dynamic/instance-identity/document`. Unknown keys are ignored; optional nullable fields default to `null`; `pendingTime` decodes to `Date`. |
| `AwsImdsTokenError` | `Schema.TaggedError` (`_tag: "AwsImdsTokenError"`) with `message` and optional `status` (set on non-2xx responses). |
| `AwsImdsMetadataError` | `Schema.TaggedError` (`_tag: "AwsImdsMetadataError"`) with `path`, `message`, and optional `status` (set on non-2xx responses). |
| `AwsImdsError` _(type)_ | Union `AwsImdsMetadataError \| AwsImdsTokenError`. |
| `AwsImdsOptions`, `AwsImdsSettings` _(types)_ | Partial input options and resolved settings shapes for `AwsImdsConfig`. |

## Configuration

Provide `AwsImdsConfig` **into** the IMDS layer with `Layer.provide`. Merging a config layer beside `AwsImds.layerFetch` or `AwsImds.layer` does not affect how those layers are built, so they would silently keep the defaults.

```ts
import * as AwsImds from "@rc312/effect-aws-imds";
import { Config, Duration, Layer } from "effect";

const ImdsLive = AwsImds.layerFetch.pipe(
  Layer.provide(
    AwsImds.AwsImdsConfig.layerConfig({
      attemptTimeout: Config.Duration("IMDS_ATTEMPT_TIMEOUT").pipe(
        Config.withDefault(Duration.seconds(1))
      ),
      endpoint: Config.String("AWS_EC2_METADATA_SERVICE_ENDPOINT").pipe(
        Config.withDefault("http://169.254.169.254")
      ),
      retrySchedule: Config.Int("IMDS_RETRIES").pipe(
        Config.withDefault(2),
        Config.map(AwsImds.retryPolicy)
      ),
    })
  )
);
```

`AwsImdsConfig.layer(options)` accepts the same fields as plain values (omitted fields keep their defaults).

| Setting | Default | Notes |
| --- | --- | --- |
| `endpoint` | `http://169.254.169.254` | Use `http://[fd00:ec2::254]` on IPv6-only instances, or `http://127.0.0.1:<port>` for a local mock. |
| `tokenTtl` | `6 hours` | Rounded down to whole seconds and clamped to `1 second` through `6 hours` (`21600` s). |
| `attemptTimeout` | `1 second` | Applies to each individual HTTP attempt, including downloading its response text body. Token fetches run outside a metadata read's timeout. |
| `retrySchedule` | `retryPolicy(2)` | Must be a bounded `Schedule` (e.g. `Schedule.upTo` or `Schedule.recurs`). It is the only retry bound; an unbounded schedule retries forever when IMDS is unreachable. |

## Composition & Customizing Layers

Each service exposes its own `.layer` static, so you can replace a single concern without rewriting the rest. For example, supplying a fixed session token issued elsewhere:

```ts
import * as AwsImds from "@rc312/effect-aws-imds";
import { Effect, Layer, Redacted } from "effect";

const StaticToken = Layer.succeed(
  AwsImds.AwsImdsToken,
  AwsImds.AwsImdsToken.of({
    clear: Effect.void,
    get: Effect.succeed(Redacted.make("token-issued-elsewhere")),
    invalidate: () => Effect.void,
  })
);

const Reads = AwsImds.AwsImds.layer.pipe(Layer.provide(StaticToken));
```

### Customizing the HTTP pipeline

`imdsTransport(settings)` and `withSessionToken(token)` can be composed directly onto any `HttpClient`. Always apply `withSessionToken` **after** `imdsTransport` so the transport timeout and retries cover each metadata request while token acquisition runs outside that request's deadline:

```ts
import * as AwsImds from "@rc312/effect-aws-imds";
import { Effect } from "effect";
import { HttpClient, HttpClientRequest } from "effect/http";

const tracedImdsClient = (traceId: string) =>
  Effect.gen(function* () {
    const settings = yield* AwsImds.AwsImdsConfig;
    const token = yield* AwsImds.AwsImdsToken;

    return (yield* HttpClient.HttpClient).pipe(
      AwsImds.imdsTransport(settings),
      HttpClient.mapRequest(HttpClientRequest.setHeader("x-trace", traceId)),
      AwsImds.withSessionToken(token)
    );
  });
```

## IMDSv2 Behavior

### Session Tokens & Caching

- **IMDSv2 only:** Tokens are requested via `PUT /latest/api/token` with `x-aws-ec2-metadata-token-ttl-seconds`.
- **Proactive refresh:** Cached tokens expire after `max(ttl - 30s, ttl / 2)` (30 seconds before expiry, or halfway through a short-lived token).
- **Single-flight deduplication:** Concurrent callers share one in-flight token `PUT` or identity-document `GET`.
- **Targeted `401` refresh:** On a `401`, `withSessionToken` calls `AwsImdsToken.invalidate(rejected)` and retries the request once. `invalidate` only evicts the cached token if it still matches `rejected`, so concurrent `401`s trigger a single refresh and a delayed `401` cannot evict a newer token.
- **Success-only caching:** Only successful token fetches and identity-document decodes are cached; failures are never cached and are retried on the next call. `AwsImds.get` and `AwsImds.getSchema` are never cached.
- **Manual invalidation:** Use `AwsImds.clearCache` to discard both caches, or `AwsImdsToken.clear` / `InstanceIdentity.invalidate` individually.

### Retries & Timeouts

- **Per-attempt deadline:** `attemptTimeout` covers both receiving headers and reading the full response text body. A stalled body after `200` headers times out and is retried within the same retry budget.
- **Transient retries:** `retrySchedule` retries timeouts, transport errors, interrupted response bodies, and statuses `408`, `429`, `500`, `502`, `503`, and `504`. Delays honor `Retry-After` headers when present.
- **Immediate failures:** Permanent statuses (`400`, `403`, `404`, `405`, etc.) and schema decoding failures are not retried.
- **Resource cleanup:** Unread error response bodies are released via `Effect.scoped` before retrying or returning a terminal error.

### Errors & Running Outside EC2

- Both `AwsImdsTokenError` and `AwsImdsMetadataError` are `Schema.TaggedError` classes and can be handled with `Effect.catchTag` / `Effect.catchTags`.
- `status` identifies a non-2xx response. A token or metadata download that fails after successful headers omits `status`, as do timeouts, transport errors, and schema decode failures.
- Outside EC2 (local dev, CI, or a container beyond the IMDS hop limit), operations fail with a typed error rather than returning `undefined`. Wrap with `Effect.option` when metadata is optional outside EC2, or `AwsImds.optional` for `404` paths on EC2.
- With default settings (`attemptTimeout: 1 second`, `retryPolicy(2)`), a hanging endpoint fails after ~3.2 seconds (3 attempts plus backoff), while a refused connection fails in a fraction of a second. Lower `attemptTimeout` or use `AwsImds.retryPolicy(0)` to fail faster.

### Cancellation & Interruption

- **Shared in-flight requests:** If multiple fibers await the same in-flight `AwsImdsToken.get` or `InstanceIdentity.document` request, interrupting one fiber does not cancel the HTTP request for the others. The underlying request is aborted (via `AbortSignal`) only when the last waiting fiber is interrupted.
- **Single-caller requests:** Interrupting an `AwsImds.get` / `AwsImds.getSchema` fiber (or shutting down a CLI on `SIGINT`/`SIGTERM`) aborts the in-flight HTTP request cleanly.

### Token Redaction & Observability

- Session tokens are stored as `Redacted<string>` (labeled `x-aws-ec2-metadata-token`), preventing accidental logging or JSON serialization.
- `x-aws-ec2-metadata-token` is added to `Headers.CurrentRedactedNames` on metadata requests, so tracing spans that capture request headers record `<redacted>`.
- `AwsImdsTokenError` and `AwsImdsMetadataError` keep only `message`, `path` (metadata errors), and optional `status`—never the underlying HTTP request or headers.
- Named spans are emitted for `AwsImdsToken.fetch`, `AwsImds.get` (with attribute `aws.imds.path`), and `InstanceIdentity.resolve`.

## Example & Development

- **Runnable example & E2E tests:** [`examples/instance-info`](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/effect-aws-imds/examples/instance-info/README.md) — a CLI using the built package against a strict local IMDSv2 mock across healthy, flaky, token-expiry, malformed-document, hanging, interrupted, and unreachable scenarios.
- **Changelog & license:** [`CHANGELOG.md`](https://github.com/RyanCallahan312/effect-extensions/blob/main/packages/effect-aws-imds/CHANGELOG.md) · [`LICENSE`](LICENSE)

Run these commands from the repository root.

```sh
bun install --frozen-lockfile
bun run check
bun run --cwd packages/effect-aws-imds vitest run test/transport.test.ts
```

The checks use an in-memory `HttpClient`, `TestClock`, and scoped loopback servers. They cover token expiry, concurrent cache invalidation, retries, body timeouts, interruption and identity-document decoding. The CLI runs against a local IMDSv2 mock. No test contacts EC2.

The package test builds on the output of `bun run build` or `bun run check`. It unpacks the npm tarball into isolated TypeScript consumers with the minimum and current Effect versions, checks declarations and source maps, and decodes an identity document under Node. Coverage reports are in `packages/effect-aws-imds/.cache/coverage/`.
