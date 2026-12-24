# instance-info example

A runnable CLI that consumes [`@rc312/effect-aws-imds`](../../README.md) through its built package exports and prints EC2 instance metadata as JSON. It includes a strict local IMDSv2 mock server so you can run the CLI and its end-to-end tests anywhere—with no AWS credentials and no requests to `169.254.169.254`.

## Credential-Free Quick Start

From the repository root, install dependencies and build the workspace packages:

```sh
bun install --frozen-lockfile
bun run build
```

In one terminal, start the local loopback mock server:

```sh
MOCK_IMDS_SCENARIO=healthy bun run --cwd packages/effect-aws-imds/examples/instance-info mock
```

In a second terminal, point the CLI at the mock:

```sh
AWS_EC2_METADATA_SERVICE_ENDPOINT=http://127.0.0.1:1338 \
  bun run --cwd packages/effect-aws-imds/examples/instance-info start
```

With the `healthy` scenario, stdout prints:

```json
{
  "accountId": "123456789012",
  "architecture": "arm64",
  "availabilityZone": "eu-west-1b",
  "instanceId": "i-0abc123def4567890",
  "instanceType": "m7g.large",
  "launchedAt": "2026-10-01T08:30:00.000Z",
  "localIpv4": "10.20.30.40",
  "region": "eu-west-1",
  "spotInstanceAction": null
}
```

On a real EC2 instance, omit `AWS_EC2_METADATA_SERVICE_ENDPOINT` to use the default `http://169.254.169.254`.

## Scenarios & Environment Variables

Set `MOCK_IMDS_SCENARIO` to exercise different IMDSv2 behaviors locally:

| Scenario | Mock behavior |
| --- | --- |
| `healthy` | Every request succeeds; `/latest/meta-data/spot/instance-action` returns `404` (mapped to `null`). |
| `flaky` | First token `PUT` returns `503` and first metadata `GET` returns `429`; subsequent attempts succeed. |
| `expire-tokens` | Each issued token is accepted for 3 reads, then rejected with `401` to trigger token refresh. |
| `hang` | Accepts connections and never responds, exercising `IMDS_ATTEMPT_TIMEOUT`, `IMDS_RETRIES`, and signal cancellation. |
| `malformed` | Serves an identity document with an invalid `accountId`, exercising schema validation failure. |

| Variable | Default | Purpose |
| --- | --- | --- |
| `AWS_EC2_METADATA_SERVICE_ENDPOINT` | `http://169.254.169.254` | IMDS base URL |
| `IMDS_ATTEMPT_TIMEOUT` | `1 second` | Per-attempt HTTP timeout as an Effect duration (e.g. `200 millis`) |
| `IMDS_RETRIES` | `2` | Retry count passed to `AwsImds.retryPolicy` |
| `MOCK_IMDS_PORT` | `1338` | Loopback port for `bun run mock` |
| `MOCK_IMDS_SCENARIO` | `healthy` | Behavior for `bun run mock` |

## Error Output & Signal Cancellation

- **Structured errors:** Failures—including invalid environment configuration—write one JSON object to stderr and exit with code `1`. `error` is `"config"`, `"token"`, or `"metadata"`; `path` is included for `"metadata"` errors; `status` is included only when IMDS returned a non-2xx HTTP status. For example:
  ```json
  {
    "error": "metadata",
    "message": "StatusCode: 404 Not Found",
    "path": "/latest/meta-data/spot/instance-action",
    "status": 404
  }
  ```
- **Cancellation:** On POSIX systems, `SIGINT` or `SIGTERM` interrupts the running CLI, aborts pending `fetch` requests cleanly before exit, and exits with code `130`.

## What the Source Demonstrates

- [`src/main.ts`](src/main.ts) — Builds `AwsImdsConfig.layerConfig` and provides it to `AwsImds.layerFetch` with `Layer.provide`, reads `AwsImds.identityDocument` and four metadata paths concurrently (`Effect.all` with `concurrency: 5`), turns a `404` on `/latest/meta-data/spot/instance-action` into `null` via `AwsImds.optional`, and applies `Effect.provide` before `Effect.catchTags` so layer/config failures are reported alongside `AwsImdsTokenError` and `AwsImdsMetadataError`.
- [`mock/mock-imds.ts`](mock/mock-imds.ts) — Strict in-process loopback IMDSv2 server enforcing `PUT /latest/api/token` with a TTL of `1`–`21600` seconds (`400` otherwise), `403` for `X-Forwarded-For`, `405` for wrong methods, `401` for missing/expired tokens, and `404` for unknown paths, with scoped teardown (`server.closeAllConnections()`).
- [`mock/mock-imds-server.ts`](mock/mock-imds-server.ts) — Standalone entrypoint used by `bun run mock`.

## End-to-End Tests

```sh
bun run --cwd packages/effect-aws-imds/examples/instance-info test
```

These tests also run as part of `bun run check`. Each case in [`e2e/instance-info.test.ts`](e2e/instance-info.test.ts) starts a mock IMDS on an ephemeral loopback port and spawns the built CLI (`dist/main.js`) as a separate Node process with a hard timeout.

| Test case | Verifies |
| --- | --- |
| `healthy` | Single token `PUT` with TTL `21600`, all 5 concurrent reads share that token, and `404` on `spot/instance-action` becomes `null`. |
| `flaky` | `503` on token `PUT` and `429` on metadata `GET` are retried transparently (2 `PUT`s, 6 `GET`s). |
| Default retries (`hang`) | When `IMDS_RETRIES` is unset, 3 `PUT` attempts run before failing with a `token` error. |
| Invalid config | Bad `IMDS_RETRIES` exits with code `1` and `{ "error": "config" }` without contacting IMDS. |
| `expire-tokens` | Concurrent `401`s trigger a single token refresh and all reads succeed (2 `PUT`s, 7 `GET`s). |
| `malformed` | Invalid identity document fails with exit code `1`, `error: "metadata"`, and the document path. |
| `hang` (bounded) | `IMDS_ATTEMPT_TIMEOUT=200 millis` and `IMDS_RETRIES=1` fail after 2 `PUT`s within budget. |
| `SIGTERM` abort | Sending `SIGTERM` while stalled (a native signal on POSIX, a Node signal event triggered over stdin on Windows) aborts the underlying `fetch` (`AbortError` via [`e2e/observe-request-error.mjs`](e2e/observe-request-error.mjs)) and exits with code `130`. |
| No listener | Refused connection fails with `error: "token"` and no `status`. |
| Mock strictness & cleanup | Unauthenticated reads (`401`), invalid/missing TTL (`400`), `X-Forwarded-For` (`403`), and port release on failed scoped assertions. |
