# @rc312/effect-aws-imds

## 0.2.5

### Patch Changes

- bc0ecaa: Build both libraries against Effect 4.2.2 and resolve internal imports through each package's published JavaScript and declarations. The existing public entry points are unchanged.
- 95ad6ad: Omit `status` on token and metadata body download failures after successful HTTP headers. The status field continues to identify non-2xx responses. Support Effect 4.0.4 and later 4.x releases, including the `Retry-After` behavior required by the transport.

## 0.2.4

### Patch Changes

- 5586e25: Raise the minimum supported Effect version to 4.2.1 and update the Effect Node platform and Vitest integrations to 4.2.1.

## 0.2.3

### Patch Changes

- 81894ec: Raise the minimum supported Effect version to 4.2.0 and update the Effect Node platform and Vitest integrations to 4.2.0.

## 0.2.2

### Patch Changes

- 5ba34b7: Scope IMDS HTTP transport responses so unread error bodies are released before retrying or returning a terminal status, and fix concurrent cache-population and token-invalidation races in `AwsImdsToken` and `InstanceIdentity`.

## 0.2.1

### Patch Changes

- 56e4c81: Raise the minimum supported Effect version to 4.1.7 and update Effect's Vitest integration to 4.1.7.

## 0.2.0

### Minor Changes

- Upgrade Effect support to 4.1.2 and require Node.js 22.19 or newer to match Effect's runtime requirements.

  Effect 4.1 promotes typed failures to defects when combined with cleanup defects.

## 0.1.0

### Minor Changes

- 58115e3: Add an Effect-native IMDSv2 client composed from replaceable `AwsImdsConfig`, `AwsImdsToken`, `AwsImds`, and `InstanceIdentity` layers, with cached and redacted session tokens, per-attempt timeouts, `Schedule`-based transient retries, typed failures, and `getSchema` and `optional` combinators.
