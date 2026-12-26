---
"@rc312/effect-aws-imds": patch
---

Omit `status` on token and metadata body download failures after successful HTTP headers. The status field continues to identify non-2xx responses. Support Effect 4.0.4 and later 4.x releases, including the `Retry-After` behavior required by the transport.
