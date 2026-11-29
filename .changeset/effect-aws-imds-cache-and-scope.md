---
"@rc312/effect-aws-imds": patch
---

Scope IMDS HTTP transport responses so unread error bodies are released before retrying or returning a terminal status, and fix concurrent cache-population and token-invalidation races in `AwsImdsToken` and `InstanceIdentity`.
