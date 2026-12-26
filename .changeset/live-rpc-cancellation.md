---
"@rc312/tss-effect-serverfn": patch
---

Verify that cancellation in development and preview closes the request scope exactly once. Concurrent RPCs preserve each caller’s original `Accept-Encoding` header and ordinary preview requests retain their compression behavior.
