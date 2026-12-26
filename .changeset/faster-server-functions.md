---
"@rc312/tss-effect-serverfn": patch
---

Reduce per-request work by reusing schema decoders and guards, sharing successful server module imports outside hot reload, and releasing the disconnect listener directly when middleware finishes. Runtime lookup, input decoding, cancellation, and failure reporting remain request-local. Keep the server's diagnostic schema out of generated browser bundles.
