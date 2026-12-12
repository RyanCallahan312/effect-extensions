---
"@rc312/snowflake": patch
---

Convert inline connector JSON rows in bounded pages, preserve absolute row numbers on later conversion failures, and reduce per-row Promise allocations. A stream can deliver earlier pages before a later conversion fails.
