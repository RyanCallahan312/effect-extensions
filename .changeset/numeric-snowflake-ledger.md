---
"@rc312/effect-snowflake": patch
---

Order migrations by numeric ID when reading the latest entry. The ADBC runner now recognizes that migration 10 follows 9 and skips already applied migrations when switching back from the JavaScript driver.
