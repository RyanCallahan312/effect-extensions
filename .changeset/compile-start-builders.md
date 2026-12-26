---
"@rc312/tss-effect-serverfn": patch
---

Support Babel 8 in the Vite plugin and retain compatibility with Babel 7.29.7 and later 7.x releases. Resolve quoted factory re-exports and parse generic TypeScript functions without treating them as JSX. Reassigned builder bindings still fail compilation. Resolve each dependency once per transform, retry failed parses, and bound the plugin's cache of parsed modules. Use Babel's own syntax tree helpers to keep compiler types aligned. Support React Start 1.169.0, Router Core 1.171.36, and Vite 8.0.0 or later in their respective major versions.
