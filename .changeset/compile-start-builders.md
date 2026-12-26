---
"@rc312/tss-effect-serverfn": patch
---

Support Babel 8 in the Vite plugin. Resolve quoted factory re-exports and parse generic TypeScript functions without treating them as JSX. Reassigned builder bindings still fail compilation. Resolve each dependency once per transform, retry failed parses, and bound the plugin's cache of parsed modules.
