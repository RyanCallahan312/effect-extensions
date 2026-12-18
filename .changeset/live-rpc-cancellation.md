---
"@rc312/tss-effect-serverfn": patch
---

Fix cancellation of pending Start server functions in Vite preview by bypassing response compression for RPCs. The native Promise API is unchanged.
