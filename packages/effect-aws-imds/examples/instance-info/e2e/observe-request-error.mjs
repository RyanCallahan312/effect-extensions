import { subscribe } from "node:diagnostics_channel";

// Observe the real fetch transport inside the child, before Node closes its sockets.
subscribe("undici:request:error", ({ error }) => {
  process.stderr.write(`request error: ${error.name}\n`);
});

// Why: Windows terminates the child immediately on kill. The parent writes
// after the mock observes the request so Node can run its real SIGTERM handler.
if (process.platform === "win32") {
  process.stdin.once("data", () => {
    process.stdin.pause();
    process.emit("SIGTERM", "SIGTERM");
  });
}
