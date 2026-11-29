import { subscribe } from "node:diagnostics_channel";

// Observe the real fetch transport inside the child, before Node closes its sockets.
subscribe("undici:request:error", ({ error }) => {
  process.stderr.write(`request error: ${error.name}\n`);
});
