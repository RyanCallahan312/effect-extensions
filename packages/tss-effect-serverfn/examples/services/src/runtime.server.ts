import { ManagedRuntime } from "effect";

import { Notes } from "./notes.server.ts";

export { NoteMissing as publicError } from "./errors.ts";

export const runtime = ManagedRuntime.make(Notes.layer);
export const { runPromiseExit } = runtime;

if (import.meta.hot) {
  import.meta.hot.dispose(() => runtime.dispose());
}
