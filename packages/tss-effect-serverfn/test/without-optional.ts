import assert from "node:assert/strict";

import { createEffectServerFn } from "@rc312/tss-effect-serverfn";
import { acceptServerFnErrorEvent } from "@rc312/tss-effect-serverfn/server";
// Compat: Early Start releases rely on React Router's history augmentation even in server-only projects.
import "@tanstack/react-router";
import { createServerFn } from "@tanstack/react-start";

assert.throws(() => import.meta.resolve("vite"), {
  code: "ERR_MODULE_NOT_FOUND",
});

assert.equal(createEffectServerFn, createServerFn);

assert.doesNotThrow(() => createEffectServerFn({ method: "POST" }));

assert.equal(acceptServerFnErrorEvent(new Error("unowned")), true);
