import path from "node:path";

import { expect } from "@effect/vitest";
import { Effect } from "effect";

import type * as Environment from "./fixtures/start/src/environment.ts";
import { importFixtureModule, readJavaScriptChunks } from "./start-fixture.ts";

export const verifyEnvironmentFunctions = Effect.fnUntraced(
  function* verifyEnvironmentFunctions(
    root: string,
    environment: "client" | "server"
  ) {
    const directory = path.join(
      root,
      "dist",
      environment === "client" ? "client/assets" : "server"
    );

    // Execute actual environment-specific build output, not Start's uncompiled stubs.
    const utilities: typeof Environment = yield* importFixtureModule(
      path.join(directory, "environment.js")
    );

    const messages: string[] = [];
    const record = (message: string) => messages.push(message);
    const expected = `environment-${environment}-private-implementation`;

    const own =
      environment === "server"
        ? utilities.serverEffect
        : utilities.clientEffect;

    const wrong =
      environment === "server"
        ? utilities.clientEffect
        : utilities.serverEffect;

    const optional =
      environment === "server"
        ? utilities.serverOptional
        : utilities.clientOptional;

    const missing =
      environment === "server"
        ? utilities.clientOptional
        : utilities.serverOptional;

    const program = own(record);
    expect(Effect.isEffect(program)).toBe(true);
    expect(messages).toEqual([]);
    expect(yield* program).toBe(expected);
    expect(messages).toEqual([expected]);
    expect(yield* utilities.isomorphicEffect(record)).toBe(expected);
    expect(yield* utilities.clientFirstEffect(record)).toBe(expected);

    const present = optional(record);
    expect(present).toBeDefined();

    if (!present) {
      return yield* Effect.die(
        new Error(`Missing ${environment} implementation`)
      );
    }

    expect(yield* present).toBe(expected);
    expect(missing(record)).toBeUndefined();
    expect(() => wrong(record)).toThrow(/functions can only be called on the/u);
    expect(messages).toEqual([expected, expected, expected, expected]);

    const chunks = yield* readJavaScriptChunks(directory);

    expect(chunks).not.toContain(
      `environment-${environment === "server" ? "client" : "server"}-private-implementation`
    );
  }
);
