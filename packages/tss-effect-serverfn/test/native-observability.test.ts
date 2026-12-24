import { it } from "@effect/vitest";
import { Effect, ErrorReporter, Layer, Logger } from "effect";
import { expect } from "vitest";

import {
  fallback,
  makeTestRuntime,
  runProgramEffect,
} from "./effect-fixture.ts";

it.effect(
  "preserves native log annotations and error reporter attributes",
  () =>
    Effect.gen(function* observeNativeExecution() {
      const features: string[] = [];

      const logger = Logger.make((options) => {
        const { feature } = Logger.formatStructured.log(options).annotations;
        features.push(String(feature));
      });

      let reports = 0;

      const reporter = ErrorReporter.make(({ attributes, severity }) => {
        reports += 1;
        expect(severity).toBe("Warn");
        expect(attributes).toEqual({ feature: "notes" });
      });

      const runtime = yield* makeTestRuntime(
        Layer.merge(Logger.layer([logger]), ErrorReporter.layer([reporter]))
      );

      const error = Object.assign(new Error("private"), {
        [ErrorReporter.attributes]: { feature: "notes" },
        [ErrorReporter.severity]: "Warn",
      });

      const output = yield* runProgramEffect(
        runtime,
        Effect.gen(function* rename() {
          yield* Effect.logInfo("renaming");

          return yield* Effect.fail(error);
        }).pipe(Effect.annotateLogs({ feature: "notes" }))
      );

      expect(output.error).toEqual(fallback);
      expect(features).toEqual(["notes"]);
      expect(reports).toBe(1);
    })
);
