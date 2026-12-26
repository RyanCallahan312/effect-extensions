import { it } from "@effect/vitest";
import { Effect, ErrorReporter, Layer, Logger, Schema } from "effect";
import { expect } from "vitest";

import {
  fallback,
  makeTestRuntime,
  runProgramEffect,
} from "./effect-fixture.ts";

const Report = Schema.Struct({
  severity: Schema.String,
  attributes: Schema.Record(Schema.String, Schema.Unknown),
});

it.effect(
  "preserves native log annotations and error reporter attributes",
  () =>
    Effect.gen(function* observeNativeExecution() {
      const features: string[] = [];

      const logger = Logger.make((options) => {
        const { feature } = Logger.formatStructured.log(options).annotations;
        features.push(String(feature));
      });

      // Why: The boundary contains reporter failures, including thrown assertions.
      const reports: (typeof Report.Type)[] = [];

      const reporter = ErrorReporter.make(({ attributes, severity }) => {
        reports.push({ attributes, severity });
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
      expect(reports).toEqual([
        { severity: "Warn", attributes: { feature: "notes" } },
      ]);
    })
);
