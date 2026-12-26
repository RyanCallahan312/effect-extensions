import { addEqualityTesters } from "@effect/vitest";
import { Logger, Schema } from "effect";
import { aroundAll } from "vitest";

addEqualityTesters();

const isDiagnostic = Schema.is(Schema.Literals(["Warn", "Error", "Fatal"]));

// Why: TestConsole captures the default logger before Vitest can see the output.
// A test expecting diagnostics should install its own Logger layer and assert the entries.
aroundAll(async (runSuite) => {
  const original = Object.getOwnPropertyDescriptors(Logger.defaultLogger).log;
  const log = Logger.defaultLogger.log.bind(Logger.defaultLogger);
  const diagnostics: string[] = [];

  try {
    Logger.defaultLogger.log = (entry) => {
      if (isDiagnostic(entry.logLevel)) {
        diagnostics.push(`${entry.logLevel} on fiber #${entry.fiber.id}`);
      }

      log(entry);
    };

    await runSuite();

    if (diagnostics.length > 0) {
      throw new Error(
        `Unexpected Effect diagnostics: ${diagnostics.join(", ")}`
      );
    }
  } finally {
    Object.defineProperty(Logger.defaultLogger, "log", original);
  }
});
