import type {
  FullResult,
  Reporter,
  TestCase,
  TestResult,
} from "@playwright/test/reporter";
import { Console, Effect, Schema } from "effect";

const skipped = Schema.is(Schema.Literal("skipped"));

// Why: Playwright can exit successfully with skipped cases or diagnostics from a Vite worker.
export default class BrowserDiagnostics implements Reporter {
  private readonly problems = new Set<string>();

  onStdErr() {
    this.problems.add("Unexpected stderr from a Playwright worker");
  }

  onTestEnd(test: TestCase, result: TestResult) {
    if (skipped(result.status)) {
      this.problems.add(
        `Skipped ${test
          .titlePath()
          .filter((part) => part.length > 0)
          .join(" > ")}`
      );
    }
  }

  async onEnd(result: FullResult) {
    if (this.problems.size > 0 && result.status === "passed") {
      await Effect.runPromise(Console.error([...this.problems].join("\n")));

      return { status: "failed" as const };
    }

    return { status: result.status };
  }
}
