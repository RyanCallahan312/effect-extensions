import { fileURLToPath } from "node:url";

import type { Reporter } from "vitest/node";

const diagnostics = (): Reporter => {
  const problems: string[] = [];

  return {
    onTestRunStart() {
      problems.length = 0;
    },
    onUserConsoleLog(log) {
      if (log.type === "stderr") {
        problems.push(`Unexpected stderr: ${log.content}`);
      }
    },
    onTestRunEnd(files) {
      for (const file of files) {
        // Why: Vitest represents tests deselected by a name filter as skipped.
        if (file.project.config.testNamePattern !== undefined) {
          continue;
        }

        for (const skipped of file.children.allTests("skipped")) {
          problems.push(
            `Skipped ${file.relativeModuleId} > ${skipped.fullName}`
          );
        }
      }

      if (problems.length > 0) {
        throw new Error(problems.join("\n"));
      }
    },
  };
};

export const testOptions = () => ({
  allowOnly: false,
  reporters: ["default" as const, diagnostics()],
  setupFiles: [fileURLToPath(new URL("test-setup.ts", import.meta.url))],
});
