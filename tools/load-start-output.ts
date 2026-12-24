import path from "node:path";
import { pathToFileURL } from "node:url";

// Why: Each integration test builds a fresh, isolated Start output directory.
export const loadStartOutput = async (
  directory: string,
  file: "server.js" | "environment.js"
) => {
  if (!["assets", "server"].includes(path.basename(directory))) {
    throw new Error("Expected a built Start output directory");
  }

  const output: unknown = await import(
    pathToFileURL(path.join(directory, file)).href
  );

  return output;
};
