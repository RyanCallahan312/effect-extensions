import { Effect, Stream } from "effect";
import type { ChildProcess } from "effect/process";
import { ChildProcessSpawner } from "effect/process";

// Drain both pipes while waiting: a child can block on either full buffer.
// The spawn scope owns termination on interruption and closes after both EOFs.
export const childOutput = Effect.fn("Tooling.childOutput")(
  function* childOutput(command: ChildProcess.Command) {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const child = yield* spawner.spawn(command);

    return yield* Effect.all(
      {
        code: child.exitCode,
        stdout: child.stdout.pipe(Stream.decodeText(), Stream.mkString),
        stderr: child.stderr.pipe(Stream.decodeText(), Stream.mkString),
      },
      { concurrency: "unbounded" }
    );
  },
  Effect.scoped
);
