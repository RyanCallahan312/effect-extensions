import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { Cause, Console, Effect, Exit, FileSystem } from "effect";

export const scopedWork = Effect.acquireUseRelease(
  Effect.void,
  () =>
    Console.log("fixture acquired").pipe(
      Effect.andThen(Effect.never),
      Effect.timeout("10 seconds")
    ),
  (_, exit) =>
    Effect.sleep("150 millis").pipe(
      Effect.andThen(
        FileSystem.FileSystem.use((fs) =>
          fs.writeFileString(
            "released",
            Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)
              ? "interrupted"
              : "not interrupted"
          )
        )
      ),
      Effect.orDie,
      Effect.andThen(Console.log("fixture released"))
    )
).pipe(Effect.provide(NodeFileSystem.layer));
