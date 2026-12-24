# Platform I/O, Processes, and Encoding

Contents: [Choose](#choose) · [Rules](#rules) · [Do not](#do-not)

## Choose

| Need | API |
|---|---|
| Files, directories, temp paths | `FileSystem.FileSystem` |
| OS-aware path manipulation | `Path.Path` |
| Spawn commands or pipelines | `ChildProcess.make` + `ChildProcessSpawner.ChildProcessSpawner` (`effect/process`) |
| Structured/binary encoding | `Yaml`, `Zip`, `Hex` (`effect/encoding`) and `Bytes` |
| Platform failure typing | `PlatformError` (`effect/PlatformError`) |
| Runtime platform Layers | `@effect/platform-bun` (provide at the boundary) |

## Rules

- Capture these services in the [adapter factory](./services-layers.md#colocate-a-capability) so methods expose `R = never` and I/O stays testable and interruptible.
- Build commands with `ChildProcess.make(cmd, args, options)`—never concatenate
  untrusted arguments into a shell string.
- Map `PlatformError` to a branded `Schema.TaggedError` at the adapter or
  feature boundary. Follow the [redacted cause rules](../SKILL.md#boundary-rules).
- A command can print output and still fail. `spawner.string` collects text
  without checking the exit code. Scope the handle to the call and drain both
  pipes while waiting for exit so a full buffer cannot stall the child.

```ts test
import { expect, it } from "@effect/vitest"
import { Context, Data, Effect, Layer, Redacted, Schema, Sink, Stream } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"

export class GitError extends Schema.TaggedError<
  GitError,
  { readonly brand: unique symbol }
>()("GitError", {
  cause: Schema.Redacted(Schema.Unknown)
}) {}

const make = Effect.gen(function* makeGit() {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner

  return {
    headSha: Effect.fn("Git.headSha")(
      function* headSha() {
        const command = ChildProcess.make("git", ["rev-parse", "HEAD"])
        const handle = yield* spawner.spawn(command)

        const { exitCode, stdout, stderr } = yield* Effect.all(
          {
            exitCode: handle.exitCode,
            stdout: handle.stdout.pipe(Stream.decodeText(), Stream.mkString),
            stderr: handle.stderr.pipe(Stream.decodeText(), Stream.mkString)
          },
          { concurrency: 3 }
        )

        if (exitCode !== 0) {
          return yield* Effect.fail({ exitCode, stderr })
        }

        return stdout.trim()
      },
      Effect.scoped,
      Effect.mapError((cause) => GitError.make({ cause: Redacted.make(cause) }))
    )
  }
})

export class Git extends Context.Service<Git, Effect.Success<typeof make>>()("app/Git") {
  static readonly make = make
  static readonly layer = Layer.effect(this, this.make)
}

it.effect("rejects HEAD printed by an unborn repository", () =>
  Effect.gen(function* testHeadSha() {
    const code = ChildProcessSpawner.ExitCode(128)

    const { Exited } = Data.taggedEnum<ChildProcessSpawner.ExitStatus>()

    const spawner = ChildProcessSpawner.make(() => Effect.succeed(
      ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(code),
        exitStatus: Effect.succeed(Exited({ code })),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        stdin: Sink.drain,
        stdout: Stream.encodeText(Stream.succeed("HEAD\n")),
        stderr: Stream.encodeText(Stream.succeed("fatal: unknown revision\n")),
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
        unref: Effect.succeed(Effect.void)
      })
    ))

    const git = yield* Git.make.pipe(
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner)
    )

    const error = yield* Effect.flip(git.headSha())
    expect(error).toBeInstanceOf(GitError)
    expect(Redacted.isRedacted(error.cause)).toBe(true)
  })
)
```

## Do not

- Do not call `node:fs`, `node:child_process`, or `Bun.spawn` directly inside
  Effect services. Use `FileSystem` or `ChildProcessSpawner`.
- Do not assume `@effect/platform-bun` is installed
  without checking the target workspace's `package.json`.

Pinned starting points:

- `node_modules/effect/src/FileSystem.ts`
- `node_modules/effect/src/Path.ts`
- `node_modules/effect/src/process/ChildProcess.ts`
- `node_modules/effect/ai-docs/src/60_child-process/10_working-with-child-processes.ts`
