import type { ServerFnMeta } from "@tanstack/react-start";
import { Context, Schema } from "effect";
import type { Effect, Ref, Scope } from "effect";
import type { HttpServerRequest } from "effect/http";

/**
 * Server-local diagnostics passed to a configured failure reporter after request
 * cleanup. Causes can contain private input and application details; only the
 * projected rejection is eligible for transport to the client.
 */
const FailureReportSchema = Schema.Struct({
  /** Original operation Cause, including any request-scope finalizer failures. */
  cause: Schema.Cause(Schema.Unknown, Schema.Unknown),
  /** The phase active when the operation failed. */
  phase: Schema.Literals(["input", "execution"]),
  /** Proposed client rejection, either the approved encoded error or trusted fallback. */
  failure: Schema.Unknown,
  /** An additional fault from inspecting or encoding the original failure. */
  processingCause: Schema.optional(
    Schema.Cause(Schema.Unknown, Schema.Unknown)
  ),
  /** TanStack's identity and source metadata for the current server function. */
  serverFnMeta: Schema.Struct({
    id: Schema.String,
    filename: Schema.String,
    name: Schema.String,
  }) satisfies Schema.Schema<ServerFnMeta>,
});

export type FailureReport = typeof FailureReportSchema.Type;

/**
 * Native middleware-context key shared by the compiler bridge and runtime owner.
 * This server-local capability must never be forwarded through `sendContext`.
 * @internal
 */
export const executionKey = "@rc312/tss-effect-serverfn/execution";

/**
 * Services supplied by the adapter in addition to the application's services.
 * The Scope covers decoding and business work. The HTTP request provides
 * metadata; Start has already consumed the RPC body.
 * @internal
 */
export type RequestServices = Scope.Scope | HttpServerRequest.HttpServerRequest;

/** Per-call phase shared by the compiler bridge and post-cleanup failure projection. @internal */
export class ExecutionPhase extends Context.Service<
  ExecutionPhase,
  Ref.Ref<FailureReport["phase"]>
>()("@rc312/tss-effect-serverfn/ExecutionPhase") {}

/**
 * Request-local execution contract used by generated handlers.
 *
 * Phase notifications occur inside the running Effect immediately before each
 * stage. Returning from native middleware rejects new calls and callers still
 * waiting for configuration or runtime acquisition, without cancelling the
 * shared layer build. Admitted work is interruptible until the handler Effect
 * exits. Request-Scope cleanup and failure projection still run to completion.
 *
 * @template R - Services supplied by the application runtime.
 * @internal
 */
export type ExecutionCapability<R> = Readonly<
  Record<
    typeof executionKey,
    {
      /** Run scoped work and await cleanup before resolving or rejecting the Promise. */
      readonly run: <A, E>(
        program: Effect.Effect<A, E, R | RequestServices | ExecutionPhase>
      ) => Promise<A>;
    }
  >
>;
