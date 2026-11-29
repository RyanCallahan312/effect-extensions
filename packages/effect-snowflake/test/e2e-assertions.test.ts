import { it } from "@effect/vitest";
import { SnowflakeError } from "@rc312/effect-snowflake";
import { Cause, Duration, Effect, Exit, Fiber, Stream } from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import { SqlError, SqlSyntaxError, UnknownError } from "effect/sql/SqlError";
import { makeCompilerSqlite } from "effect/sql/Statement";
import { TestClock } from "effect/testing";
import { expect, vi } from "vitest";

import { newerDriver, roundTrip } from "../e2e/binds.ts";
import { queryHistory } from "../e2e/live.ts";

const stubSql = (execute: Connection["execute"]) =>
  SqlClient.make({
    acquirer: Effect.succeed({
      execute,
      executeRaw: () => Effect.die("unexpected raw statement"),
      executeStream: () => Stream.die("unexpected stream"),
      executeUnprepared: () => Effect.die("unexpected unprepared statement"),
      executeValues: () => Effect.die("unexpected values statement"),
      executeValuesUnprepared: () => Effect.die("unexpected unprepared values"),
    }),
    compiler: makeCompilerSqlite(),
    driver: "stub",
    spanAttributes: [],
  }).pipe(Effect.provide(Reactivity.layer));

const runHistory = (phase: "running" | "terminal") =>
  queryHistory("1234", "WAREHOUSE_TARGET", phase);

const bindError = (code: "NotImplemented" | "Internal") =>
  new SqlError({
    reason: new UnknownError({
      cause: new SnowflakeError({
        code,
        message: "Snowflake bind failed",
        operation: "statement.bind",
      }),
    }),
  });

it.effect("waits for running, then for terminal history", () =>
  Effect.gen(function* verifyHistoryPhases() {
    const queued = { ERROR_CODE: null, EXECUTION_STATUS: "queued" };
    const running = { ERROR_CODE: null, EXECUTION_STATUS: "RUNNING" };

    const cancelled = {
      ERROR_CODE: "000604",
      EXECUTION_STATUS: "failed_with_error",
    };

    const observations = [
      [],
      [queued],
      [queued],
      [queued],
      [running],
      [running],
      [cancelled],
    ];

    const execute = vi.fn<Connection["execute"]>(() =>
      Effect.succeed(observations.shift() ?? [])
    );

    const sql = yield* stubSql(execute);

    const observe = (phase: "running" | "terminal") =>
      runHistory(phase).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.forkChild({ startImmediately: true })
      );

    const started = yield* observe("running");
    yield* TestClock.adjust("3 seconds");
    expect(execute).toHaveBeenCalledTimes(4);
    expect(started.pollUnsafe()).toBeUndefined();

    yield* TestClock.adjust("1 second");
    expect(yield* Fiber.join(started)).toEqual(running);
    expect(execute).toHaveBeenCalledTimes(5);
    expect(execute).toHaveBeenCalledWith(
      expect.stringContaining("session_id => 1234"),
      ["WAREHOUSE_TARGET"],
      undefined
    );

    const finished = yield* observe("terminal");
    yield* TestClock.adjust("2 seconds");
    expect(yield* Fiber.join(finished)).toEqual(cancelled);
    expect(execute).toHaveBeenCalledTimes(7);
  })
);

it.effect("rejects a statement that finishes before observation", () =>
  Effect.gen(function* verifyEarlyCompletion() {
    const execute = vi.fn<Connection["execute"]>(() =>
      Effect.succeed([{ ERROR_CODE: null, EXECUTION_STATUS: "success" }])
    );

    const sql = yield* stubSql(execute);

    const error = yield* runHistory("running").pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.flip
    );

    expect(error.message).toContain("found success");
    expect(execute).toHaveBeenCalledOnce();
  })
);

it.effect("surfaces query history SQL errors on the first try", () =>
  Effect.gen(function* verifySqlFailure() {
    const syntax = new SqlError({
      reason: new SqlSyntaxError({ cause: new Error("missing function") }),
    });

    const execute = vi.fn<Connection["execute"]>(() => Effect.fail(syntax));
    const sql = yield* stubSql(execute);

    const [elapsed, error] = yield* runHistory("terminal").pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.flip,
      Effect.timed
    );

    expect(error).toBe(syntax);
    expect(Duration.toMillis(elapsed)).toBe(0);
    expect(execute).toHaveBeenCalledOnce();
  })
);

it.effect("rejects Date and binary results without a V value", () =>
  Effect.gen(function* verifyBindRows() {
    const skip = vi.fn();

    for (const rows of [[], [{ OTHER: "wrong column" }]]) {
      const sql = yield* stubSql(() => Effect.succeed(rows));

      for (const bind of [
        roundTrip(new Date("2024-01-02T03:04:05.678Z"), "timestamp_tz(3)"),
        roundTrip(new Uint8Array([1, 2, 255]), "binary"),
      ]) {
        const result = yield* newerDriver({ skip }, bind).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.exit
        );

        expect(
          Exit.isFailure(result) && Cause.squash(result.cause)
        ).toMatchObject({ message: "expected a row with V" });
      }
    }

    expect(skip).not.toHaveBeenCalled();
  })
);

it.effect("skips only a driver's NotImplemented error", () =>
  Effect.gen(function* verifyDriverSkip() {
    const skip = vi.fn();

    yield* newerDriver({ skip }, Effect.fail(bindError("NotImplemented")));

    const internal = bindError("Internal");

    const failure = yield* newerDriver({ skip }, Effect.fail(internal)).pipe(
      Effect.flip
    );

    expect(failure).toBe(internal);

    expect(skip).toHaveBeenCalledExactlyOnceWith(
      "the loaded Snowflake ADBC driver predates go/v1.11.0"
    );
  })
);
