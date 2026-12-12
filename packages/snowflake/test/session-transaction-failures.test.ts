import assert from "node:assert/strict";
import { test } from "node:test";

import {
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Predicate,
  Redacted,
  Schema,
} from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";
import { ConnectionError, SqlSyntaxError } from "effect/sql/SqlError";
import { TestClock } from "effect/testing";

import { getSnowflakeDiagnostics } from "../src/diagnostics.ts";
import { makeSessionReservation } from "../src/internal/session-reservation.ts";
import { layerWithHttpClient } from "../src/session-sql.ts";
import { ConnectorSession, SessionError } from "../src/session.ts";
import type { ConnectorSessionService } from "../src/session.ts";

const config = {
  account: "fixture",
  token: Redacted.make("local-token"),
  username: "fixture",
};

const begin = "BEGIN TRANSACTION";
const commit = "COMMIT";
const rollback = "ROLLBACK";
const pendingCommitId = "commit-pending";

const success = () =>
  Response.json({
    data: {
      queryId: "fixture-query",
      queryResultFormat: "json",
      rowset: [["ok"]],
      rowtype: [{ name: "STATUS", type: "text" }],
    },
    success: true,
  });

const rejected = (code: string) =>
  Response.json({
    code,
    data: { sqlState: "42000" },
    message: "private Snowflake diagnostics",
    success: false,
  });

type Reply = (sql: string, signal: AbortSignal) => Response | Promise<Response>;

interface FixtureOptions {
  readonly logout?: (signal: AbortSignal) => Response | Promise<Response>;
  readonly renew?: () => Response;
  readonly commitResult?: () => Response;
}

const decodeStatement = Schema.decodeUnknownSync(
  Schema.Struct({ sqlText: Schema.String })
);

const fixture = (
  reply: Reply,
  { commitResult, logout, renew }: FixtureOptions = {}
) => {
  const statements: string[] = [];
  const logouts: (string | null)[] = [];
  const aborts: (string | null)[] = [];

  const fetch: typeof globalThis.fetch = (input, init) => {
    const { pathname } = new URL(String(input));

    if (pathname === "/session/v1/login-request") {
      return Promise.resolve(
        Response.json({
          data: { masterToken: "fixture-master", token: "fixture-session" },
          success: true,
        })
      );
    }

    if (pathname === "/session") {
      assert.ok(init?.signal);
      logouts.push(new Headers(init.headers).get("authorization"));

      return Promise.resolve(
        logout?.(init.signal) ?? Response.json({ success: true })
      );
    }

    if (pathname === "/session/token-request") {
      assert.ok(renew);

      return Promise.resolve(renew());
    }

    if (pathname === `/queries/${pendingCommitId}/result`) {
      assert.ok(commitResult);

      return Promise.resolve(commitResult());
    }

    if (pathname === `/queries/${pendingCommitId}/abort-request`) {
      aborts.push(pendingCommitId);

      return Promise.resolve(Response.json({ success: true }));
    }

    assert.ok(init?.signal);
    const encoded = init.body;
    assert.ok(Predicate.isString(encoded) || encoded instanceof Uint8Array);

    const text = Predicate.isString(encoded)
      ? encoded
      : new TextDecoder().decode(encoded);

    if (pathname === "/queries/v1/abort-request") {
      const { requestId } = Schema.decodeUnknownSync(
        Schema.Struct({ requestId: Schema.String })
      )(JSON.parse(text));

      aborts.push(requestId);

      return Promise.resolve(Response.json({ success: true }));
    }

    assert.equal(pathname, "/queries/v1/query-request");

    const { sqlText } = decodeStatement(JSON.parse(text));
    statements.push(sqlText);

    return Promise.resolve(reply(sqlText, init.signal));
  };

  const provide = <A, E>(
    effect: Effect.Effect<A, E, SqlClient | ConnectorSessionService>
  ) =>
    effect.pipe(
      Effect.provide(
        layerWithHttpClient(config).pipe(Layer.provide(FetchHttpClient.layer))
      ),
      Effect.provideService(FetchHttpClient.Fetch, fetch)
    );

  return { aborts, logouts, provide, statements };
};

test("a lost COMMIT acknowledgement sends COMMIT once and retires the session", async () => {
  const server = fixture((sql) =>
    sql === commit
      ? Promise.reject(new Error("private disconnected commit"))
      : success()
  );

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* lostCommit() {
        const sql = yield* SqlClient;

        const failed = yield* Effect.flip(
          sql.withTransaction(Effect.succeed("body result"))
        );

        assert.ok(failed.reason instanceof ConnectionError);
        const diagnostics = getSnowflakeDiagnostics(failed);
        assert.equal(diagnostics?.outcome, "commit-unknown");
        assert.equal(diagnostics.acknowledgementUnknown, true);
        assert.match(diagnostics.requestId ?? "", /^[\da-f-]{36}$/iu);
        assert.equal(server.logouts.length, 1);
        const unavailable = yield* Effect.flip(sql`SELECT 1`);
        assert.match(unavailable.reason.message, /reservation|closed/u);
        assert.doesNotMatch(JSON.stringify(failed), /private/u);
      })
    )
  );

  assert.deepEqual(server.statements, [begin, commit]);
  assert.equal(server.logouts.length, 1);
});

const expired = () => Response.json({ code: "390112", success: false });

const pendingCommit = () =>
  Response.json({
    code: "333333",
    data: {
      getResultUrl: `/queries/${pendingCommitId}/result`,
      queryId: pendingCommitId,
    },
    success: true,
  });

const commitFaults = {
  "conflicting poll diagnostic": {
    commitResult: () =>
      Response.json(
        {
          code: "001003",
          data: { queryId: "different", sqlState: "42000" },
        },
        { status: 502 }
      ),
  },
  "failed poll": { commitResult: () => new Response(null, { status: 502 }) },
  "malformed rejection": {
    commitResult: () =>
      Response.json({ data: { queryId: pendingCommitId }, success: false }),
  },
  "renewal disconnect": {
    commitResult: expired,
    renew: () => {
      throw new Error("private disconnect");
    },
  },
  "renewal rejection": {
    commitResult: expired,
    renew: () => rejected("390114"),
  },
  "second expiry": {
    commitResult: expired,
    renew: () =>
      Response.json({ data: { sessionToken: "rotated" }, success: true }),
  },
  "uncorrelated rejection": { commitResult: () => rejected("001003") },
} satisfies Record<string, FixtureOptions>;

for (const [name, options] of Object.entries(commitFaults)) {
  test(`an acknowledged COMMIT preserves uncertainty after ${name}`, async () => {
    const server = fixture(
      (sql) => (sql === commit ? pendingCommit() : success()),
      options
    );

    await Effect.runPromise(
      server
        .provide(
          Effect.gen(function* failedCommitPoll() {
            const sql = yield* SqlClient;

            const transaction = yield* Effect.forkChild(
              Effect.flip(sql.withTransaction(Effect.void))
            );

            yield* TestClock.adjust("3 seconds");
            const failure = yield* Fiber.join(transaction);
            const diagnostics = getSnowflakeDiagnostics(failure);
            assert.equal(diagnostics?.outcome, "commit-unknown");
            assert.equal(diagnostics.queryOutcomeUnknown, true);
            assert.equal(diagnostics.acknowledgementUnknown, undefined);
            assert.equal(diagnostics.queryId, pendingCommitId);
            assert.match(diagnostics.requestId ?? "", /^[\da-f-]{36}$/iu);
            assert.notEqual(diagnostics.code, "001003");
            assert.doesNotMatch(JSON.stringify(failure), /different|private/u);
          })
        )
        .pipe(Effect.provide(TestClock.layer()))
    );

    assert.deepEqual(server.statements, [begin, commit]);
    assert.deepEqual(server.aborts, [pendingCommitId]);
    assert.equal(server.logouts.length, 1);
  });
}

test("a correlated terminal rejection after a pending COMMIT permits rollback", async () => {
  const server = fixture(
    (sql) => (sql === commit ? pendingCommit() : success()),
    {
      commitResult: () =>
        Response.json({
          code: "001003",
          data: { queryId: pendingCommitId, sqlState: "42000" },
          success: false,
        }),
    }
  );

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* rejectedAfterPolling() {
        const sql = yield* SqlClient;
        const failure = yield* Effect.flip(sql.withTransaction(Effect.void));
        const diagnostics = getSnowflakeDiagnostics(failure);
        assert.equal(diagnostics?.outcome, "rejected");
        assert.equal(diagnostics.queryId, pendingCommitId);
        assert.equal(diagnostics.code, "001003");
      })
    )
  );
  assert.deepEqual(server.statements, [begin, commit, rollback]);
  assert.deepEqual(server.aborts, []);
});

test("a recognizable rollback failure retires the session while the original body error remains visible", async () => {
  const bodyFailure = new Error("application body failed");

  const server = fixture((sql) =>
    sql === rollback ? rejected("001004") : success()
  );

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* failedRollback() {
        const sql = yield* SqlClient;

        const exit = yield* Effect.exit(
          sql.withTransaction(Effect.fail(bodyFailure))
        );

        assert.equal(
          Option.getOrUndefined(Exit.findErrorOption(exit)),
          bodyFailure
        );
        assert.equal(server.logouts.length, 1);
        const unavailable = yield* Effect.flip(sql`SELECT 1`);
        assert.match(unavailable.reason.message, /reservation|closed/u);
      })
    )
  );

  assert.deepEqual(server.statements, [begin, rollback]);
  assert.equal(server.logouts.length, 1);
});

test("retirement bounds a slow logout and preserves the lost COMMIT failure", async () => {
  const logoutStarted = Promise.withResolvers<AbortSignal>();

  const server = fixture(
    (sql) =>
      sql === commit
        ? Promise.reject(new Error("private lost commit"))
        : success(),
    {
      logout: (signal) => {
        const response = Promise.withResolvers<Response>();
        logoutStarted.resolve(signal);
        signal.addEventListener(
          "abort",
          () => response.reject(new Error("private logout timeout")),
          { once: true }
        );

        return response.promise;
      },
    }
  );

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* boundedLogout() {
        const sql = yield* SqlClient;

        const failed = yield* Effect.forkChild(
          Effect.flip(sql.withTransaction(Effect.void))
        );

        const signal = yield* Effect.promise(() => logoutStarted.promise);
        yield* TestClock.adjust("4999 millis");
        assert.equal(signal.aborted, false);
        yield* TestClock.adjust("1 millis");
        const failure = yield* Fiber.join(failed);
        assert.equal(signal.aborted, true);
        assert.ok(failure.reason instanceof ConnectionError);
        assert.ok(failure.reason.cause instanceof SessionError);
        assert.equal(failure.reason.cause.operation, "transaction");
        assert.equal(server.logouts.length, 1);
      }).pipe(Effect.provide(TestClock.layer()))
    )
  );

  assert.deepEqual(server.statements, [begin, commit]);
  assert.equal(server.logouts.length, 1);
});

for (const stalled of [begin, commit]) {
  test(
    `a stalled ${stalled} has a default deadline and reports correlation`,
    { timeout: 5000 },
    async () => {
      const started = Promise.withResolvers<AbortSignal>();
      const response = Promise.withResolvers<Response>();

      const server = fixture((sql, signal) => {
        if (sql === stalled) {
          started.resolve(signal);

          return response.promise;
        }

        return success();
      });

      let bodyRan = false;
      await Effect.runPromise(
        server.provide(
          Effect.gen(function* boundedControl() {
            const sql = yield* SqlClient;

            const failed = yield* Effect.forkChild(
              Effect.flip(
                sql.withTransaction(
                  Effect.sync(() => {
                    bodyRan = true;
                  })
                )
              )
            );

            const signal = yield* Effect.promise(() => started.promise);
            yield* TestClock.adjust("9999 millis");
            assert.equal(signal.aborted, false);
            yield* TestClock.adjust("1 millis");

            const failure = yield* Fiber.join(failed);
            const diagnostics = getSnowflakeDiagnostics(failure);
            assert.equal(signal.aborted, true);
            assert.equal(diagnostics?.operation, "transaction");
            assert.equal(diagnostics.timedOut, true);
            assert.equal(diagnostics.acknowledgementUnknown, true);
            assert.equal(
              diagnostics.outcome,
              stalled === commit ? "commit-unknown" : "timeout"
            );
            assert.match(diagnostics.requestId ?? "", /^[\da-f-]{36}$/iu);
            assert.deepEqual(server.aborts, [diagnostics.requestId]);
          }).pipe(Effect.provide(TestClock.layer()))
        )
      );

      assert.equal(bodyRan, stalled === commit);
      assert.deepEqual(
        server.statements,
        stalled === commit ? [begin, commit] : [begin]
      );
      assert.equal(server.logouts.length, 1);
    }
  );
}

test("retirement uses the latest rotated token and never replays an uncertain COMMIT", async () => {
  let firstRead = true;

  const server = fixture(
    (sql) => {
      if (sql === "SELECT 1" && firstRead) {
        firstRead = false;

        return Response.json({ code: "390112", data: {}, success: false });
      }

      return sql === commit
        ? Promise.reject(new Error("private lost commit"))
        : success();
    },
    {
      renew: () =>
        Response.json({
          data: { sessionToken: "rotated-session" },
          success: true,
        }),
    }
  );

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* currentToken() {
        const sql = yield* SqlClient;
        const failure = yield* Effect.flip(sql.withTransaction(sql`SELECT 1`));
        assert.ok(failure.reason instanceof ConnectionError);
        assert.deepEqual(server.logouts, ['Snowflake Token="rotated-session"']);
      })
    )
  );

  assert.deepEqual(server.statements, [begin, "SELECT 1", "SELECT 1", commit]);
  assert.deepEqual(server.logouts, ['Snowflake Token="rotated-session"']);
});

test("a confirmed COMMIT rejection rolls back and preserves the original SQL error", async () => {
  const server = fixture((sql) =>
    sql === commit ? rejected("001003") : success()
  );

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* rejectedCommit() {
        const sql = yield* SqlClient;
        const failure = yield* Effect.flip(sql.withTransaction(Effect.void));
        assert.ok(failure.reason instanceof SqlSyntaxError);
        assert.ok(failure.reason.cause instanceof SessionError);
        assert.equal(failure.reason.cause.code, "001003");
        assert.deepEqual(yield* sql`SELECT 1`, [{ STATUS: "ok" }]);
      })
    )
  );

  assert.deepEqual(server.statements, [begin, commit, rollback, "SELECT 1"]);
});

test("rollback after rejected COMMIT has a deadline and cannot mask the COMMIT error", async () => {
  const rollbackRequest = Promise.withResolvers<AbortSignal>();

  const server = fixture((sql, signal) => {
    if (sql === commit) {
      return rejected("001003");
    }

    if (sql === rollback) {
      rollbackRequest.resolve(signal);

      const response = Promise.withResolvers<Response>();
      signal.addEventListener(
        "abort",
        () => response.reject(new Error("private aborted rollback")),
        { once: true }
      );

      return response.promise;
    }

    return success();
  });

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* timedOutRollback() {
        const sql = yield* SqlClient;

        const failed = yield* Effect.forkChild(
          Effect.flip(sql.withTransaction(Effect.void))
        );

        const signal = yield* Effect.promise(() => rollbackRequest.promise);
        yield* TestClock.adjust("9999 millis");
        assert.equal(signal.aborted, false);
        yield* TestClock.adjust("1 millis");
        const failure = yield* Fiber.join(failed);
        assert.equal(signal.aborted, true);
        assert.ok(failure.reason instanceof SqlSyntaxError);
        assert.ok(failure.reason.cause instanceof SessionError);
        assert.equal(failure.reason.cause.code, "001003");
        const unavailable = yield* Effect.flip(sql`SELECT 1`);
        assert.match(unavailable.reason.message, /reservation|closed/u);
      }).pipe(Effect.provide(TestClock.layer()))
    )
  );

  assert.deepEqual(server.statements, [begin, commit, rollback]);
});

test("interrupting a transaction body rolls back and releases the session", async () => {
  const server = fixture(() => success());

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* interruptBody() {
        const sql = yield* SqlClient;
        const entered = yield* Deferred.make<boolean>();

        const body = Effect.andThen(
          Deferred.succeed(entered, true),
          Effect.never
        );

        const running = yield* Effect.forkChild(sql.withTransaction(body));
        yield* Deferred.await(entered);
        yield* Fiber.interrupt(running);
        assert.ok(Exit.hasInterrupts(yield* Fiber.await(running)));
        assert.deepEqual(yield* sql`SELECT 1`, [{ STATUS: "ok" }]);
      })
    )
  );

  assert.deepEqual(server.statements, [begin, rollback, "SELECT 1"]);
});

test("an escaped transaction fiber cannot issue raw work during COMMIT", async () => {
  const commitStarted = Promise.withResolvers<boolean>();
  const releaseCommit = Promise.withResolvers<Response>();

  const server = fixture((sql) => {
    if (sql === commit) {
      commitStarted.resolve(true);

      return releaseCommit.promise;
    }

    return success();
  });

  await Effect.runPromise(
    server.provide(
      Effect.gen(function* escapedWrite() {
        const sql = yield* SqlClient;
        const connector = yield* ConnectorSession;
        const escaped = yield* Deferred.make<SessionError>();

        const launch = Effect.forkDetach(
          Effect.gen(function* tryRawStatement() {
            yield* Effect.promise(() => commitStarted.promise);

            const result = yield* Effect.flip(
              connector.query("SELECT escaped")
            );

            yield* Deferred.succeed(escaped, result);
          }).pipe(
            Effect.ensuring(Effect.sync(() => releaseCommit.resolve(success())))
          )
        ).pipe(Effect.asVoid);

        yield* sql.withTransaction(launch);
        const unavailable = yield* Deferred.await(escaped);
        assert.match(unavailable.message, /reservation|closed/u);
      }).pipe(
        Effect.timeout("2 seconds"),
        Effect.ensuring(Effect.sync(() => releaseCommit.resolve(success())))
      )
    )
  );

  assert.deepEqual(server.statements, [begin, commit]);
});

test("sealing the reservation rejects an ordinary statement already waiting for its permit", async () => {
  const unavailable = new SessionError({
    kind: "protocol",
    message: "Snowflake connector session reservation is unavailable",
    operation: "reserve",
  });

  await Effect.runPromise(
    Effect.gen(function* sealReservation() {
      const gate = yield* makeSessionReservation(() => unavailable);
      const lease = yield* gate.reservation;
      const acquired = yield* Deferred.make<boolean>();
      const release = yield* Deferred.make<boolean>();

      const first = yield* Effect.forkChild(
        lease.provide(
          gate.run(
            Deferred.succeed(acquired, true).pipe(
              Effect.andThen(Deferred.await(release))
            )
          )
        )
      );

      yield* Deferred.await(acquired);

      const queued = yield* Effect.forkChild(
        lease.provide(
          gate.run(Effect.die("sealed reservation ran queued work"))
        ),
        { startImmediately: true }
      );

      yield* lease.seal;
      yield* Deferred.succeed(release, true);
      yield* Fiber.join(first);
      assert.equal(yield* Effect.flip(Fiber.join(queued)), unavailable);
      assert.equal(
        yield* lease.provideControl(gate.run(Effect.succeed("control"))),
        "control"
      );
      yield* lease.invalidate;
      assert.equal(
        yield* Effect.flip(lease.provideControl(gate.run(Effect.void))),
        unavailable
      );
    }).pipe(Effect.scoped)
  );
});
