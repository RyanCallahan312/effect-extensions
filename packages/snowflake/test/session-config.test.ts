import assert from "node:assert/strict";
import { test } from "node:test";

import { Config, ConfigProvider, Effect, Redacted } from "effect";
import { FetchHttpClient } from "effect/http";
import { SqlClient } from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import * as Pool from "../src/session-pool.ts";
import * as SessionSql from "../src/session-sql.ts";
import { ConnectorSession, layerConfig, SessionError } from "../src/session.ts";
import type { ConnectorSessionConfig } from "../src/session.ts";

const settings = {
  account: "fixture",
  token: "config-token",
  username: "config-user",
};

const fields = {
  account: Config.String("account"),
  token: Config.Redacted("token"),
  tokenType: Config.Literal("PROGRAMMATIC_ACCESS_TOKEN", "auth"),
  username: Config.String("username"),
} satisfies Config.Wrap<ConnectorSessionConfig>;

const defaults = Config.succeed({
  ...settings,
  token: Redacted.make(settings.token),
});

const mock = (expectedAuth = "OAUTH") => {
  const paths: string[] = [];
  const loggedIn = Promise.withResolvers<boolean>();

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const url = new URL(String(input));
    paths.push(url.pathname);

    if (url.pathname === "/session/v1/login-request") {
      const { data } = await new Request(url, init).json();

      assert.equal(data.AUTHENTICATOR, expectedAuth);
      assert.equal(data.LOGIN_NAME, settings.username);
      assert.equal(data.TOKEN, settings.token);
      loggedIn.resolve(true);

      return Response.json({
        data: { token: "physical-session" },
        success: true,
      });
    }

    assert.equal(
      new Headers(init?.headers).get("Authorization"),
      'Snowflake Token="physical-session"'
    );

    if (url.pathname === "/session") {
      return Response.json({ success: true });
    }

    assert.equal(url.pathname, "/queries/v1/query-request");

    return Response.json({
      data: {
        queryId: "config-query",
        queryResultFormat: "json",
        rowset: [["configured"]],
        rowtype: [{ name: "VALUE", type: "text" }],
        statementTypeId: 4096,
        total: 1,
      },
      success: true,
    });
  };

  return { fetch, loggedIn, paths };
};

const query = ConnectorSession.use((session) =>
  session.queryValues("SELECT CONFIGURED")
);

test("connector config accepts a complete recipe and per-field redacted configuration", async () => {
  const whole = mock();

  assert.deepEqual(
    await Effect.runPromise(
      query.pipe(
        Effect.provide(layerConfig(defaults)),
        Effect.provideService(FetchHttpClient.Fetch, whole.fetch)
      )
    ),
    [["configured"]]
  );
  assert.deepEqual(whole.paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);

  const individual = mock("PROGRAMMATIC_ACCESS_TOKEN");

  assert.deepEqual(
    await Effect.runPromise(
      query.pipe(
        Effect.provide(layerConfig(fields)),
        Effect.provideService(
          ConfigProvider.ConfigProvider,
          ConfigProvider.fromUnknown({
            ...settings,
            auth: "PROGRAMMATIC_ACCESS_TOKEN",
          })
        ),
        Effect.provideService(FetchHttpClient.Fetch, individual.fetch)
      )
    ),
    [["configured"]]
  );
  assert.deepEqual(individual.paths, whole.paths);
});

test("config-wrapped pool credentials stay lazy until checked out", async () => {
  const server = mock();
  let requests = 0;

  const config = {
    account: Config.succeed(settings.account),
    token: Config.succeed(
      Effect.sync(() => {
        requests += 1;

        return Redacted.make(settings.token);
      })
    ),
    username: Config.succeed(settings.username),
  } satisfies Config.Wrap<ConnectorSessionConfig>;

  const layer = Pool.layerConfig(config, {
    maxConnections: Config.Int("maxConnections"),
  });

  await Effect.runPromise(
    Effect.gen(function* lazyPool() {
      const session = yield* ConnectorSession;

      assert.equal(requests, 0);
      assert.deepEqual(server.paths, []);
      assert.deepEqual(yield* session.queryValues("SELECT CONFIGURED"), [
        ["configured"],
      ]);
      assert.equal(requests, 1);
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(
        ConfigProvider.ConfigProvider,
        ConfigProvider.fromUnknown({ maxConnections: "1" })
      ),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );
  assert.deepEqual(server.paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/session",
  ]);
});

test("configured SQL layers share their physical session, including a warm pool minimum", async () => {
  const single = mock();
  const pooled = mock();

  const exercise = Effect.gen(function* queryBothServices() {
    const sql = yield* SqlClient;
    const session = yield* ConnectorSession;

    assert.deepEqual(yield* sql`SELECT CONFIGURED`.values, [["configured"]]);
    assert.deepEqual(yield* session.queryValues("SELECT CONFIGURED"), [
      ["configured"],
    ]);
  });

  await Effect.runPromise(
    exercise.pipe(
      Effect.provide(SessionSql.layerConfig(defaults)),
      Effect.provideService(FetchHttpClient.Fetch, single.fetch)
    )
  );
  await Effect.runPromise(
    Effect.gen(function* warmPool() {
      yield* ConnectorSession;
      yield* Effect.promise(() => pooled.loggedIn.promise);
      assert.deepEqual(pooled.paths, ["/session/v1/login-request"]);
      yield* exercise;
    }).pipe(
      Effect.provide(
        SessionSql.poolLayerConfig(
          defaults,
          Config.succeed({
            idleTimeToLive: "1 minute",
            maxConnections: 1,
            minConnections: 1,
          })
        )
      ),
      Effect.provideService(FetchHttpClient.Fetch, pooled.fetch),
      Effect.timeout("3 seconds")
    )
  );
  assert.deepEqual(single.paths, [
    "/session/v1/login-request",
    "/queries/v1/query-request",
    "/queries/v1/query-request",
    "/session",
  ]);
  assert.deepEqual(pooled.paths, single.paths);
});

test("config parse and session validation failures retain their types before login", async () => {
  const server = mock();
  const noSettings = ConfigProvider.fromUnknown({});

  const badAccount = Config.succeed({
    ...settings,
    account: "invalid account",
    token: Redacted.make(settings.token),
  });

  const missing = await Effect.runPromise(
    Effect.flip(query.pipe(Effect.provide(layerConfig(fields)))).pipe(
      Effect.provideService(ConfigProvider.ConfigProvider, noSettings),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.ok(missing instanceof Config.ConfigError);

  const missingMinimum = await Effect.runPromise(
    Effect.flip(
      query.pipe(
        Effect.provide(
          SessionSql.poolLayerConfig(defaults, {
            minConnections: Config.Int("minConnections"),
          })
        )
      )
    ).pipe(
      Effect.provideService(ConfigProvider.ConfigProvider, noSettings),
      Effect.provideService(FetchHttpClient.Fetch, server.fetch)
    )
  );

  assert.ok(missingMinimum instanceof Config.ConfigError);

  const badPool = await Effect.runPromise(
    Effect.flip(
      query.pipe(
        Effect.provide(
          Pool.layerConfig(defaults, {
            maxConnections: Config.succeed(0),
          })
        )
      )
    ).pipe(Effect.provideService(FetchHttpClient.Fetch, server.fetch))
  );

  assert.ok(badPool instanceof SessionError);
  assert.equal(badPool.operation, "configure");

  const invalid = await Effect.runPromise(
    Effect.flip(
      query.pipe(Effect.provide(SessionSql.layerConfig(badAccount)))
    ).pipe(Effect.provideService(FetchHttpClient.Fetch, server.fetch))
  );

  assert.ok(invalid instanceof SqlError);
  assert.ok(invalid.reason.cause instanceof SessionError);
  assert.deepEqual(server.paths, []);
});
