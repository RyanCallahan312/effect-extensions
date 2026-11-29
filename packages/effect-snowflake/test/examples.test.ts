import { it } from "@effect/vitest";
import { AdbcDriver, SnowflakeClient } from "@rc312/effect-snowflake";
import {
  Table,
  tableFromArrays,
  Type,
  Utf8,
  vectorFromArray,
} from "apache-arrow";
import { Cause, ConfigProvider, Effect, Exit, Layer, Redacted } from "effect";
import { describe, expect } from "vitest";

import { optionsFromEnv } from "../examples/options.ts";
import {
  arrowExample,
  compositionExample,
  migratorExample,
  queryExample,
  streamExample,
  transactionExample,
} from "../examples/scenarios.ts";
import {
  adbcError,
  batches,
  fakeDriver,
  options,
  textTable,
} from "./pool-fixture.ts";

const environment = {
  SNOWFLAKE_ACCOUNT: "org-account",
  SNOWFLAKE_DATABASE: "DB",
  SNOWFLAKE_SCHEMA: "PUBLIC",
  SNOWFLAKE_USERNAME: "user",
  SNOWFLAKE_WAREHOUSE: "WH",
};

type Fake = ReturnType<typeof fakeDriver>;

// The examples import the built package, whose `AdbcDriver` service is a
// different class from the source one the fixture provides.
const client = (fake: Fake) =>
  Effect.provide(
    SnowflakeClient.layerWithDriver(options).pipe(
      Layer.provide(
        Layer.succeed(AdbcDriver.AdbcDriver, {
          open: () => Effect.succeed(fake.database),
        })
      )
    )
  );

describe("runnable example configuration", () => {
  it.effect("loads JWT defaults without inventing optional credentials", () =>
    Effect.gen(function* loadDefaults() {
      const config = yield* optionsFromEnv().pipe(
        Effect.provide(
          ConfigProvider.layer(ConfigProvider.fromUnknown(environment))
        )
      );

      expect(config).toMatchObject({
        account: "org-account",
        authenticator: "auth_jwt",
        database: "DB",
        driver: "snowflake",
        schema: "PUBLIC",
        username: "user",
        warehouse: "WH",
      });
      expect(config).not.toHaveProperty("password");
      expect(config).not.toHaveProperty("privateKey");
      expect(config).not.toHaveProperty("privateKeyPath");
    })
  );

  it.effect(
    "wraps configured secrets and honors native driver and role settings",
    () =>
      Effect.gen(function* loadCredentials() {
        const config = yield* optionsFromEnv().pipe(
          Effect.provide(
            ConfigProvider.layer(
              ConfigProvider.fromUnknown({
                ...environment,
                SNOWFLAKE_ADBC_DRIVER: "/driver.so",
                SNOWFLAKE_AUTHENTICATOR: "auth_oauth",
                SNOWFLAKE_PASSWORD: "password",
                SNOWFLAKE_PRIVATE_KEY: "pem",
                SNOWFLAKE_PRIVATE_KEY_PASS: "passphrase",
                SNOWFLAKE_PRIVATE_KEY_PATH: "/key.p8",
                SNOWFLAKE_ROLE: "ANALYST",
                SNOWFLAKE_TOKEN: "token",
              })
            )
          )
        );

        expect(config.driver).toBe("/driver.so");
        expect(config.role).toBe("ANALYST");
        expect(config.privateKeyPath).toBe("/key.p8");

        for (const value of [
          config.password,
          config.privateKey,
          config.privateKeyPass,
          config.token,
        ]) {
          expect(Redacted.isRedacted(value)).toBe(true);
          expect(String(value)).toContain("redacted");
        }
      })
  );

  it.effect(
    "configures the driver's cached browser OAuth flow without a static token",
    () =>
      Effect.gen(function* loadBrowserOAuth() {
        const config = yield* optionsFromEnv().pipe(
          Effect.provide(
            ConfigProvider.layer(
              ConfigProvider.fromUnknown({
                ...environment,
                SNOWFLAKE_AUTHENTICATOR: "auth_oauth_authorization_code",
                SNOWFLAKE_ROLE: "ANALYST",
                SNOWFLAKE_TOKEN: "not-for-browser-oauth",
              })
            )
          )
        );

        expect(config.role).toBe("ANALYST");
        expect(config).not.toHaveProperty("authenticator");
        expect(config).not.toHaveProperty("token");

        const uri = config.databaseOptions?.uri;

        expect(Redacted.isRedacted(uri)).toBe(true);
        expect(
          uri && Object.fromEntries(new URL(Redacted.value(uri)).searchParams)
        ).toEqual({
          account: "org-account",
          authenticator: "OAUTH_AUTHORIZATION_CODE",
          clientStoreTemporaryCredential: "true",
          oauthClientId: "LOCAL_APPLICATION",
          oauthClientSecret: "LOCAL_APPLICATION",
        });
      })
  );

  it.effect(
    "rejects malformed authentication instead of silently using a default",
    () =>
      Effect.gen(function* rejectBadAuthenticator() {
        const error = yield* optionsFromEnv().pipe(
          Effect.provide(
            ConfigProvider.layer(
              ConfigProvider.fromUnknown({
                ...environment,
                SNOWFLAKE_AUTHENTICATOR: "SNOWFLAKE_JWT",
              })
            )
          ),
          Effect.flip
        );

        expect(String(error)).toContain("SNOWFLAKE_AUTHENTICATOR");
      })
  );

  it.effect(
    "reports missing required configuration before native loading",
    () =>
      Effect.gen(function* rejectMissingSettings() {
        const error = yield* optionsFromEnv().pipe(
          Effect.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({}))),
          Effect.flip
        );

        expect(String(error)).toContain("SNOWFLAKE_ACCOUNT");
      })
  );
});

describe("runnable example scenarios (fake driver)", () => {
  it.effect("binds the query example's values in placeholder order", () =>
    Effect.gen(function* runQueryExample() {
      const fake = fakeDriver();

      const text =
        'select ?::boolean as "enabled", ?::number(38, 0)::varchar as "id", ?::varchar as "label", ?::varchar as "optional"';

      fake.results.set(
        text,
        tableFromArrays({
          enabled: [true],
          id: ["9007199254740993"],
          label: ["hello ? -- Snowflake"],
          optional: [null],
        })
      );

      const result = yield* queryExample().pipe(client(fake));

      expect(result).toEqual({
        enabled: true,
        id: "9007199254740993",
        label: "hello ? -- Snowflake",
        optional: null,
      });
      expect(fake.connections[0]?.sql).toContain(text);

      const [bound] = fake.bound;
      expect(bound?.schema.fields.map((field) => field.name)).toEqual([
        "p1",
        "p2",
        "p3",
        "p4",
      ]);
      expect(bound?.getChild("p1")?.type.typeId).toBe(Type.Bool);
      expect(bound?.getChild("p2")?.get(0)).toBe(9_007_199_254_740_993n);
      expect(bound?.getChild("p3")?.get(0)).toBe("hello ? -- Snowflake");
      expect(bound?.getChild("p4")?.type.typeId).toBe(Type.Utf8);
      expect(bound?.getChild("p4")?.get(0)).toBeNull();
    })
  );

  it.effect("counts rows and reuses the pool in the streaming example", () =>
    Effect.gen(function* runStreamExample() {
      const fake = fakeDriver();
      fake.results.set(
        'select seq4() as "n" from table(generator(rowcount => 1000))',
        batches(4)
      );
      fake.results.set(
        'select seq4() as "n" from table(generator(rowcount => 100000))',
        batches(20)
      );
      fake.results.set(
        "select 'ok' as \"status\"",
        textTable("status", ["ok"])
      );

      const result = yield* streamExample().pipe(client(fake));

      expect(result).toEqual({ firstRows: 10, status: "ok", totalRows: 4 });
      // The abandoned stream's connection was revalidated before reuse.
      expect(fake.connections[0]?.sql).toContain(
        "SELECT CURRENT_TRANSACTION()"
      );
    })
  );

  it.effect("commits, rolls back, and drops in the transaction example", () =>
    Effect.gen(function* runTransactionExample() {
      const fake = fakeDriver();
      fake.match(
        /^select ID::varchar as "id" from "EFFECT_SNOWFLAKE_EXAMPLE_[0-9A-F]{12}" order by ID$/u,
        textTable("id", ["1", "2"])
      );

      const result = yield* transactionExample().pipe(client(fake));

      const statements = fake.connections.flatMap(
        (connection) => connection.sql
      );

      const create = statements.find((text) => text.startsWith("create "));

      const table = /"EFFECT_SNOWFLAKE_EXAMPLE_[0-9A-F]{12}"/u.exec(
        create ?? ""
      )?.[0];

      expect(result).toEqual({
        ids: [{ id: "1" }, { id: "2" }],
        nested: "transaction.nested",
      });
      expect(statements).toEqual(
        expect.arrayContaining([
          `create transient table ${table} (ID number(38, 0))`,
          `insert into ${table} ("ID") VALUES (?),(?)`,
          `insert into ${table} ("ID") VALUES (?)`,
          `drop table ${table}`,
        ])
      );
      expect(
        fake.events.filter((event) => event.endsWith(":commit"))
      ).toHaveLength(1);
      // The nested insert (ID 4) never ran: one single-row insert (ID 3).
      expect(
        statements.filter(
          (text) => text === `insert into ${table} ("ID") VALUES (?)`
        )
      ).toHaveLength(1);
      expect(fake.bound.map((each) => each.getChild("p1")?.get(0))).toEqual([
        1n,
        3n,
      ]);
      expect(
        fake.events.filter((event) => event.endsWith(":rollback"))
      ).toHaveLength(1);
    })
  );

  it.effect(
    "uses a new table per transaction example run, never replacing or dropping another",
    () =>
      Effect.gen(function* runTwice() {
        const fake = fakeDriver();
        fake.match(
          /^select ID::varchar as "id" from "EFFECT_SNOWFLAKE_EXAMPLE_[0-9A-F]{12}" order by ID$/u,
          textTable("id", ["1", "2"])
        );

        yield* transactionExample().pipe(client(fake));
        yield* transactionExample().pipe(client(fake));

        const ddl = fake.connections
          .flatMap((connection) => connection.sql)
          .filter((text) => /^(?:create|drop) /u.test(text));

        const creates = ddl.filter((text) => text.startsWith("create "));

        const names = creates.map(
          (text) => /"EFFECT_SNOWFLAKE_EXAMPLE_[0-9A-F]{12}"/u.exec(text)?.[0]
        );

        expect(creates).toHaveLength(2);
        expect(new Set(names).size).toBe(2);
        expect(ddl.some((text) => /or replace|if exists/iu.test(text))).toBe(
          false
        );
        // Each run drops exactly the table it created, after creating it.
        expect(ddl).toEqual(
          names.flatMap((name) => [
            `create transient table ${name} (ID number(38, 0))`,
            `drop table ${name}`,
          ])
        );
      })
  );

  it.effect("reads Arrow tables in the Arrow example", () =>
    Effect.gen(function* runArrowExample() {
      const fake = fakeDriver();
      fake.results.set(
        'select ?::varchar as "id"',
        textTable("id", ["9007199254740993"])
      );
      fake.results.set(
        'select 1::varchar as "id" where false',
        textTable("id", [])
      );

      const result = yield* arrowExample().pipe(client(fake));

      expect(result).toEqual({
        emptyColumns: ["id"],
        emptyRows: 0,
        id: "9007199254740993",
      });
      expect(fake.bound[0]?.getChild("id")?.get(0)).toBe(
        9_007_199_254_740_993n
      );
    })
  );

  it.effect(
    "decodes an exact int64 inside one transaction in the composition example",
    () =>
      Effect.gen(function* runCompositionExample() {
        const fake = fakeDriver();
        fake.results.set(
          'select ?::number(38, 0)::varchar as "id"',
          textTable("id", ["9007199254740993"])
        );

        const result = yield* compositionExample(9_007_199_254_740_993n).pipe(
          client(fake)
        );

        expect(result).toBe("9007199254740993");
        expect(fake.bound[0]?.getChild("p1")?.get(0)).toBe(
          9_007_199_254_740_993n
        );
        expect(
          fake.events.filter((event) => event.endsWith(":commit"))
        ).toHaveLength(1);
      })
  );

  it.effect.each([0, 1, 2])(
    "migration cleanup attempts all three table drops (injected failures: %i)",
    (failures) =>
      Effect.gen(function* runMigratorExample() {
        const fake = fakeDriver();
        // Just enough of Snowflake: the lock row's owner and the latest id.
        let owner: string | null = null;
        let latest: string | undefined;

        fake.match(/^UPDATE .* SET "OWNER" = \?/u, (_sql, [claimant]) => {
          owner ??= String(claimant);

          return textTable("status", ["ok"]);
        });
        fake.match(
          /^SELECT TO_VARCHAR\("ID"\) AS "ID", IFF\(/u,
          () =>
            new Table({
              ID: vectorFromArray(["1"], new Utf8()),
              OWNER: vectorFromArray([owner], new Utf8()),
            })
        );
        fake.match(/^UPDATE .* SET "OWNER" = NULL/u, () => {
          owner = null;

          return textTable("status", ["ok"]);
        });
        fake.match(/^INSERT INTO "EFFECT_SNOWFLAKE_EXAMPLE_/u, (_sql, [id]) => {
          latest = String(id);

          return textTable("status", ["ok"]);
        });
        fake.match(/^SELECT TO_VARCHAR\("MIGRATION_ID"\)/u, () => {
          const rows = latest === undefined ? [] : [latest];

          return new Table({
            CREATED_AT: vectorFromArray(
              rows.map(() => "1795737600000"),
              new Utf8()
            ),
            MIGRATION_ID: vectorFromArray(rows, new Utf8()),
            NAME: vectorFromArray(
              rows.map(() => "seed"),
              new Utf8()
            ),
          });
        });

        const drops: string[] = [];
        fake.match(/^drop /u, (statement) => {
          drops.push(statement);

          if (drops.length <= failures) {
            throw adbcError({
              sqlState: "42501",
              vendorCode: 3000 + drops.length,
            });
          }

          return textTable("status", ["ok"]);
        });

        const exit = yield* migratorExample().pipe(client(fake), Effect.exit);

        expect(drops).toHaveLength(3);
        expect(new Set(drops).size).toBe(3);
        expect(drops[1]).toBe(drops[0]?.replace(/"$/u, '_LOCK"'));

        for (const drop of drops) {
          expect(drop).toMatch(
            /^drop table if exists "EFFECT_SNOWFLAKE_EXAMPLE_[0-9A-F]{12}(?:_LOCK)?"$/u
          );
        }

        expect(owner).toBeNull();

        if (failures === 0) {
          expect(Exit.isSuccess(exit) && exit.value).toEqual({
            again: [],
            applied: [
              [1, "create_table"],
              [2, "seed"],
            ],
          });
        } else {
          const reasons = Exit.isFailure(exit) ? exit.cause.reasons : [];
          expect(reasons).toHaveLength(failures);
          expect(
            reasons.filter(Cause.isDieReason).map((reason) => reason.defect)
          ).toMatchObject(
            [3001, 3002].slice(0, failures).map((vendorCode) => ({
              reason: { cause: { sqlState: "42501", vendorCode } },
            }))
          );
        }
      })
  );
});
