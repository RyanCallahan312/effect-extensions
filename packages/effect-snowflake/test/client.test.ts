import { AdbcError } from "@apache-arrow/adbc-driver-manager/dist/error.js";
import { it } from "@effect/vitest";
import {
  Int32,
  IntervalDayTime,
  Table,
  tableFromArrays,
  vectorFromArray,
} from "apache-arrow";
import {
  Config,
  ConfigProvider,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Latch,
  Layer,
  Redacted,
  Scope,
  Stream,
} from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import {
  ConnectionError,
  SqlSyntaxError,
  UnknownError,
} from "effect/sql/SqlError";
import type { SqlError } from "effect/sql/SqlError";
import { describe, expect, expectTypeOf, vi } from "vitest";

import type { AdbcDriver } from "../src/index.ts";
import {
  SnowflakeArrow,
  SnowflakeClient,
  SnowflakeError,
  SnowflakeOperation,
} from "../src/index.ts";
import * as PooledConnection from "../src/internal/pooled-connection.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  batches,
  cancelsOf,
  expectSanitized,
  fakeDriver,
  noTransform,
  options,
  secret,
  secretBind,
  secretSql,
} from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

const provide = (fake: Fake) =>
  Effect.provide(Layer.merge(fake.layer, Reactivity.layer));

const withClient = <A, E>(
  fake: Fake,
  use: (sql: SnowflakeClient.SnowflakeClient) => Effect.Effect<A, E>,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.scoped(
    SnowflakeClient.make({ ...options, ...config }).pipe(Effect.flatMap(use))
  ).pipe(provide(fake));

const sqlOf = (fake: Fake, index: number) => fake.connections[index]?.sql ?? [];

describe("SnowflakeClient", () => {
  it.effect(
    "returns rows as plain objects and applies transformResultNames",
    () =>
      Effect.gen(function* rows() {
        const fake = fakeDriver();
        fake.results.set(
          "SELECT * FROM people",
          tableFromArrays({ FIRST_NAME: ["Ann"], ID: [1] })
        );

        const [plain, renamed, untransformed, plainUnsafe] = yield* withClient(
          fake,
          (sql) =>
            Effect.all([
              sql.withoutTransforms()`SELECT * FROM people`,
              sql`SELECT * FROM people`,
              sql`SELECT * FROM people`.withoutTransform,
              sql.withoutTransforms().unsafe("SELECT * FROM people"),
            ]),
          { transformResultNames: (name) => name.toLowerCase() }
        );

        expect(plain).toEqual([{ FIRST_NAME: "Ann", ID: 1 }]);
        expect(Object.getPrototypeOf(plain[0])).toBe(Object.prototype);
        expect(renamed).toEqual([{ first_name: "Ann", id: 1 }]);
        expect(untransformed).toEqual([{ FIRST_NAME: "Ann", ID: 1 }]);
        // withoutTransforms() also covers its other statement constructors.
        expect(plainUnsafe).toEqual([{ FIRST_NAME: "Ann", ID: 1 }]);
      })
  );

  it.effect("supports values, raw, unprepared, and stream", () =>
    Effect.gen(function* statementForms() {
      const fake = fakeDriver();
      fake.results.set("SELECT n", batches(3));

      const result = yield* withClient(fake, (sql) =>
        Effect.all({
          raw: sql`SELECT n`.raw,
          streamed: Stream.runCollect(sql`SELECT n`.stream),
          unprepared: sql`SELECT n`.unprepared,
          values: sql`SELECT n`.values,
        })
      );

      expect(result.values).toEqual([[1], [2], [3]]);
      expect(result.unprepared).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
      expect(result.streamed).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
      // `.raw` is typed unknown; the driver returns the Arrow table.
      expect(result.raw).toBeInstanceOf(Table);
      expect(result.raw).toHaveProperty("numRows", 3);
    })
  );

  it.effect("binds compiled parameters as one Arrow row", () =>
    Effect.gen(function* binds() {
      const fake = fakeDriver();

      yield* withClient(
        fake,
        (sql) =>
          sql`INSERT INTO t ${sql.insert([
            { a: 1, b: "x" },
            { a: 2, b: null },
          ])}`
      );

      const [table] = fake.bound;
      expect(table?.numRows).toBe(1);
      expect(table?.schema.fields.map((field) => field.name)).toEqual([
        "p1",
        "p2",
        "p3",
        "p4",
      ]);
      expect(sqlOf(fake, 0)).toContain(
        'INSERT INTO t ("a","b") VALUES (?,?),(?,?)'
      );
    })
  );

  it.effect("reserves a connection without exposing pool internals", () =>
    Effect.gen(function* reserve() {
      const fake = fakeDriver();

      yield* withClient(fake, (sql) =>
        Effect.gen(function* useReserved() {
          const connection = yield* sql.reserve;

          expect(Object.keys(connection).toSorted()).toEqual([
            "execute",
            "executeRaw",
            "executeStream",
            "executeUnprepared",
            "executeValues",
            "executeValuesUnprepared",
          ]);
          expect(connection).not.toHaveProperty("state");
          expect(connection).not.toHaveProperty("retire");

          const rows = yield* connection.execute("SELECT 1", [], noTransform);
          expect(rows).toEqual([{ n: 1 }]);
          expect(sqlOf(fake, 0)).toContain("SELECT 1");
        }).pipe(Effect.scoped)
      );
    })
  );

  it.effect(
    "does not deliver a reservation whose scope closed before lease registration",
    () =>
      Effect.gen(function* reserveHandoff() {
        const fake = fakeDriver();

        const sql = yield* SnowflakeClient.make({
          ...options,
          maxConnections: 1,
        }).pipe(provide(fake));

        const owner = yield* Scope.fork(yield* Effect.scope);
        const acquired = yield* Deferred.make<string>();
        const resume = yield* Latch.make();
        const register = PooledConnection.lease;
        // Stop exactly at the pool-to-face handoff, then run the real registration.
        yield* Effect.acquireRelease(
          Effect.sync(() =>
            vi
              .spyOn(PooledConnection, "lease")
              .mockImplementationOnce((pooled, ...args) =>
                Deferred.succeed(acquired, pooled.sessionId).pipe(
                  Effect.andThen(resume.await),
                  Effect.andThen(() => register(pooled, ...args))
                )
              )
          ),
          (spy) => Effect.sync(() => spy.mockRestore())
        );
        const delivered: string[] = [];

        const reserve = (who: string) =>
          Effect.tap(sql.reserve, () => Effect.sync(() => delivered.push(who)));

        const pending = yield* Effect.forkChild(
          Scope.provide(reserve("closed"), owner)
        );

        const sessionId = yield* Deferred.await(acquired);
        yield* Scope.close(owner, Exit.void);

        // The same physical connection now belongs to a busy borrower.
        const query = fake.hold("query:SELECT fresh");

        const fresh = yield* reserve("fresh").pipe(
          Effect.flatMap((face) =>
            face.execute("SELECT fresh", [], noTransform)
          ),
          Effect.scoped,
          Effect.forkChild
        );

        const exit = yield* query.entered.pipe(
          Effect.ensuring(resume.open),
          Effect.andThen(Fiber.await(pending)),
          Effect.ensuring(query.release)
        );

        expect(yield* Fiber.join(fresh)).toEqual([{ n: 1 }]);

        const reused = yield* Effect.scoped(
          sql.reserve.pipe(Effect.flatMap(PooledConnection.internalsOf))
        );

        expect(delivered).toEqual(["fresh"]);
        expect((yield* Effect.flip(exit)).reason.operation).toBe(
          SnowflakeOperation.Closed
        );
        expect(reused.sessionId).toBe(sessionId);
        expect(fake.connections).toHaveLength(1);
      })
  );

  it.effect(
    "refuses work on a reserved connection after its scope closes",
    () =>
      Effect.gen(function* reservedAfterScope() {
        const fake = fakeDriver();

        const error = yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* escape() {
              const connection = yield* Effect.scoped(sql.reserve);

              // The connection went back to the pool and is leased again here.
              yield* sql`SELECT other_lease`;

              return yield* Effect.flip(
                connection.execute("SELECT escaped", [], noTransform)
              );
            }),
          { maxConnections: 1 }
        );

        expect(error.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(sqlOf(fake, 0)).not.toContain("SELECT escaped");
      })
  );

  it.effect("fails a statement with a classified, sanitized SqlError", () =>
    Effect.gen(function* sanitized() {
      const fake = fakeDriver();
      // Skip the handshake's session query.
      fake.fail("query", adbcError({ sqlState: "42000", vendorCode: 1003 }), 1);

      const error = yield* withClient(fake, (sql) =>
        Effect.flip(sql`SELECT ${secretBind} FROM secret_table`)
      );

      expect(error.reason).toBeInstanceOf(SqlSyntaxError);
      expect(error.reason.operation).toBe(SnowflakeOperation.Query);
      expect(error.reason.cause).toMatchObject({
        sqlState: "42000",
        vendorCode: 1003,
      });
      expectSanitized(error);
    })
  );

  it.effect(
    "puts the raw native error on the reason only with exposeRawCause",
    () =>
      Effect.gen(function* rawCause() {
        const fake = fakeDriver();
        fake.fail("query", adbcError({ sqlState: "42000" }));

        const error = yield* withClient(
          fake,
          (sql) => Effect.flip(sql`SELECT 1`),
          { exposeRawCause: true }
        );

        expect(error.reason.cause).toBeInstanceOf(AdbcError);
        expect(error.reason.cause).not.toBeInstanceOf(SnowflakeError);
      })
  );

  it.effect(
    "sanitizes bind and decode failures through the public surface",
    () =>
      Effect.gen(function* bindFailure() {
        const fake = fakeDriver();

        const error = yield* withClient(fake, (sql) =>
          Effect.flip(sql`SELECT ${{ secret: secretBind }}`)
        );

        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.reason.operation).toBe(SnowflakeOperation.StatementBind);
        expectSanitized(error);
      })
  );

  it.effect(
    "keeps the parameter position and value kind of a bind failure on the cause",
    () =>
      Effect.gen(function* bindDiagnostics() {
        const fake = fakeDriver();

        const [unsupported, invalid] = yield* withClient(fake, (sql) =>
          Effect.all([
            Effect.flip(sql`SELECT ${secretBind}, ${[secretBind]}`),
            Effect.flip(
              sql`SELECT ${secretBind}, ${sql.param(new Int32(), 2 ** 40)}`
            ),
          ])
        );

        expect(unsupported.reason.cause).toMatchObject({
          mappingReason: "UnsupportedParameter",
          operation: SnowflakeOperation.StatementBind,
          parameterIndex: 1,
          valueKind: "array",
        });
        expect(invalid.reason.cause).toMatchObject({
          mappingReason: "InvalidParameter",
          parameterIndex: 1,
          valueKind: "typed",
        });

        for (const error of [unsupported, invalid]) {
          expect(error.reason).toBeInstanceOf(UnknownError);
          expectSanitized(error);
          expect(JSON.stringify(error)).not.toContain(String(2 ** 40));
          // No Arrow type text either.
          expect(JSON.stringify(error)).not.toContain("Int32");
        }
      })
  );

  it.effect("keeps the column position of a decode failure on the cause", () =>
    Effect.gen(function* decodeDiagnostics() {
      const fake = fakeDriver();
      fake.results.set(
        "SELECT interval",
        new Table({
          n: vectorFromArray([1], new Int32()),
          span: vectorFromArray(
            [new Int32Array([1, 2])],
            new IntervalDayTime()
          ),
        })
      );

      const error = yield* withClient(fake, (sql) =>
        Effect.flip(sql`SELECT interval`)
      );

      expect(error.reason.cause).toMatchObject({
        columnIndex: 1,
        mappingReason: "UnsupportedArrowType",
        operation: SnowflakeOperation.QueryRead,
      });
      expect(JSON.stringify(error)).not.toContain("Interval");
      expectSanitized(error);
    })
  );

  it.effect(
    "quarantines an abandoned stream and revalidates before reuse",
    () =>
      Effect.gen(function* abandoned() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(3));

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* abandonThenReuse() {
              const first = yield* sql`SELECT n`.stream.pipe(
                Stream.take(1),
                Stream.runCollect
              );

              expect(first).toEqual([{ n: 1 }]);

              yield* sql`SELECT 1`;
            }),
          { maxConnections: 1 }
        );

        expect(sqlOf(fake, 0)).toEqual([
          "SELECT CURRENT_SESSION()",
          "SELECT n",
          "SELECT CURRENT_TRANSACTION()",
          "SELECT 1",
        ]);
      })
  );

  it.effect(
    "cancels an interrupted native call and reuses its connection once it settles",
    () =>
      Effect.gen(function* interrupted() {
        const fake = fakeDriver();
        const gate = fake.hold("query:SELECT slow");

        yield* withClient(
          fake,
          (sql) =>
            Effect.gen(function* interruptThenReuse() {
              const fiber = yield* Effect.forkChild(sql`SELECT slow`);

              yield* gate.entered;

              const interruption = yield* Effect.forkChild(
                Fiber.interrupt(fiber)
              );

              // Released once the cancel is on its way: a call that settles
              // first gets no cancel at all.
              yield* fake.reached(
                "query:SELECT SYSTEM$CANCEL_ALL_QUERIES(1001)"
              );
              yield* gate.release;
              yield* Fiber.join(interruption);

              expect(yield* sql`SELECT 1`).toEqual([{ n: 1 }]);
            }),
          { maxConnections: 1 }
        );

        // Connection 2 is the control connection that sent the cancel.
        expect(cancelsOf(fake.connections)).toEqual([
          { connection: 2, sql: "SELECT SYSTEM$CANCEL_ALL_QUERIES(1001)" },
        ]);
        expect(sqlOf(fake, 0)).toEqual([
          "SELECT CURRENT_SESSION()",
          "SELECT slow",
          "SELECT CURRENT_TRANSACTION()",
          "SELECT 1",
        ]);
        expect(fake.connections[0]?.maxActive).toBe(1);
      })
  );

  it.effect(
    "keeps every connection to one native call at a time under load",
    () =>
      Effect.gen(function* concurrent() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(2));

        yield* withClient(
          fake,
          (sql) =>
            Effect.forEach(
              Array.from({ length: 24 }, (_, index) => index),
              (index) =>
                index % 3 === 0
                  ? Stream.runDrain(sql`SELECT n`.stream)
                  : Effect.asVoid(sql`SELECT ${index}`),
              { concurrency: "unbounded", discard: true }
            ),
          { maxConnections: 3 }
        );

        expect(fake.maxOpen).toBeLessThanOrEqual(3);

        for (const connection of fake.connections) {
          expect(connection.maxActive).toBe(1);
        }
      })
  );

  it.effect("passes a consumer failure through and releases the stream", () =>
    Effect.gen(function* consumerFailure() {
      const fake = fakeDriver();
      fake.results.set("SELECT n", batches(3));

      const outcome = yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* failThenReuse() {
            const error = yield* sql`SELECT n`.stream.pipe(
              Stream.mapEffect(() => Effect.fail("consumer failed" as const)),
              Stream.runDrain,
              Effect.flip
            );

            return { error, next: yield* sql`SELECT 1` };
          }),
        { maxConnections: 1 }
      );

      expect(outcome).toEqual({ error: "consumer failed", next: [{ n: 1 }] });
    })
  );

  it.effect(
    "pulls no extra batch while the consumer holds the current one",
    () =>
      Effect.gen(function* backpressure() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(5));

        yield* withClient(fake, (sql) =>
          sql`SELECT n`.stream.pipe(Stream.take(1), Stream.runDrain)
        );

        // Reads after the stream's own executeQuery (the handshake read before it).
        const reads = fake.events
          .slice(fake.events.lastIndexOf("1:query"))
          .filter((event) => event === "1:next");

        expect(reads).toHaveLength(1);
      })
  );

  it.effect("still closes the database when a connection fails to close", () =>
    Effect.gen(function* closeFailure() {
      const fake = fakeDriver();
      fake.fail("connection.close");

      yield* withClient(fake, (sql) => sql`SELECT 1`);

      expect(fake.databaseCloses).toBe(1);
      expect(fake.events.at(-1)).toBe("database.close");
    })
  );

  it.effect(
    "closes connections, then the database, when its scope closes",
    () =>
      Effect.gen(function* lifecycle() {
        const fake = fakeDriver();
        const scope = yield* Scope.make();

        const sql = yield* SnowflakeClient.make(options).pipe(
          Scope.provide(scope),
          provide(fake)
        );

        yield* sql`SELECT 1`;
        yield* Scope.close(scope, Exit.void);

        expect(fake.connections[0]?.closes).toBe(1);
        expect(fake.databaseCloses).toBe(1);
        expect(fake.events.at(-1)).toBe("database.close");

        const error = yield* Effect.flip(sql`SELECT 1`);
        expect(error.reason.operation).toBe(SnowflakeOperation.Closed);
        // No native work after the scope closed.
        expect(fake.connections).toHaveLength(1);
      })
  );

  it.effect(
    "fails an in-flight statement with closed on shutdown and closes after it settles",
    () =>
      Effect.gen(function* shutdown() {
        const fake = fakeDriver();
        const gate = fake.hold("query:SELECT slow");
        const scope = yield* Scope.make();

        const sql = yield* SnowflakeClient.make(options).pipe(
          Scope.provide(scope),
          provide(fake)
        );

        const running = yield* Effect.forkChild(sql`SELECT slow`);
        yield* gate.entered;
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));

        const failed = yield* Effect.flip(Fiber.join(running));
        expect(failed.reason.operation).toBe(SnowflakeOperation.Closed);
        expect(fake.connections[0]?.closes).toBe(0);

        yield* fake.reached("query:SELECT SYSTEM$CANCEL_ALL_QUERIES(1001)");
        yield* gate.release;
        yield* Fiber.join(closing);

        expect(fake.connections[0]?.closes).toBe(1);
        expect(fake.databaseCloses).toBe(1);
      })
  );

  it.effect(
    "maps redacted credentials and advanced options to the driver",
    () =>
      Effect.gen(function* mapsOptions() {
        const fake = fakeDriver();

        yield* withClient(fake, () => Effect.void, {
          authenticator: "auth_jwt",
          database: "DB",
          databaseOptions: {
            "adbc.snowflake.sql.client_option.login_timeout":
              Redacted.make("30s"),
          },
          driver: "/driver/path",
          manifestSearchPaths: ["/manifests"],
          password: Redacted.make("password"),
          privateKey: Redacted.make("pem"),
          privateKeyPass: Redacted.make("passphrase"),
          role: "ROLE",
          schema: "PUBLIC",
          token: Redacted.make("token"),
          warehouse: "WH",
        });

        expect(fake.inputs).toEqual([
          {
            databaseOptions: {
              "adbc.snowflake.sql.account": "org-account",
              "adbc.snowflake.sql.auth_type": "auth_jwt",
              "adbc.snowflake.sql.client_option.auth_token": "token",
              "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password":
                "passphrase",
              "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value":
                "pem",
              "adbc.snowflake.sql.client_option.login_timeout": "30s",
              "adbc.snowflake.sql.db": "DB",
              "adbc.snowflake.sql.role": "ROLE",
              "adbc.snowflake.sql.schema": "PUBLIC",
              "adbc.snowflake.sql.warehouse": "WH",
              password: "password",
              username: "user",
            },
            driver: "/driver/path",
            manifestSearchPaths: ["/manifests"],
          },
        ]);
        // The pool is lazy: no connection without a statement.
        expect(fake.connections).toHaveLength(0);
      })
  );

  it.effect(
    "lets named options override advanced options without mutating them",
    () =>
      Effect.gen(function* overrides() {
        const fake = fakeDriver();

        const databaseOptions = Object.freeze({
          "adbc.snowflake.sql.account": Redacted.make("old-account"),
          password: Redacted.make("old-password"),
        });

        yield* withClient(fake, () => Effect.void, {
          databaseOptions,
          password: Redacted.make("new-password"),
        });

        expect(fake.inputs[0]?.databaseOptions).toMatchObject({
          "adbc.snowflake.sql.account": options.account,
          password: "new-password",
        });
        expect(Redacted.value(databaseOptions.password)).toBe("old-password");
      })
  );

  it.effect(
    "fails before native I/O when a redacted credential was wiped",
    () =>
      Effect.gen(function* wiped() {
        const fake = fakeDriver();
        const password = Redacted.make(secret);
        Redacted.wipeUnsafe(password);

        const error = yield* Effect.flip(
          withClient(fake, () => Effect.void, { password })
        );

        expect(error.reason.operation).toBe(SnowflakeOperation.Options);
        expect(fake.inputs).toEqual([]);
        expectSanitized(error);
      })
  );
});

describe("SnowflakeClient layers", () => {
  it.effect("provides SqlClient and SnowflakeClient as the same client", () =>
    Effect.gen(function* sameClient() {
      const fake = fakeDriver();

      const [sql, snowflake] = yield* Effect.all([
        SqlClient.SqlClient,
        SnowflakeClient.SnowflakeClient,
      ]).pipe(
        Effect.provide(
          SnowflakeClient.layerWithDriver(options).pipe(
            Layer.provide(fake.layer)
          )
        )
      );

      expect(sql).toBe(snowflake);
      expect(snowflake[SnowflakeClient.TypeId]).toBe(SnowflakeClient.TypeId);
      expect(snowflake.config).toEqual(options);

      const genericLayer = Layer.succeed(SqlClient.SqlClient, sql);

      const genericOnly = Effect.provide(
        SnowflakeArrow.query("SELECT 1"),
        genericLayer
      );

      expectTypeOf<
        Effect.Services<typeof genericOnly>
      >().toEqualTypeOf<SnowflakeClient.SnowflakeClient>();
    })
  );

  it.effect("shares one memoized client across repository layers", () =>
    Effect.gen(function* memoized() {
      const fake = fakeDriver();

      const Reader = Context.Service<{
        readonly read: Effect.Effect<readonly object[], SqlError>;
      }>("Test/Reader");

      const Writer = Context.Service<{
        readonly write: Effect.Effect<readonly object[], SqlError>;
      }>("Test/Writer");

      const live = SnowflakeClient.layerWithDriver(options).pipe(
        Layer.provide(fake.layer)
      );

      const repositories = Layer.mergeAll(
        Layer.effect(
          Reader,
          SqlClient.SqlClient.pipe(
            Effect.map((sql) => ({ read: sql`SELECT r` }))
          )
        ).pipe(Layer.provide(live)),
        Layer.effect(
          Writer,
          SqlClient.SqlClient.pipe(
            Effect.map((sql) => ({ write: sql`SELECT w` }))
          )
        ).pipe(Layer.provide(live))
      );

      yield* Effect.all([
        Reader.pipe(Effect.flatMap((reader) => reader.read)),
        Writer.pipe(Effect.flatMap((writer) => writer.write)),
      ]).pipe(Effect.provide(repositories));

      expect(fake.inputs).toHaveLength(1);
      expect(fake.databaseCloses).toBe(1);
    })
  );

  it.effect(
    "reads layerConfigWithDriver from the provided ConfigProvider",
    () =>
      Effect.gen(function* configured() {
        const fake = fakeDriver();

        const live = SnowflakeClient.layerConfigWithDriver({
          account: Config.String("ACCOUNT"),
          maxConnections: Config.Number("MAX"),
          password: Config.Redacted("PASSWORD"),
          username: Config.String("USER"),
        }).pipe(
          Layer.provide(fake.layer),
          Layer.provide(
            ConfigProvider.layer(
              ConfigProvider.fromUnknown({
                ACCOUNT: "configured",
                MAX: 2,
                PASSWORD: secret,
                USER: "configured-user",
              })
            )
          )
        );

        const sql = yield* Effect.provide(
          SnowflakeClient.SnowflakeClient,
          live
        );

        expect(sql.config.maxConnections).toBe(2);
        expect(fake.inputs[0]?.databaseOptions).toMatchObject({
          "adbc.snowflake.sql.account": "configured",
          password: secret,
          username: "configured-user",
        });
        expect(JSON.stringify(sql.config)).not.toContain(secret);
      })
  );

  it.effect("fails missing Config before opening the native database", () =>
    Effect.gen(function* missingConfig() {
      const fake = fakeDriver();

      const error = yield* SqlClient.SqlClient.pipe(
        Effect.provide(
          SnowflakeClient.layerConfigWithDriver({
            account: Config.String("ACCOUNT"),
          }).pipe(
            Layer.provide(fake.layer),
            Layer.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({})))
          )
        ),
        Effect.flip
      );

      expect(String(error)).toContain("ACCOUNT");
      expect(fake.inputs).toEqual([]);
    })
  );

  it.effect(
    "loads the real native manager and sanitizes a missing driver",
    () =>
      Effect.gen(function* realDriver() {
        const error = yield* SqlClient.SqlClient.pipe(
          Effect.provide(
            SnowflakeClient.layer({
              ...options,
              driver: "/nonexistent/effect-snowflake-driver",
              password: Redacted.make(secret),
            })
          ),
          Effect.flip
        );

        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.reason.operation).toBe(SnowflakeOperation.DatabaseOpen);
        expect(error.message).toBe("Snowflake database.open failed");
        expectSanitized(error);
      })
  );

  it.effect("layerConfig uses the standard driver too", () =>
    Effect.gen(function* realDriverConfig() {
      const error = yield* SnowflakeClient.SnowflakeClient.pipe(
        Effect.provide(
          SnowflakeClient.layerConfig({
            account: Config.succeed("org-account"),
            driver: Config.succeed("/nonexistent/effect-snowflake-driver"),
          })
        ),
        Effect.flip
      );

      expect(String(error)).toContain("Snowflake database.open failed");
    })
  );

  it("keeps service, error, and layer requirements in the inferred types", () => {
    expectTypeOf(SnowflakeClient.layer(options)).toEqualTypeOf<
      Layer.Layer<
        SqlClient.SqlClient | SnowflakeClient.SnowflakeClient,
        SqlError
      >
    >();
    expectTypeOf(SnowflakeClient.layerWithDriver(options)).toEqualTypeOf<
      Layer.Layer<
        SqlClient.SqlClient | SnowflakeClient.SnowflakeClient,
        SqlError,
        AdbcDriver.AdbcDriver
      >
    >();
    expectTypeOf(SnowflakeArrow.query("select 1")).toEqualTypeOf<
      Effect.Effect<Table, SqlError, SnowflakeClient.SnowflakeClient>
    >();
  });
});

describe("SnowflakeArrow", () => {
  it.effect("runs on a pooled lease outside a transaction", () =>
    Effect.gen(function* outside() {
      const fake = fakeDriver();
      fake.results.set("SELECT n", batches(2));

      const result = yield* Effect.all({
        affected: SnowflakeArrow.execute("DELETE FROM t"),
        batchRows: SnowflakeArrow.stream("SELECT n").pipe(
          Stream.map((batch) => batch.numRows),
          Stream.runCollect
        ),
        table: SnowflakeArrow.query("SELECT n", tableFromArrays({ p1: [1] })),
      }).pipe(
        Effect.provide(
          SnowflakeClient.layerWithDriver(options).pipe(
            Layer.provide(fake.layer)
          )
        )
      );

      expect(result.table.numRows).toBe(2);
      expect(result.affected).toBe(3);
      expect(result.batchRows).toEqual([1, 1]);
      expect(fake.bound[0]?.getChild("p1")?.get(0)).toBe(1);
    })
  );

  it.effect("joins the active withTransaction connection", () =>
    Effect.gen(function* inside() {
      const fake = fakeDriver();

      yield* withClient(
        fake,
        (sql) =>
          Effect.gen(function* transaction() {
            // Open a second idle connection first, so a lease could pick it.
            yield* Effect.all([sql`SELECT a`, sql`SELECT b`], {
              concurrency: 2,
            });

            yield* Effect.all(
              [
                sql`SELECT tx_statement`,
                sql.arrow.query("SELECT tx_arrow"),
                sql.arrow.execute("UPDATE tx_arrow"),
                Stream.runDrain(sql.arrow.stream("SELECT tx_stream")),
              ],
              { concurrency: "unbounded" }
            ).pipe(sql.withTransaction);
          }),
        { maxConnections: 2 }
      );

      const owner = fake.connections.find((connection) =>
        connection.sql.includes("SELECT tx_statement")
      );

      expect(owner?.sql).toEqual(
        expect.arrayContaining([
          "SELECT tx_statement",
          "SELECT tx_arrow",
          "UPDATE tx_arrow",
          "SELECT tx_stream",
        ])
      );
      expect(fake.events).toContain(`${owner?.id}:commit`);
    })
  );

  it.effect(
    "fails a statement fast while a stream holds the transaction connection",
    () =>
      Effect.gen(function* busy() {
        const fake = fakeDriver();
        fake.results.set("SELECT n", batches(3));

        const error = yield* withClient(fake, (sql) =>
          sql`SELECT n`.stream.pipe(
            Stream.mapEffect(() => sql`SELECT 1`),
            Stream.runDrain,
            sql.withTransaction,
            Effect.flip
          )
        );

        expect(error.reason).toBeInstanceOf(UnknownError);
        expect(error.reason.operation).toBe(SnowflakeOperation.ConnectionBusy);
        expect(fake.events).toContain("1:rollback");
      })
  );

  it.effect("classifies Arrow failures like statements", () =>
    Effect.gen(function* arrowFailure() {
      const fake = fakeDriver();
      fake.fail("execute", adbcError({ code: "IO" }));

      const error = yield* withClient(fake, (sql) =>
        Effect.flip(sql.arrow.execute(secretSql))
      );

      expect(error.reason).toBeInstanceOf(ConnectionError);
      expect(error.reason.operation).toBe(SnowflakeOperation.Execute);
      expectSanitized(error);
    })
  );

  it.effect("keeps transaction routing private to each client", () =>
    Effect.gen(function* twoClients() {
      const first = fakeDriver();
      const second = fakeDriver();

      yield* withClient(first, (a) =>
        withClient(second, (b) =>
          Effect.all([a`SELECT a_in_tx`, b`SELECT b_outside`]).pipe(
            a.withTransaction
          )
        )
      );

      expect(sqlOf(first, 0)).toContain("SELECT a_in_tx");
      expect(sqlOf(second, 0)).toContain("SELECT b_outside");
      expect(second.events.some((event) => event.endsWith("commit"))).toBe(
        false
      );
    })
  );
});
