import { it } from "@effect/vitest";
import { tableFromArrays } from "apache-arrow";
import {
  Cause,
  Effect,
  Exit,
  Layer,
  Predicate,
  Redacted,
  References,
  Stream,
  Tracer,
} from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import { isSqlError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";
import { describe, expect } from "vitest";

import { SnowflakeArrow, SnowflakeClient } from "../src/index.ts";
import type { SnowflakeClientConfig } from "../src/snowflake-client.ts";
import {
  adbcError,
  expectSanitized,
  fakeDriver,
  options,
  secret,
  secretBind,
  secretSql,
} from "./pool-fixture.ts";

type Fake = ReturnType<typeof fakeDriver>;

const withClient = <A, E>(
  fake: Fake,
  use: (sql: SnowflakeClient.SnowflakeClient) => Effect.Effect<A, E>,
  config: Partial<SnowflakeClientConfig> = {}
) =>
  Effect.scoped(
    SnowflakeClient.make({ ...options, ...config }).pipe(Effect.flatMap(use))
  ).pipe(Effect.provide(Layer.merge(fake.layer, Reactivity.layer)));

/** Runs `effect` under a tracer that records every span it starts. */
const recording = <A, E>(effect: Effect.Effect<A, E>) =>
  Effect.gen(function* record() {
    const spans: Tracer.Span[] = [];
    const original = yield* Tracer.Tracer;

    const tracer = Tracer.make({
      ...original,
      span(config) {
        const span = original.span(config);
        spans.push(span);

        return span;
      },
    });

    const exit = yield* Effect.exit(
      Effect.provideService(effect, Tracer.Tracer, tracer)
    );

    return { exit, spans };
  });

const methodOf = (span: Tracer.Span) =>
  span.attributes.get("effect.sql.method");

const spanOf = (spans: readonly Tracer.Span[], method: string) => {
  const found = spans.find((span) => methodOf(span) === method);
  expect(found, method).toBeDefined();

  // SAFETY: asserted defined just above.
  return found as Tracer.Span;
};

/** The cause a span ended with, and the `SqlError` in it. */
const failureOf = Effect.fnUntraced(function* failureOf(span: Tracer.Span) {
  const { status } = span;

  if (!Predicate.isTagged(status, "Ended") || Exit.isSuccess(status.exit)) {
    return yield* Effect.die(
      new Error(`expected ${span.name} to end with a failure`)
    );
  }

  const { cause } = status.exit;
  const error = Cause.squash(cause);

  if (!isSqlError(error)) {
    return yield* Effect.die(new Error("expected a SqlError"));
  }

  return { cause, error };
});

const bindTable = () => tableFromArrays({ v: [secretBind] });

const methods = [
  "execute",
  "executeStream",
  "arrow.query",
  "arrow.execute",
  "arrow.stream",
] as const;

describe("SnowflakeClient spans", () => {
  it.effect(
    "statement and Arrow spans carry the Effect SQL span attributes and SQL text, never bind values or credentials",
    () =>
      Effect.gen(function* aligned() {
        const fake = fakeDriver();

        const { exit, spans } = yield* recording(
          withClient(
            fake,
            (sql) =>
              Effect.gen(function* traced() {
                yield* sql`SELECT ${secretBind} AS v`;
                yield* Stream.runDrain(sql`SELECT ${secretBind} AS v`.stream);
                yield* sql.withTransaction(sql`SELECT ${secretBind} AS v`);
                yield* SnowflakeArrow.query("SELECT ? AS v", bindTable()).pipe(
                  Effect.provideService(SnowflakeClient.SnowflakeClient, sql)
                );
                yield* sql.arrow.execute(
                  "INSERT INTO t VALUES (?)",
                  bindTable()
                );
                yield* Stream.runDrain(
                  sql.arrow.stream("SELECT ? AS v", bindTable())
                );
              }),
            {
              database: "DB",
              password: Redacted.make(secret),
              spanAttributes: { "service.tier": "gold" },
            }
          )
        );

        expect(Exit.isSuccess(exit)).toBe(true);

        const expected = {
          "arrow.execute": "INSERT INTO t VALUES (?)",
          "arrow.query": "SELECT ? AS v",
          "arrow.stream": "SELECT ? AS v",
          execute: "SELECT ? AS v",
          executeStream: "SELECT ? AS v",
        };

        for (const method of methods) {
          const span = spanOf(spans, method);

          expect(span.name).toBe("DB");
          expect(span.kind).toBe("client");
          expect(span.status._tag).toBe("Ended");
          expect(Object.fromEntries(span.attributes)).toEqual({
            "db.namespace": "DB",
            "db.query.text": expected[method],
            "db.system.name": "snowflake",
            "effect.sql.method": method,
            "service.tier": "gold",
          });
        }

        // The upstream helper names the statement spans; Arrow spans match it.
        expect(
          Statement.spanName([...spanOf(spans, "execute").attributes])
        ).toBe("DB");
        expect(spans.map((span) => span.name)).toEqual(
          expect.arrayContaining(["sql.transaction", "BEGIN DB", "COMMIT DB"])
        );

        for (const span of spans) {
          expect(span.status).toHaveProperty("endTime");
          const attributes = JSON.stringify([...span.attributes]);
          expect(attributes).not.toContain(secretBind);
          expect(attributes).not.toContain(secret);
        }
      })
  );

  it.effect("names spans after db.system.name when no database is set", () =>
    Effect.gen(function* unnamed() {
      const fake = fakeDriver();

      const { spans } = yield* recording(
        withClient(fake, (sql) =>
          Effect.andThen(sql`SELECT 1`, sql.arrow.query("SELECT 1"))
        )
      );

      for (const method of ["execute", "arrow.query"]) {
        const span = spanOf(spans, method);
        expect(span.name).toBe("snowflake");
        expect(span.attributes.has("db.namespace")).toBe(false);
      }
    })
  );

  it.effect(
    "uses the executing fiber's SQL span-name generator for Arrow",
    () =>
      Effect.gen(function* customNames() {
        const fake = fakeDriver();

        const { exit, spans } = yield* recording(
          withClient(
            fake,
            (sql) => {
              const operations = Effect.all([
                sql`SELECT 1`,
                Stream.runDrain(sql`SELECT 1`.stream),
                sql.arrow.query("SELECT 1"),
                sql.arrow.execute("DELETE FROM t"),
                Stream.runDrain(sql.arrow.stream("SELECT 1")),
              ]);

              return Effect.provideService(
                operations,
                Statement.SpanNameGenerator,
                (attributes) => `custom ${Statement.spanName(attributes)}`
              );
            },
            { database: "DB" }
          )
        );

        expect(Exit.isSuccess(exit)).toBe(true);

        for (const method of methods) {
          expect(spanOf(spans, method).name).toBe("custom DB");
        }
      })
  );

  it.effect(
    "SpanPropagationEnabled records the connection wait on Arrow spans as on statement spans",
    () =>
      Effect.gen(function* propagated() {
        const fake = fakeDriver();

        const program = withClient(fake, (sql) =>
          Effect.gen(function* traced() {
            yield* sql`SELECT 1`;
            yield* sql.arrow.query("SELECT 1");
            yield* sql.arrow.execute("DELETE FROM t");
            yield* Stream.runDrain(sql.arrow.stream("SELECT 1"));
          })
        );

        const waited = [
          "execute",
          "arrow.query",
          "arrow.execute",
          "arrow.stream",
        ];

        const enabled = yield* recording(
          Effect.provideService(program, Statement.SpanPropagationEnabled, true)
        );

        for (const method of waited) {
          expect(
            spanOf(enabled.spans, method).attributes.get(
              "db.client.connection.wait_time_ms"
            ),
            method
          ).toBeTypeOf("number");
        }

        const untimed = yield* recording(
          program.pipe(
            Effect.provideService(Statement.SpanPropagationEnabled, true),
            Effect.provideService(References.TracerTimingEnabled, false)
          )
        );

        const disabled = yield* recording(program);

        for (const method of waited) {
          for (const { spans } of [untimed, disabled]) {
            expect(
              spanOf(spans, method).attributes.has(
                "db.client.connection.wait_time_ms"
              ),
              method
            ).toBe(false);
          }
        }
      })
  );

  it.effect(
    "a failed statement or Arrow call keeps its SQL text on the span and ends it with the sanitized SqlError",
    () =>
      Effect.gen(function* failed() {
        const fake = fakeDriver();
        fake.fail(`query:${secretSql}`, adbcError({ sqlState: "42000" }));
        fake.fail(`query:${secretSql}`, adbcError({ sqlState: "42000" }));
        fake.fail(`execute:${secretSql}`, adbcError({ sqlState: "42000" }));
        fake.fail(`query:${secretSql}`, adbcError({ sqlState: "42000" }));

        const { spans } = yield* recording(
          withClient(fake, (sql) =>
            Effect.all([
              Effect.exit(sql.unsafe(secretSql)),
              Effect.exit(sql.arrow.query(secretSql, bindTable())),
              Effect.exit(sql.arrow.execute(secretSql, bindTable())),
              Effect.exit(
                Stream.runDrain(sql.arrow.stream(secretSql, bindTable()))
              ),
            ])
          )
        );

        for (const method of ["execute", ...methods.slice(2)]) {
          const span = spanOf(spans, method);
          expect(span.attributes.get("db.query.text")).toBe(secretSql);
          expect(JSON.stringify([...span.attributes])).not.toContain(
            secretBind
          );

          // What a tracer exports for the failure: our sanitized SqlError.
          const { cause, error } = yield* failureOf(span);
          expectSanitized(error);
          expect(Cause.pretty(cause)).not.toContain(secretSql);
          expect(Cause.pretty(cause)).not.toContain(secret);
        }
      })
  );
});
