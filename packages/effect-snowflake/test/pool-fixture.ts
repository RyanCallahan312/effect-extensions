import { clearImmediate, setImmediate } from "node:timers";
import { inspect } from "node:util";

import type { ConnectOptions } from "@apache-arrow/adbc-driver-manager";
import { AdbcError } from "@apache-arrow/adbc-driver-manager/dist/error.js";
import {
  Int32,
  RecordBatchReader,
  Table,
  tableToIPC,
  Utf8,
  vectorFromArray,
} from "apache-arrow";
import { Cause, Effect, Latch, Layer, Logger } from "effect";
import type { SqlError } from "effect/sql/SqlError";
import { expect } from "vitest";

import { AdbcDriver } from "../src/adbc-driver.ts";
import type { Connection, Database, Statement } from "../src/adbc-driver.ts";
import { SnowflakeError } from "../src/snowflake-error.ts";

export const secret = "native secret password=hunter2 FROM secret_table";
export const secretSql = "SELECT secret_column FROM secret_table";
export const secretBind = "bind-secret-value";

/** Every rendering a caller or log could see. */
const renderings = (error: SqlError) => [
  JSON.stringify(error),
  JSON.stringify(error.reason),
  String(error),
  String(error.reason),
  inspect(error, { depth: Number.POSITIVE_INFINITY, showHidden: true }),
  Cause.pretty(Cause.fail(error)),
];

export const expectSanitized = (error: SqlError) => {
  for (const text of renderings(error)) {
    expect(text).not.toContain(secret);
    expect(text).not.toContain(secretSql);
    expect(text).not.toContain(secretBind);
    expect(text).not.toContain("hunter2");
  }

  expect(error.reason.cause).toBeInstanceOf(SnowflakeError);
};

/** `Connection.execute`'s required "no row transform" argument. */
export const noTransform = undefined;

export const options = { account: "org-account", username: "user" };

interface NativeSignals {
  readonly code?: string;
  readonly sqlState?: string;
  readonly vendorCode?: number;
}

/** An `AdbcError` as the 0.24.0 binding throws it, with a secret-laden message. */
export const adbcError = (signals: NativeSignals = {}) =>
  new AdbcError(
    `${secret} ${secretSql} ${secretBind}`,
    signals.code ?? "Internal",
    signals.vendorCode,
    signals.sqlState
  );

/** One-column Utf8 table, e.g. a `CURRENT_TRANSACTION()` answer. */
export const textTable = (name: string, values: readonly (string | null)[]) =>
  new Table({ [name]: vectorFromArray([...values], new Utf8()) });

export const intTable = (name: string, values: readonly number[]) =>
  new Table({ [name]: vectorFromArray([...values], new Int32()) });

/** A table of `count` single-row batches with `n` = 1..count. */
export const batches = (count: number) =>
  new Table(
    Array.from(
      { length: count },
      (_, index) => intTable("n", [index + 1]).batches[0]
    ).filter((batch) => batch !== undefined)
  );

export interface FakeConnection {
  readonly id: number;
  /** `CURRENT_TRANSACTION()` answer. */
  transaction: string | null;
  /** When set, rollback leaves the transaction open. */
  stuck: boolean;
  autoCommit: boolean;
  closes: number;
  statementCloses: number;
  active: number;
  maxActive: number;
  readonly sql: string[];
}

type Failure = AdbcError | Error;

/** One bound parameter as Arrow reads it back (Int64 as `bigint`). */
export type BoundValue = string | number | bigint | boolean | null;

/** A scripted answer: a fixed table, or one computed from the statement. */
export type Response =
  | Table
  | ((sql: string, parameters: readonly BoundValue[]) => Table);

/** The values of a one-row parameter table, in placeholder order. */
const boundValues = (parameters: Table | undefined): BoundValue[] =>
  Array.from({ length: parameters?.numCols ?? 0 }, (_, index) => {
    const value: BoundValue | undefined = parameters?.getChildAt(index)?.get(0);

    return value ?? null;
  });

export interface FakeDriverOptions {
  /** Reject database.close if a connection is still open or logging in. */
  readonly requireDrainedDatabase?: boolean;
  /** Which seam objects get an optional native `cancel` (none by default). */
  readonly seamCancel?: "statement" | "connection" | undefined;
}

/** A warning or other log line as a logger received it. */
export interface CapturedLog {
  readonly level: string;
  readonly message: readonly unknown[];
  /** `util.inspect` of every message part, for sanitization checks. */
  readonly text: string;
}

/** A logger that records every line; provide `layer` to the program. */
export const captureLogs = () => {
  const lines: CapturedLog[] = [];

  const logger = Logger.make((entry) => {
    const message = Array.isArray(entry.message)
      ? entry.message
      : [entry.message];

    lines.push({
      level: entry.logLevel,
      message,
      text: message
        .map((part) =>
          inspect(part, { depth: Number.POSITIVE_INFINITY, showHidden: true })
        )
        .join(" "),
    });
  });

  return { layer: Logger.layer([logger]), lines };
};

/** Advance Node's real event loop without moving Effect's test clock. */
export const eventLoopTurn = Effect.callback<undefined>((resume) => {
  const pending = setImmediate(() => resume(Effect.undefined));

  return Effect.sync(() => clearImmediate(pending));
});

/** Poll native state that has no completion signal; fail after 2000 turns. */
export const until = Effect.fnUntraced(function* poll(
  condition: () => boolean,
  turns = 2000
) {
  for (let turn = 0; !condition(); turn += 1) {
    if (turn === turns) {
      return yield* Effect.die(new Error("condition not reached"));
    }

    yield* eventLoopTurn;
  }
});

/** Statements sent as `SELECT SYSTEM$CANCEL_ALL_QUERIES(...)`, with their connection id. */
export const cancelsOf = (connections: readonly FakeConnection[]) =>
  connections.flatMap((connection) =>
    connection.sql
      .filter((sql) => sql.startsWith("SELECT SYSTEM$CANCEL_ALL_QUERIES("))
      .map((sql) => ({ connection: connection.id, sql }))
  );

/**
 * Scriptable `AdbcDriver` double. Every native async call counts toward its
 * connection's `active`/`maxActive`, can be failed once per queued failure
 * (`fail(key, error)`), and can be held by a gate (`hold(key)`).
 *
 * Keys: `connect`, `connection.close`, `statement.create`, `statement.close`,
 * `sql`, `bind`, `execute`, `query`, `next`, `reader.close`, `commit`,
 * `rollback`, `autocommit`, `database.close`, `cancel` (seam), and
 * `query:<SQL>` / `execute:<SQL>` / `next:<SQL>` for one statement text,
 * and `connection.close:<id>` for one connection.
 */
export const fakeDriver = (driverOptions: FakeDriverOptions = {}) => {
  const connections: FakeConnection[] = [];
  const failures = new Map<string, { skip: number; error: Failure }[]>();
  const always = new Map<string, Failure>();
  const gates = new Map<string, Effect.Effect<void>>();
  const results = new Map<string, Table>();
  const patterns: (readonly [RegExp, Response])[] = [];
  const mismatched = new Set<string>();
  const bound: Table[] = [];
  const events: string[] = [];
  const inputs: ConnectOptions[] = [];
  const seen = new Map<string, Latch.Latch>();
  let open = 0;
  let databaseCloses = 0;
  let maxOpen = 0;
  let connecting = 0;

  const take = (key: string) => {
    const permanent = always.get(key);

    if (permanent !== undefined) {
      return permanent;
    }

    const [first] = failures.get(key) ?? [];

    if (first === undefined) {
      return;
    }

    if (first.skip > 0) {
      first.skip -= 1;

      return;
    }

    failures.get(key)?.shift();

    return first.error;
  };

  const gate = (key: string) =>
    Effect.suspend(() => gates.get(key) ?? Effect.void);

  const reachedOf = (key: string) => {
    const existing = seen.get(key);

    if (existing !== undefined) {
      return existing;
    }

    const created = Latch.makeUnsafe();
    seen.set(key, created);

    return created;
  };

  const nativeCall = <A>(
    connection: FakeConnection | undefined,
    keys: readonly [string, ...string[]],
    run: () => A
  ) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const [key] = keys;
        events.push(connection === undefined ? key : `${connection.id}:${key}`);

        if (connection !== undefined) {
          connection.active += 1;
          connection.maxActive = Math.max(
            connection.maxActive,
            connection.active
          );
        }
      }),
      () =>
        Effect.gen(function* runNative() {
          // Return the driver's Promise so the caller can register its waiter first.
          yield* Effect.yieldNow;

          for (const key of keys) {
            yield* reachedOf(key).open;
          }

          // Let other fibers interleave, so overlapping calls are observable.
          yield* eventLoopTurn;
          yield* Effect.forEach(keys, gate, {
            concurrency: "unbounded",
            discard: true,
          });

          for (const key of keys) {
            const failure = take(key);

            if (failure !== undefined) {
              return yield* Effect.fail(failure);
            }
          }

          return yield* Effect.sync(run);
        }),
      () =>
        Effect.sync(() => {
          if (connection !== undefined) {
            connection.active -= 1;
          }
        })
    );

  const native = <A>(
    connection: FakeConnection | undefined,
    keys: readonly [string, ...string[]],
    run: () => A
  ) => Effect.runPromise(nativeCall(connection, keys, run));

  const respond = (
    connection: FakeConnection,
    sql: string,
    parameters: Table | undefined
  ) => {
    const scripted =
      results.get(sql) ?? patterns.find(([pattern]) => pattern.test(sql))?.[1];

    if (scripted instanceof Table) {
      return scripted;
    }

    if (scripted !== undefined) {
      return scripted(sql, boundValues(parameters));
    }

    if (sql === "SELECT CURRENT_SESSION()") {
      return textTable("CURRENT_SESSION()", [String(1000 + connection.id)]);
    }

    if (sql === "SELECT CURRENT_TRANSACTION()") {
      return textTable("CURRENT_TRANSACTION()", [connection.transaction]);
    }

    return intTable("n", [1]);
  };

  const reader = (connection: FakeConnection, table: Table, sql: string) => {
    const ipc = RecordBatchReader.from(tableToIPC(table));
    const source: RecordBatchReader = ipc;
    const read = ipc.next.bind(ipc);
    const cancel = ipc.cancel.bind(ipc);

    source.next = () =>
      native(connection, ["next", `next:${sql}`], () => {
        const result = read();

        // A batch whose schema is not the reader's: collecting it fails.
        return mismatched.has(sql) && result.done !== true
          ? { done: false, value: textTable("other", ["x"]).batches[0] }
          : result;
      });
    source.cancel = () =>
      native(connection, ["reader.close"], () => {
        cancel();
      });

    return source;
  };

  const seamCancel = (connection: FakeConnection) => () =>
    native(undefined, ["cancel"], () => {
      events.push(`${connection.id}:cancel`);
    });

  const statement = (connection: FakeConnection): Statement => {
    let sql = "";
    let current: Table | undefined;

    const value: Statement = {
      bind: (parameters) =>
        native(connection, ["bind"], () => {
          bound.push(parameters);
          current = parameters;
        }),
      close: () =>
        native(connection, ["statement.close"], () => {
          connection.statementCloses += 1;
        }),
      executeQuery: () =>
        native(connection, ["query", `query:${sql}`], () => {
          connection.sql.push(sql);

          return reader(connection, respond(connection, sql, current), sql);
        }),
      executeUpdate: () =>
        native(connection, ["execute", `execute:${sql}`], () => {
          connection.sql.push(sql);

          if (sql === "ROLLBACK" && !connection.stuck) {
            connection.transaction = null;
          }

          if (sql === "BEGIN") {
            connection.transaction = `txn-${connection.id}`;
          }

          return 3;
        }),
      setSqlQuery: (text) =>
        native(connection, ["sql"], () => {
          sql = text;
        }),
    };

    return driverOptions.seamCancel === "statement"
      ? Object.assign(value, { cancel: seamCancel(connection) })
      : value;
  };

  const connect = nativeCall(undefined, ["connect"], () => {
    const fake: FakeConnection = {
      active: 0,
      autoCommit: true,
      closes: 0,
      id: connections.length + 1,
      maxActive: 0,
      sql: [],
      statementCloses: 0,
      stuck: false,
      transaction: null,
    };

    connections.push(fake);
    open += 1;
    maxOpen = Math.max(maxOpen, open);

    const connection: Connection = {
      close: () =>
        native(
          fake,
          ["connection.close", `connection.close:${fake.id}`],
          () => {
            fake.closes += 1;
            open -= 1;
          }
        ),
      commit: () =>
        native(fake, ["commit"], () => {
          fake.transaction = null;
        }),
      createStatement: () =>
        native(fake, ["statement.create"], () => statement(fake)),
      rollback: () =>
        native(fake, ["rollback"], () => {
          if (!fake.stuck) {
            fake.transaction = null;
          }
        }),
      setAutoCommit: (enabled) => {
        events.push(`${fake.id}:autocommit:${enabled}`);
        const failure = take("autocommit");

        if (failure !== undefined) {
          throw failure;
        }

        fake.autoCommit = enabled;

        if (!enabled) {
          fake.transaction = `txn-${fake.id}`;
        }
      },
    };

    return driverOptions.seamCancel === "connection"
      ? Object.assign(connection, { cancel: seamCancel(fake) })
      : connection;
  });

  const database: Database = {
    close: () =>
      Effect.runPromise(
        Effect.suspend(() => {
          if (
            driverOptions.requireDrainedDatabase &&
            (open > 0 || connecting > 0)
          ) {
            events.push("database.close");

            return Effect.die(
              new Error("The database still owns native connections")
            );
          }

          return nativeCall(undefined, ["database.close"], () => {
            databaseCloses += 1;
          });
        })
      ),
    connect: () =>
      Effect.runPromise(
        Effect.acquireUseRelease(
          Effect.sync(() => {
            connecting += 1;
          }),
          () => connect,
          () =>
            Effect.sync(() => {
              connecting -= 1;
            })
        )
      ),
  };

  const layer = Layer.succeed(
    AdbcDriver,
    AdbcDriver.of({
      open: (input) =>
        Effect.sync(() => {
          inputs.push(input);

          return database;
        }),
    })
  );

  return {
    always: (key: string, error: Failure) => {
      always.set(key, error);
    },
    bound,
    clear: (key: string) => {
      always.delete(key);
      failures.delete(key);
    },
    connections,
    database,
    get databaseCloses() {
      return databaseCloses;
    },
    events,
    /** Fail one future call with this key, after letting `skip` calls pass. */
    fail: (key: string, error: Failure = adbcError(), skip = 0) => {
      failures.set(key, [...(failures.get(key) ?? []), { error, skip }]);
    },
    /** Hold calls with this key until `release`; `entered` waits for the first. */
    hold: (key: string) => {
      const pending = Latch.makeUnsafe();
      const reached = Latch.makeUnsafe();
      gates.set(key, Effect.andThen(reached.open, pending.await));

      return {
        entered: reached.await,
        release: pending.open,
      };
    },
    /** Options passed to `AdbcDriver.open`, one per opened database. */
    inputs,
    layer,
    /**
     * Answer every statement whose text matches `pattern` with `response`
     * (a table, or a function of the SQL and its bound values).
     */
    match: (pattern: RegExp, response: Response) => {
      patterns.push([pattern, response]);
    },
    get maxOpen() {
      return maxOpen;
    },
    /** Make readers for this statement yield a batch of another schema. */
    mismatch: (sql: string) => {
      mismatched.add(sql);
    },
    get open() {
      return open;
    },
    /** Waits for a call with this key to start (no gating). */
    reached: (key: string) => reachedOf(key).await,
    results,
    started: (key: string) => seen.get(key)?.isOpen() ?? false,
  };
};
