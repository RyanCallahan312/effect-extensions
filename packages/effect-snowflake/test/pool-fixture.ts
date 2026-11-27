import { setImmediate } from "node:timers/promises";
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
import { Cause, Effect, Layer } from "effect";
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

/**
 * Scriptable `AdbcDriver` double. Every native async call counts toward its
 * connection's `active`/`maxActive`, can be failed once per queued failure
 * (`fail(key, error)`), and can be held by a gate (`hold(key)`).
 *
 * Keys: `connect`, `connection.close`, `statement.create`, `statement.close`,
 * `sql`, `bind`, `execute`, `query`, `next`, `reader.close`, `commit`,
 * `rollback`, `autocommit`, `database.close`, and `query:<SQL>` /
 * `execute:<SQL>` for one statement text.
 */
export const fakeDriver = () => {
  const connections: FakeConnection[] = [];
  const failures = new Map<string, { skip: number; error: Failure }[]>();
  const always = new Map<string, Failure>();
  const gates = new Map<string, PromiseWithResolvers<boolean>>();
  const entered = new Map<string, PromiseWithResolvers<boolean>>();
  const results = new Map<string, Table>();
  const bound: Table[] = [];
  const events: string[] = [];
  const inputs: ConnectOptions[] = [];
  let open = 0;
  let databaseCloses = 0;
  let maxOpen = 0;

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

  const check = (...keys: string[]) => {
    for (const key of keys) {
      const failure = take(key);

      if (failure !== undefined) {
        throw failure;
      }
    }
  };

  const gate = async (key: string) => {
    entered.get(key)?.resolve(true);
    await gates.get(key)?.promise;
  };

  const native = async <A>(
    connection: FakeConnection | undefined,
    keys: readonly string[],
    run: () => A | Promise<A>
  ) => {
    const [key = ""] = keys;
    events.push(connection === undefined ? key : `${connection.id}:${key}`);

    if (connection !== undefined) {
      connection.active += 1;
      connection.maxActive = Math.max(connection.maxActive, connection.active);
    }

    try {
      // Let other fibers interleave, so overlapping calls are observable.
      await setImmediate();

      // Gates are independent, so they can be awaited together.
      await Promise.all(keys.map(gate));

      check(...keys);

      return await run();
    } finally {
      if (connection !== undefined) {
        connection.active -= 1;
      }
    }
  };

  const respond = (connection: FakeConnection, sql: string) => {
    const scripted = results.get(sql);

    if (scripted !== undefined) {
      return scripted;
    }

    if (sql === "SELECT CURRENT_SESSION()") {
      return textTable("CURRENT_SESSION()", [String(1000 + connection.id)]);
    }

    if (sql === "SELECT CURRENT_TRANSACTION()") {
      return textTable("CURRENT_TRANSACTION()", [connection.transaction]);
    }

    return intTable("n", [1]);
  };

  const reader = (connection: FakeConnection, table: Table) => {
    const source: RecordBatchReader = RecordBatchReader.from(tableToIPC(table));
    const read = source.next.bind(source);
    const cancel = source.cancel.bind(source);

    source.next = () => native(connection, ["next"], async () => await read());
    source.cancel = () =>
      native(connection, ["reader.close"], () => {
        cancel();
      });

    return source;
  };

  const statement = (connection: FakeConnection): Statement => {
    let sql = "";

    return {
      bind: (parameters) =>
        native(connection, ["bind"], () => {
          bound.push(parameters);
        }),
      close: () =>
        native(connection, ["statement.close"], () => {
          connection.statementCloses += 1;
        }),
      executeQuery: () =>
        native(connection, ["query", `query:${sql}`], () => {
          connection.sql.push(sql);

          return reader(connection, respond(connection, sql));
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
  };

  const connect = () =>
    native(undefined, ["connect"], () => {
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
          native(fake, ["connection.close"], () => {
            fake.closes += 1;
            open -= 1;
          }),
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
          check("autocommit");
          fake.autoCommit = enabled;

          if (!enabled) {
            fake.transaction = `txn-${fake.id}`;
          }
        },
      };

      return connection;
    });

  const database: Database = {
    close: () =>
      native(undefined, ["database.close"], () => {
        databaseCloses += 1;
      }),
    connect,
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
    hold: (key: string) => {
      const pending = Promise.withResolvers<boolean>();
      const reached = Promise.withResolvers<boolean>();
      gates.set(key, pending);
      entered.set(key, reached);

      return {
        entered: reached.promise,
        release: () => {
          gates.delete(key);
          pending.resolve(true);
        },
      };
    },
    /** Hold calls with this key until `release`; `entered` resolves on the first. */
    /** Options passed to `AdbcDriver.open`, one per opened database. */
    inputs,
    layer,
    get maxOpen() {
      return maxOpen;
    },
    get open() {
      return open;
    },
    results,
  };
};
